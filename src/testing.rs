use std::{
    collections::BTreeMap,
    env, fs,
    net::SocketAddr,
    ops::Deref,
    path::{Path, PathBuf},
    pin::pin,
    process,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, tcp},
    sync::{mpsc, watch},
    task::JoinSet,
    time::timeout,
};

use crate::{
    Command, Direction, Event, Peer, PeerId, State, Transfer,
    discovery::{Announcement, Discovery, Door, Found, Nearby},
    protocol::{Message, initiate},
    session,
    transport::{Connection, Failure, Identity, Opened, listen, open},
};

/// An empty folder, deleted at the end of the test.
pub struct Scratch(PathBuf);

impl Scratch {
    pub fn new() -> Self {
        Self::inside(&env::temp_dir())
    }

    /// Fast even while the disk is busy.
    pub fn in_memory() -> Self {
        Self::inside(Path::new("/dev/shm"))
    }

    fn inside(folder: &Path) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = folder.join(format!("ferry-test-{}-{number}", process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Deref for Scratch {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Only ends a test that would never end by itself.
pub async fn within<T>(waiting: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(300), waiting)
        .await
        .expect("this should have happened long ago")
}

/// Fails if another PC is at `address`.
pub async fn dial(
    identity: &Identity,
    peer: PeerId,
    address: SocketAddr,
) -> Result<Connection, Failure> {
    open(identity, TcpStream::connect(address).await?, Some(peer)).await
}

/// A PC on loopback that accepts connections.
pub async fn listening() -> (Arc<Identity>, SocketAddr, mpsc::Receiver<Opened>) {
    let identity = Identity::generate();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, opened) = mpsc::channel(1);
    tokio::spawn(listen(identity.clone(), listener, OPENINGS, sender));
    (identity, address, opened)
}

/// How many connections `listening` lets wait.
pub const OPENINGS: usize = 8;

/// A running session, with loopback instead of mDNS.
pub struct Pc {
    pub id: PeerId,
    pub address: SocketAddr,
    /// Where the files to send are.
    pub folder: Scratch,
    pub received: Scratch,
    commands: Option<mpsc::UnboundedSender<Command>>,
    events: mpsc::UnboundedReceiver<Event>,
    nearby: watch::Sender<Found>,
    announcement: watch::Receiver<Announcement>,
}

impl Pc {
    pub async fn start() -> Self {
        Self::receiving_into(Scratch::new()).await
    }

    pub async fn receiving_into(received: Scratch) -> Self {
        Self::with(Identity::generate(), received).await
    }

    pub async fn with(identity: Arc<Identity>, received: Scratch) -> Self {
        let id = identity.id;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let folder = Scratch::new();
        let (nearby, seen) = watch::channel(Ok(vec![]));
        let (commands, queue) = mpsc::unbounded_channel();
        let (sender, events) = mpsc::unbounded_channel();
        let (announcing, announced) = watch::channel(Announcement {
            listed: true,
            doors: BTreeMap::new(),
        });
        let discovery = Discovery {
            announcement: announcing,
            nearby: seen,
            running: JoinSet::new(),
        };
        tokio::spawn(session::run(
            identity,
            listener,
            discovery,
            received.to_path_buf(),
            queue,
            sender,
        ));
        Self {
            id,
            address,
            folder,
            received,
            commands: Some(commands),
            events,
            nearby,
            announcement: announced,
        }
    }

    pub fn sees(&self, id: PeerId, address: SocketAddr) {
        self.nearby
            .send(Ok(vec![nearby(id, address, None)]))
            .unwrap();
    }

    pub fn sees_nobody(&self) {
        self.nearby.send(Ok(vec![])).unwrap();
    }

    /// From now on, `other` is told what this PC announces. `address` is where this PC says it is.
    pub fn is_seen_by(&self, other: &Pc, address: SocketAddr) {
        let (id, other_id) = (self.id, other.id);
        let (mut announcement, nearby_of_other) = (self.announcement.clone(), other.nearby.clone());
        let tell = move |announcement: &mut watch::Receiver<Announcement>| {
            let door = announcement
                .borrow_and_update()
                .doors
                .get(&other_id)
                .copied();
            let _ = nearby_of_other.send(Ok(vec![nearby(id, address, door)]));
        };
        tell(&mut announcement);
        tokio::spawn(async move {
            while announcement.changed().await.is_ok() {
                tell(&mut announcement);
            }
        });
    }

    pub fn is_asked_by(&self, strangers: impl Iterator<Item = PeerId>, address: SocketAddr) {
        let door = Door {
            port: address.port(),
            asks: true,
        };
        let strangers = strangers.map(|id| nearby(id, address, Some(door)));
        self.nearby.send(Ok(strangers.collect())).unwrap();
    }

    /// Waits until this PC has at least as many doors, and fails if it has more.
    pub async fn answers(&self, number: usize) {
        let mut announcement = self.announcement.clone();
        let doors = announcement.wait_for(|announcement| announcement.doors.len() >= number);
        assert_eq!(within(doors).await.unwrap().doors.len(), number);
    }

    /// Waits until the other PCs would no longer list this one.
    pub async fn unlisted(&self) {
        let mut announcement = self.announcement.clone();
        let unlisted = announcement.wait_for(|announcement| !announcement.listed);
        within(unlisted).await.unwrap();
    }

    pub fn command(&self, command: Command) {
        self.commands.as_ref().unwrap().send(command).unwrap();
    }

    pub fn close(&mut self) {
        self.commands = None;
    }

    pub fn add(&self, name: &str) {
        self.command(Command::Add(vec![self.folder.join(name)]));
    }

    /// The next event, other than a list of peers.
    pub async fn next(&mut self) -> Event {
        loop {
            let event = within(self.events.recv()).await.unwrap();
            if !matches!(event, Event::Peers(_)) {
                return event;
            }
        }
    }

    /// The next list of peers. Fails if there is another event before it.
    pub async fn peers(&mut self) -> Vec<Peer> {
        match within(self.events.recv()).await.unwrap() {
            Event::Peers(peers) => peers,
            event => panic!("{event:?}"),
        }
    }

    pub async fn code(&mut self) -> u32 {
        match self.next().await {
            Event::Code(_, code) => code,
            event => panic!("{event:?}"),
        }
    }

    /// The next transfer event that `wanted` accepts; other events may come before it.
    pub async fn transfer(&mut self, wanted: impl Fn(&Transfer) -> bool) -> Transfer {
        within(async {
            loop {
                match self.next().await {
                    Event::Transfer(transfer) if wanted(&transfer) => return transfer,
                    Event::Closed(reason) => panic!("{reason:?}"),
                    _ => {}
                }
            }
        })
        .await
    }

    /// Waits for the end of a transfer, which must have copied everything.
    pub async fn done(&mut self, direction: Direction) -> Transfer {
        let transfer = self.ended(direction).await;
        assert!(
            matches!(&transfer.state, State::Done { missing, skipped: 0, .. } if missing.is_empty()),
            "{:?}",
            transfer.state
        );
        transfer
    }

    pub async fn ended(&mut self, direction: Direction) -> Transfer {
        self.transfer(|transfer| transfer.direction == direction && transfer.state.ended())
            .await
    }

    pub async fn pair_with(&mut self, address: SocketAddr, other: &mut Pc) {
        self.sees(other.id, address);
        self.command(Command::Connect(other.id));
        for pc in [&mut *self, &mut *other] {
            pc.code().await;
            pc.command(Command::ConfirmCode(true));
        }
        for pc in [self, other] {
            while !matches!(pc.next().await, Event::Connected(_)) {}
        }
    }

    pub fn received(&self) -> Vec<String> {
        let entries = fs::read_dir(&*self.received).unwrap();
        let mut names: Vec<_> = entries
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }
}

fn nearby(id: PeerId, address: SocketAddr, door: Option<Door>) -> Nearby {
    let peer = Peer {
        id,
        name: "other".into(),
        addresses: vec![address],
    };
    Nearby {
        peer,
        listed: true,
        door,
    }
}

/// Two paired PCs that have just lost their connection; the wire between them stays cut.
pub async fn parted() -> (Pc, Pc, Wire) {
    let (mut a, mut b) = (Pc::start().await, Pc::start().await);
    let wire = Wire::to(b.address).await;
    a.pair_with(wire.address, &mut b).await;
    wire.cut();
    assert_eq!(a.next().await, Event::Reconnecting);
    assert_eq!(b.next().await, Event::Reconnecting);
    (a, b, wire)
}

pub async fn paired() -> (Pc, Pc) {
    let (mut a, mut b) = (Pc::start().await, Pc::start().await);
    a.pair_with(b.address, &mut b).await;
    (a, b)
}

/// The test plays the PC that dialled, and may break the rules.
pub async fn paired_by_hand() -> (Arc<Identity>, Connection, Pc) {
    let mut pc = Pc::start().await;
    let identity = Identity::generate();
    let connection = dial(&identity, pc.id, pc.address).await.ok().unwrap();
    let (connection, _) = initiate(connection, identity.id).await.ok().unwrap();
    pc.code().await;
    pc.command(Command::ConfirmCode(true));
    connection.outbox.control(Message::Confirm);
    connection.trust();
    while !matches!(pc.next().await, Event::Connected(_)) {}
    (identity, connection, pc)
}

/// The PC that the test plays has lost the first connection and opens another.
pub async fn reconnect_by_hand(identity: &Identity, pc: &Pc) -> Connection {
    let mut connection = dial(identity, pc.id, pc.address).await.ok().unwrap();
    connection.outbox.control(Message::Resume(1));
    match within(connection.incoming.recv()).await {
        Some(Message::Continue(2)) if pc.id < identity.id => {}
        Some(Message::Resume(1)) if identity.id < pc.id => {
            connection.outbox.control(Message::Continue(2));
        }
        message => panic!("{message:?}"),
    }
    connection.trust();
    connection
}

/// A link that can fall silent, as if a cable were pulled, and stop after a number of bytes.
pub struct Wire {
    pub address: SocketAddr,
    up: watch::Sender<bool>,
    /// How many bytes may still pass from the PC that dialled.
    budget: watch::Sender<usize>,
    connections: watch::Sender<usize>,
}

impl Wire {
    pub async fn to(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (up, budget) = (watch::Sender::new(true), watch::Sender::new(usize::MAX));
        let (state, allowance) = (up.clone(), budget.clone());
        let connections = watch::Sender::new(0);
        let accepted = connections.clone();
        tokio::spawn(async move {
            loop {
                let (near, _) = listener.accept().await.unwrap();
                accepted.send_modify(|connections| *connections += 1);
                let far = TcpStream::connect(target).await.unwrap();
                let mut state = state.subscribe();
                let allowance = allowance.clone();
                tokio::spawn(async move {
                    let ((near_read, near_write), (far_read, far_write)) =
                        (near.into_split(), far.into_split());
                    let unlimited = watch::Sender::new(usize::MAX);
                    let relays = pin!(async {
                        tokio::join!(
                            relay(near_read, far_write, allowance),
                            relay(far_read, near_write, unlimited)
                        );
                    });
                    let cut = async { drop(state.wait_for(|up| !up).await) };
                    tokio::select! {
                        biased;
                        // The sockets stay open: neither side is told.
                        () = cut => std::future::pending().await,
                        () = relays => {}
                    }
                });
            }
        });
        Self {
            address,
            up,
            budget,
            connections,
        }
    }

    /// Waits until a PC has dialled.
    pub async fn connected(&self) {
        let mut connections = self.connections.subscribe();
        within(connections.wait_for(|number| *number > 0))
            .await
            .unwrap();
    }

    pub fn cut(&self) {
        self.up.send_replace(false);
    }

    /// Connections from before `cut` stay silent.
    pub fn restore(&self) {
        self.up.send_replace(true);
    }

    pub fn allow(&self, bytes: usize) {
        self.budget.send_replace(bytes);
    }

    pub async fn used_up(&self) {
        let mut budget = self.budget.subscribe();
        within(budget.wait_for(|budget| *budget == 0))
            .await
            .unwrap();
    }
}

async fn relay(
    mut from: tcp::OwnedReadHalf,
    mut to: tcp::OwnedWriteHalf,
    budget: watch::Sender<usize>,
) {
    let mut buffer = vec![0; 16 << 10];
    let mut allowance = budget.subscribe();
    loop {
        let allowed = *allowance.wait_for(|budget| *budget > 0).await.unwrap();
        let limit = allowed.min(buffer.len());
        let Ok(length @ 1..) = from.read(&mut buffer[..limit]).await else {
            return;
        };
        if to.write_all(&buffer[..length]).await.is_err() {
            return;
        }
        budget.send_modify(|budget| *budget = budget.saturating_sub(length));
    }
}

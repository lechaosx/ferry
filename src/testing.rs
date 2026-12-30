use std::{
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
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
    time::timeout,
};

use crate::{
    Command, Direction, Event, Peer, PeerId, Reason, State, Transfer,
    discovery::Found,
    protocol::{Message, initiate},
    session,
    transport::{Arrival, Connection, Identity, dial, listen},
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

/// A PC on loopback that accepts connections.
pub async fn listening() -> (
    Arc<Identity>,
    SocketAddr,
    mpsc::Receiver<Result<Arrival, Reason>>,
) {
    let identity = Identity::generate();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, arrivals) = mpsc::channel(1);
    tokio::spawn(listen(identity.clone(), listener, sender));
    (identity, address, arrivals)
}

/// A running session, with loopback instead of Avahi.
pub struct Pc {
    pub id: PeerId,
    pub address: SocketAddr,
    /// Where the files to send are.
    pub folder: Scratch,
    pub received: Scratch,
    commands: Option<mpsc::UnboundedSender<Command>>,
    events: mpsc::UnboundedReceiver<Event>,
    peers: watch::Sender<Found>,
    /// Ends when the PC would no longer be announced.
    pub announced: oneshot::Receiver<()>,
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
        let (peers, seen) = watch::channel(Ok(vec![]));
        let (commands, queue) = mpsc::unbounded_channel();
        let (sender, events) = mpsc::unbounded_channel();
        let (announcing, announced) = oneshot::channel::<()>();
        let mut visible = JoinSet::new();
        visible.spawn(async {
            let _announcing = announcing;
            std::future::pending().await
        });
        tokio::spawn(session::run(
            identity,
            listener,
            visible,
            seen,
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
            peers,
            announced,
        }
    }

    pub fn sees(&self, id: PeerId, address: SocketAddr) {
        let peer = Peer {
            id,
            name: "other".into(),
            addresses: vec![address],
        };
        self.peers.send(Ok(vec![peer])).unwrap();
    }

    pub fn sees_nobody(&self) {
        self.peers.send(Ok(vec![])).unwrap();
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

pub async fn paired() -> (Pc, Pc) {
    let (mut a, mut b) = (Pc::start().await, Pc::start().await);
    a.pair_with(b.address, &mut b).await;
    (a, b)
}

/// The test plays the PC that dialled, and may break the rules.
pub async fn paired_by_hand() -> (Arc<Identity>, Connection, Pc) {
    let mut pc = Pc::start().await;
    let identity = Identity::generate();
    let connection = dial(&identity, pc.id, &[pc.address]).await.unwrap();
    let (connection, _) = initiate(connection, identity.id).await.unwrap();
    pc.code().await;
    pc.command(Command::ConfirmCode(true));
    connection.outbox.control(Message::Confirm);
    connection.trust();
    while !matches!(pc.next().await, Event::Connected(_)) {}
    (identity, connection, pc)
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

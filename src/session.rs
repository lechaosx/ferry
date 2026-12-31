use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};

use futures_util::future::{BoxFuture, FutureExt, pending};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::{AbortHandle, JoinSet},
    time::{Instant, sleep, sleep_until, timeout, timeout_at},
};

use crate::{
    Command, Event, Peer, PeerId, Reason,
    discovery::{Discovery, Door, Found},
    meeting::{Meeting, Meetings},
    protocol::{Failure, Message, initiate, respond},
    queue::Queue,
    transport::{Connection, FAREWELL, Identity, Newest, OPENING, listen},
};

/// How long it may take from selecting a peer to seeing the code.
const EXCHANGE: Duration = Duration::from_secs(5);
/// How many connections from other PCs may be opening at the same time, and how many may wait for their
/// first message. Together with everything else that is open, this stays below the usual limit of 1024
/// files.
const OPENINGS: usize = 256;
const WAITING: usize = 256;
/// How many connections are closed politely at the same time.
const CLOSING: usize = 64;
/// How many PCs that ask for a meeting are answered at the same time.
const ANSWERS: usize = 4;
/// How long one PC without a common version is not reported again, because it tries several times.
const REPORTED: Duration = Duration::from_secs(10);
/// How often a changed list of peers is told at most. Other PCs can change it faster than a window can
/// show it.
const LISTED: Duration = Duration::from_millis(100);

/// Runs until `commands` is closed.
pub async fn run(
    identity: Arc<Identity>,
    listener: TcpListener,
    discovery: Discovery,
    folder: PathBuf,
    mut commands: mpsc::UnboundedReceiver<Command>,
    events: mpsc::UnboundedSender<Event>,
) {
    let Discovery {
        announcement,
        mut nearby,
        running,
    } = discovery;
    let (sender, mut opened) = mpsc::channel(1);
    let mut listening = JoinSet::new();
    listening.spawn(listen(identity.clone(), listener, OPENINGS, sender.clone()));
    let queue = Queue::new(folder, events.clone());
    let mut session = Session {
        meetings: Meetings {
            identity,
            nearby: nearby.clone(),
            announcement,
            opened: sender,
        },
        events,
        queue,
        phase: Phase::Idle,
        shown: None,
        asked: HashMap::new(),
        answers: HashMap::new(),
        waiting: Newest::new(WAITING),
        arrivals: mpsc::channel(1),
        reported: None,
        closing: JoinSet::new(),
        farewell: None,
        open: true,
    };
    let mut quiet = Instant::now();
    while session.open || !session.closing.is_empty() {
        tokio::select! {
            command = commands.recv(), if session.open => match command {
                Some(command) => session.command(command).await,
                None => {
                    // The port and the name are free for the next start, even if partial files still have
                    // to be deleted or the peer still has to be told.
                    drop(std::mem::take(&mut listening));
                    session.close().await;
                }
            },
            Some(connection) = opened.recv() => match connection {
                Ok(connection) => session.opened(connection),
                Err(peer) => session.incompatible(peer).await,
            },
            Some(arrival) = session.arrivals.1.recv() => session.arrival(arrival).await,
            Some(_) = session.closing.join_next() => {}
            // While a disk is slow, the peer is not read from.
            step = session.phase.next(), if session.queue.has_room() => session.step(step).await,
            () = session.queue.work() => {}
            Ok(()) = async { sleep_until(quiet).await; nearby.changed().await }, if session.open => {
                quiet = Instant::now() + LISTED;
                let found = nearby.borrow_and_update().clone();
                session.found(found);
            }
        }
    }
    // While there are events, the app keeps running.
    let _events = session.events.clone();
    drop(session);
    running.join_all().await;
}

/// A connection with its first message.
struct Arrival {
    connection: Connection,
    opening: Message,
}

struct Session {
    meetings: Meetings,
    events: mpsc::UnboundedSender<Event>,
    queue: Queue,
    phase: Phase,
    /// The last list of peers.
    shown: Option<Result<Vec<Peer>, String>>,
    /// The last door of each PC that has asked for a meeting.
    asked: HashMap<PeerId, u16>,
    answers: HashMap<PeerId, Meeting>,
    /// Connections that have not sent their first message, which then goes to `arrivals`.
    waiting: Newest,
    arrivals: (mpsc::Sender<Arrival>, mpsc::Receiver<Arrival>),
    reported: Option<(PeerId, Instant)>,
    /// Connections that are being closed, and `farewell`.
    closing: JoinSet<()>,
    /// A paired peer that has not heard yet that the session has ended.
    farewell: Option<(PeerId, AbortHandle)>,
    open: bool,
}

enum Phase {
    Idle,
    Pairing {
        peer: Peer,
        /// Whether the user waits for this. Otherwise, only the code shows that a peer has connected.
        wanted: bool,
        until: Instant,
        stage: Stage,
    },
    Confirming {
        peer: Peer,
        connection: Connection,
        ours: bool,
        theirs: bool,
    },
    Paired {
        peer: Peer,
        /// How many connections this session has had.
        number: u64,
        link: Link,
    },
}

enum Stage {
    Reaching(#[expect(dead_code, reason = "it ends when dropped")] Meeting),
    Exchanging { initiator: bool, exchange: Exchange },
}

type Exchange = BoxFuture<'static, Result<(Connection, u32), Failure>>;

enum Link {
    Up(Connection),
    Down(Meeting),
}

enum Step {
    Exchanged(Result<(Connection, u32), Failure>),
    TooLate,
    Received(Message),
    Lost,
}

impl Phase {
    async fn next(&mut self) -> Step {
        match self {
            Self::Pairing { until, stage, .. } => {
                let exchanging = async {
                    match stage {
                        Stage::Reaching(_) => pending().await,
                        Stage::Exchanging { exchange, .. } => exchange.await,
                    }
                };
                let exchanged = timeout_at(*until, exchanging).await;
                exchanged.map_or(Step::TooLate, Step::Exchanged)
            }
            Self::Confirming { connection, .. }
            | Self::Paired {
                link: Link::Up(connection),
                ..
            } => connection
                .incoming
                .recv()
                .await
                .map_or(Step::Lost, Step::Received),
            Self::Idle
            | Self::Paired {
                link: Link::Down(_),
                ..
            } => pending().await,
        }
    }

    /// The PC that this one tries to reach.
    fn sought(&self) -> Option<PeerId> {
        match self {
            Self::Pairing {
                peer,
                stage: Stage::Reaching(_),
                ..
            }
            | Self::Paired {
                peer,
                link: Link::Down(_),
                ..
            } => Some(peer.id),
            _ => None,
        }
    }
}

impl Session {
    async fn command(&mut self, command: Command) {
        match (command, &mut self.phase) {
            (Command::Connect(id), Phase::Pairing { peer, wanted, .. }) if peer.id == id => {
                *wanted = true;
            }
            // The events of this session answer the command.
            (Command::Connect(id), Phase::Confirming { peer, .. } | Phase::Paired { peer, .. })
                if peer.id == id => {}
            (Command::Connect(id), phase) => {
                if !matches!(phase, Phase::Idle) {
                    self.end(Reason::Ended).await;
                }
                match self.known(id) {
                    Some(peer) => self.reach(peer, Instant::now() + EXCHANGE),
                    None => drop(self.events.send(Event::Closed(Reason::Unreachable))),
                }
            }
            (
                Command::ConfirmCode(true),
                Phase::Confirming {
                    connection, ours, ..
                },
            ) => {
                *ours = true;
                connection.outbox.control(Message::Confirm);
                self.confirmed();
            }
            (Command::ConfirmCode(false), Phase::Confirming { .. }) => {
                self.end(Reason::Declined).await
            }
            (
                Command::Disconnect,
                Phase::Pairing { .. } | Phase::Confirming { .. } | Phase::Paired { .. },
            ) => {
                self.end(Reason::Ended).await;
            }
            (Command::Add(paths), _) => self.queue.add(paths),
            (Command::ReceiveInto(folder), _) => self.queue.receive_into(folder),
            (Command::Cancel(id), _) => self.queue.cancel(id),
            _ => {}
        }
    }

    fn found(&mut self, found: Found) {
        let asking: Vec<_> = found
            .iter()
            .flatten()
            .filter_map(|pc| match pc.door {
                Some(Door { port, asks: true }) => Some((pc.peer.id, port)),
                _ => None,
            })
            .collect();
        let peers = found.map(|found| {
            let listed = found.into_iter().filter(|pc| pc.listed);
            listed.map(|pc| pc.peer).collect::<Vec<_>>()
        });
        if self.shown.as_ref() != Some(&peers) {
            self.shown = Some(peers.clone());
            let _ = self.events.send(match peers {
                Ok(peers) => Event::Peers(peers),
                Err(reason) => Event::DiscoveryFailed(reason),
            });
        }
        self.answers.retain(|_, meeting| !meeting.is_over());
        for (peer, port) in &asking {
            let again = self.asked.get(peer) == Some(port);
            let sought = self
                .phase
                .sought()
                .or(self.farewell.as_ref().map(|(id, _)| *id));
            if !again
                && sought != Some(*peer)
                && !self.answers.contains_key(peer)
                && self.answers.len() < ANSWERS
            {
                self.answers.insert(*peer, self.meetings.answer(*peer));
            }
        }
        self.asked = asking.into_iter().collect();
    }

    /// Several connections to the same peer can be opened at the same time. All but one stay without a first
    /// message until they are closed.
    fn opened(&mut self, connection: Connection) {
        let id = connection.peer;
        if let Some((_, farewell)) = self.farewell.take_if(|(peer, _)| *peer == id) {
            farewell.abort();
            connection.outbox.control(Message::Ended);
            let first = self.first(connection);
            self.closing.spawn(first);
            return;
        }
        match &mut self.phase {
            Phase::Pairing {
                peer,
                stage: stage @ Stage::Reaching(_),
                ..
            } if peer.id == id => {
                *stage = Stage::Exchanging {
                    initiator: true,
                    exchange: initiate(connection, self.meetings.identity.id).boxed(),
                };
                return;
            }
            Phase::Paired {
                peer,
                number,
                link: Link::Down(_),
            } if peer.id == id => connection.outbox.control(Message::Resume(*number)),
            _ => {}
        }
        self.wait(connection);
    }

    fn wait(&mut self, connection: Connection) {
        let first = self.first(connection);
        self.waiting.spawn(first);
    }

    /// Passes a connection on once it has a first message.
    fn first(&self, mut connection: Connection) -> impl Future<Output = ()> + use<> {
        let arrivals = self.arrivals.0.clone();
        let passing = timeout(OPENING, async move {
            if let Some(opening) = connection.incoming.recv().await {
                let _ = arrivals
                    .send(Arrival {
                        connection,
                        opening,
                    })
                    .await;
            }
        });
        passing.map(drop)
    }

    async fn arrival(
        &mut self,
        Arrival {
            connection,
            opening,
        }: Arrival,
    ) {
        let me = self.meetings.identity.id;
        let id = connection.peer;
        match (opening, &mut self.phase) {
            (Message::Commit(commitment), Phase::Idle) if self.open => {
                self.answer(connection, commitment, false)
            }
            (
                Message::Commit(commitment),
                Phase::Pairing {
                    peer,
                    wanted,
                    stage,
                    ..
                },
            ) if peer.id == id => {
                // Both users have selected the other PC. Both PCs decide the same way who has started.
                if me > id
                    || !matches!(
                        stage,
                        Stage::Exchanging {
                            initiator: true,
                            ..
                        }
                    )
                {
                    let wanted = *wanted;
                    self.answer(connection, commitment, wanted);
                }
            }
            // The peer has ended the session while it could not tell.
            (Message::Commit(commitment), Phase::Paired { peer, .. }) if peer.id == id => {
                self.end(Reason::Ended).await;
                self.answer(connection, commitment, false);
            }
            (Message::Resume(lost), Phase::Paired { peer, number, link }) if peer.id == id => {
                let up = matches!(link, Link::Up(_));
                // Otherwise, it was opened together with the current one.
                if up && lost != *number {
                    return;
                }
                if me < id {
                    let next = *number + 1;
                    connection.outbox.control(Message::Continue(next));
                    self.linked(connection, next);
                } else {
                    connection.outbox.control(Message::Resume(*number));
                    if up {
                        self.unlinked();
                    }
                    self.wait(connection);
                }
            }
            (Message::Continue(number), Phase::Paired { peer, .. }) if peer.id == id && me > id => {
                self.linked(connection, number);
            }
            (Message::Ended | Message::Bye, Phase::Paired { peer, link, .. }) if peer.id == id => {
                *link = Link::Up(connection);
                self.end(Reason::Ended).await;
            }
            // Without an answer, the peer would try again.
            (Message::Commit(_) | Message::Resume(_), _) if self.closing.len() < CLOSING => {
                self.closing.spawn(connection.close());
            }
            _ => {}
        }
    }

    async fn incompatible(&mut self, id: PeerId) {
        let again = |(last, at): (PeerId, Instant)| last == id && at.elapsed() < REPORTED;
        match &self.phase {
            Phase::Pairing {
                peer,
                stage: Stage::Reaching(_),
                ..
            } if peer.id == id => self.end(Reason::Incompatible).await,
            // It has not proved its id, so it must not disturb a session with the PC of that id.
            Phase::Idle if self.open && !self.reported.is_some_and(again) => {
                let _ = self.events.send(Event::Incompatible);
            }
            _ => {}
        }
        self.reported = Some((id, Instant::now()));
    }

    async fn step(&mut self, step: Step) {
        match (step, &mut self.phase) {
            (Step::Exchanged(Ok((connection, code))), Phase::Pairing { peer, .. }) => {
                let peer = peer.clone();
                let _ = self.events.send(Event::Code(peer.clone(), code));
                self.phase = Phase::Confirming {
                    peer,
                    connection,
                    ours: false,
                    theirs: false,
                };
            }
            (
                Step::Exchanged(Err(Failure::Lost)),
                Phase::Pairing {
                    peer,
                    wanted: true,
                    until,
                    ..
                },
            ) => {
                let (peer, until) = (peer.clone(), *until);
                self.reach(peer, until);
            }
            (Step::Exchanged(Err(_)), _) => self.end(Reason::Declined).await,
            (Step::TooLate, _) => self.end(Reason::Unreachable).await,
            (Step::Received(Message::Confirm), Phase::Confirming { theirs, .. }) => {
                *theirs = true;
                self.confirmed();
            }
            (Step::Received(_), Phase::Confirming { .. }) => self.end(Reason::Declined).await,
            (Step::Received(Message::Bye), _) => self.end(Reason::Ended).await,
            (Step::Received(message), _) => self.queue.message(message),
            (Step::Lost, Phase::Paired { .. }) => self.unlinked(),
            (Step::Lost, _) => self.end(Reason::Unreachable).await,
            (Step::Exchanged(Ok(_)), _) => {}
        }
    }

    fn known(&self, id: PeerId) -> Option<Peer> {
        let nearby = self.meetings.nearby.borrow();
        let known = nearby.iter().flatten().find(|pc| pc.peer.id == id)?;
        Some(known.peer.clone())
    }

    fn reach(&mut self, peer: Peer, until: Instant) {
        let meeting = self.meetings.meet(peer.id, peer.addresses.clone());
        self.pair(peer, true, until, Stage::Reaching(meeting));
    }

    fn answer(&mut self, connection: Connection, commitment: [u8; 32], wanted: bool) {
        // Announcements may not get through a firewall that lets the connection pass.
        let peer = self.known(connection.peer).unwrap_or_else(|| Peer {
            id: connection.peer,
            name: connection.address.ip().to_string(),
            addresses: vec![],
        });
        let exchange = respond(connection, self.meetings.identity.id, commitment).boxed();
        let stage = Stage::Exchanging {
            initiator: false,
            exchange,
        };
        self.pair(peer, wanted, Instant::now() + EXCHANGE, stage);
    }

    fn pair(&mut self, peer: Peer, wanted: bool, until: Instant, stage: Stage) {
        // Told late, the end of the last session would end this one.
        if let Some((_, farewell)) = self.farewell.take_if(|(id, _)| *id == peer.id) {
            farewell.abort();
        }
        self.phase = Phase::Pairing {
            peer,
            wanted,
            until,
            stage,
        };
    }

    fn confirmed(&mut self) {
        match std::mem::replace(&mut self.phase, Phase::Idle) {
            Phase::Confirming {
                peer,
                connection,
                ours: true,
                theirs: true,
            } => {
                // Whatever still comes from the connections that pairing did not need, such as the start of
                // another pairing because both users had selected the other PC, is not about this session.
                self.arrivals = mpsc::channel(1);
                self.link(peer, connection, 1);
            }
            waiting => self.phase = waiting,
        }
    }

    fn unlinked(&mut self) {
        if let Phase::Paired { peer, link, .. } = &mut self.phase {
            *link = Link::Down(self.meetings.meet(peer.id, peer.addresses.clone()));
            self.queue.unlinked();
            let _ = self.events.send(Event::Reconnecting);
        }
    }

    fn linked(&mut self, connection: Connection, number: u64) {
        match std::mem::replace(&mut self.phase, Phase::Idle) {
            Phase::Paired { peer, link, .. } => {
                // The peer may notice first that a connection is lost.
                if let Link::Up(_) = link {
                    self.queue.unlinked();
                    let _ = self.events.send(Event::Reconnecting);
                }
                self.link(peer, connection, number);
            }
            other => self.phase = other,
        }
    }

    fn link(&mut self, mut peer: Peer, connection: Connection, number: u64) {
        // They are needed once the peer is no longer announced, for example because the network is gone.
        if let Some(known) = self.known(peer.id) {
            peer.addresses = known.addresses;
        }
        connection.trust();
        let _ = self.events.send(Event::Connected(peer.clone()));
        self.queue.linked(connection.outbox.clone());
        self.phase = Phase::Paired {
            peer,
            number,
            link: Link::Up(connection),
        };
    }

    /// Files added before pairing stay in the queue; everything else ends with the session.
    async fn end(&mut self, reason: Reason) {
        match std::mem::replace(&mut self.phase, Phase::Idle) {
            Phase::Pairing { wanted: false, .. } => return,
            Phase::Idle | Phase::Pairing { .. } => {}
            Phase::Confirming { connection, .. } => drop(self.closing.spawn(connection.close())),
            Phase::Paired { peer, link, .. } => {
                match link {
                    Link::Up(connection) => drop(self.closing.spawn(connection.close())),
                    // `opened` tells the peer.
                    Link::Down(meeting) => {
                        let farewell = self.closing.spawn(async move {
                            let _meeting = meeting;
                            sleep(FAREWELL).await;
                        });
                        self.farewell = Some((peer.id, farewell));
                    }
                }
                self.queue.clear().await;
            }
        }
        let _ = self.events.send(Event::Closed(reason));
    }

    async fn close(&mut self) {
        self.open = false;
        self.answers.clear();
        self.meetings
            .announcement
            .send_modify(|announcement| announcement.listed = false);
        self.end(Reason::Ended).await;
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        net::{IpAddr, Ipv4Addr, SocketAddr},
    };

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        task::yield_now,
    };

    use super::*;
    use crate::{
        Direction, Reason, State,
        entry::scan,
        meeting::RETRY,
        protocol::{Message, Piece, Progress, initiate},
        testing::{
            Pc, Scratch, Wire, dial, listening, paired, paired_by_hand, parted, reconnect_by_hand,
            within,
        },
    };

    #[tokio::test]
    async fn nothing_is_accepted_before_both_confirm() {
        let mut receiver = Pc::start().await;
        let source = Pc::start().await;
        fs::write(source.folder.join("a"), "contents").unwrap();
        let attacker = Identity::generate();
        let connection = dial(&attacker, receiver.id, receiver.address).await;
        let pairing = initiate(connection.ok().unwrap(), attacker.id).await;
        let (mut connection, _) = pairing.ok().unwrap();
        receiver.code().await;

        let manifest = scan(&source.folder.join("a")).unwrap();
        let piece = Piece {
            to: Progress { node: 1, offset: 0 },
            missing: [].into(),
            bytes: b"contents".into(),
        };
        connection.outbox.control(Message::Confirm);
        connection
            .outbox
            .control(Message::Queue([(0, "a".into())].into()));
        connection
            .outbox
            .control(Message::Offer(0, manifest.into()));
        connection.outbox.control(Message::Data(0, piece));

        // The connection ends, which shows that everything sent before was handled.
        assert!(matches!(
            within(connection.incoming.recv()).await,
            Some(Message::Bye)
        ));
        assert_eq!(receiver.next().await, Event::Closed(Reason::Declined));
        assert_eq!(receiver.received(), [""; 0]);
    }

    #[tokio::test]
    async fn simultaneous_connect_gives_one_session() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        a.sees(b.id, b.address);
        b.sees(a.id, a.address);

        a.command(Command::Connect(b.id));
        b.command(Command::Connect(a.id));

        let (Event::Code(first, code), Event::Code(second, other)) =
            (a.next().await, b.next().await)
        else {
            panic!()
        };
        assert_eq!((first.id, second.id, code), (b.id, a.id, other));
        a.command(Command::ConfirmCode(true));
        b.command(Command::ConfirmCode(true));
        assert!(matches!(a.next().await, Event::Connected(peer) if peer.id == b.id));
        assert!(matches!(b.next().await, Event::Connected(peer) if peer.id == a.id));
        // Both ends must belong to the same connection.
        fs::write(a.folder.join("a"), "contents").unwrap();
        a.add("a");
        b.done(Direction::Receiving).await;
        a.done(Direction::Sending).await;
    }

    #[tokio::test]
    async fn both_sides_send_at_the_same_time() {
        let (mut a, mut b) = paired().await;
        let (big_a, big_b) = (vec![b'a'; 20_000_000], vec![b'b'; 20_000_000]);
        fs::write(a.folder.join("from a"), &big_a).unwrap();
        fs::write(b.folder.join("from b"), &big_b).unwrap();

        a.add("from a");
        b.add("from b");

        tokio::join!(a.done(Direction::Receiving), b.done(Direction::Receiving));
        assert!(fs::read(b.received.join("from a")).unwrap() == big_a);
        assert!(fs::read(a.received.join("from b")).unwrap() == big_b);
    }

    #[tokio::test]
    async fn another_peer_cannot_reconnect() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        let wire = Wire::to(b.address).await;
        a.pair_with(wire.address, &mut b).await;
        wire.cut();
        assert_eq!(b.next().await, Event::Reconnecting);

        let attacker = Identity::generate();
        let connection = dial(&attacker, b.id, b.address).await;
        let mut connection = connection.ok().unwrap();
        connection.outbox.control(Message::Resume(1));

        assert!(matches!(
            within(connection.incoming.recv()).await,
            Some(Message::Bye)
        ));
        wire.restore();
        assert!(matches!(b.next().await, Event::Connected(peer) if peer.id == a.id));
    }

    #[tokio::test]
    async fn pcs_without_a_common_version_both_tell_their_users() {
        let mut later = Arc::into_inner(Identity::generate()).unwrap();
        later.versions = vec![b"ferry/later".into()];
        let mut a = Pc::start().await;
        let mut b = Pc::with(later.into(), Scratch::new()).await;
        a.sees(b.id, b.address);

        a.command(Command::Connect(b.id));

        assert_eq!(a.next().await, Event::Closed(Reason::Incompatible));
        assert_eq!(b.next().await, Event::Incompatible);
    }

    #[tokio::test]
    async fn stranger_without_a_common_version_does_not_end_the_session_of_the_lost_peer() {
        let (a, mut b, wire) = parted().await;
        let mut stranger = Arc::into_inner(Identity::generate()).unwrap();
        stranger.id = a.id;
        stranger.versions = vec![b"ferry/later".into()];

        let refused = dial(&stranger, b.id, b.address).await;

        assert!(refused.is_err());
        wire.restore();
        assert!(matches!(b.next().await, Event::Connected(_)));
    }

    #[tokio::test]
    async fn other_programs_that_connect_are_not_reported() {
        let mut a = Pc::start().await;
        let mut browser = TcpStream::connect(a.address).await.unwrap();
        browser.write_all(&[b'x'; 100]).await.unwrap();

        let _ = within(browser.read_to_end(&mut vec![])).await;

        // What was reported about the browser would come before this.
        let _ = silent_stranger(&a).await;
        a.command(Command::Add(vec!["/nowhere".into()]));
        assert!(matches!(a.next().await, Event::Transfer(_)));
    }

    #[tokio::test]
    async fn wrong_code_closes_both_sides() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        a.sees(b.id, b.address);
        a.command(Command::Connect(b.id));
        a.code().await;
        b.code().await;

        a.command(Command::ConfirmCode(true));
        b.command(Command::ConfirmCode(false));

        assert_eq!(a.next().await, Event::Closed(Reason::Declined));
        assert_eq!(b.next().await, Event::Closed(Reason::Declined));
    }

    #[tokio::test]
    async fn files_added_before_pairing_wait() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        fs::write(a.folder.join("one"), "1").unwrap();
        fs::write(a.folder.join("two"), "2").unwrap();
        a.add("one");
        a.add("two");
        for _ in 0..2 {
            assert!(
                matches!(a.next().await, Event::Transfer(transfer) if transfer.state == State::Queued)
            );
        }

        a.pair_with(b.address, &mut b).await;

        b.done(Direction::Receiving).await;
        b.done(Direction::Receiving).await;
        assert_eq!(b.received(), ["one", "two"]);
    }

    /// Every connection to it is rejected.
    const BLOCKED: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 1);

    #[tokio::test]
    async fn pcs_that_nobody_can_connect_to_meet_at_their_doors() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        a.is_seen_by(&b, BLOCKED);
        b.is_seen_by(&a, BLOCKED);

        a.command(Command::Connect(b.id));

        assert_eq!(a.code().await, b.code().await);
    }

    #[tokio::test]
    async fn lost_peer_that_nobody_can_connect_to_is_met_again() {
        let (a, mut b, _lost) = parted().await;

        a.is_seen_by(&b, BLOCKED);
        b.is_seen_by(&a, BLOCKED);

        assert!(matches!(b.next().await, Event::Connected(_)));
    }

    #[tokio::test]
    async fn peer_that_nobody_can_connect_to_is_told_that_the_session_has_ended() {
        let (mut a, mut b, _lost) = parted().await;
        a.close();
        assert_eq!(a.next().await, Event::Closed(Reason::Ended));

        a.is_seen_by(&b, BLOCKED);
        b.is_seen_by(&a, BLOCKED);

        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
    }

    #[tokio::test]
    async fn connected_pc_tells_others_that_it_is_busy() {
        let (_a, b) = paired().await;
        let mut c = Pc::start().await;
        b.is_seen_by(&c, BLOCKED);
        c.is_seen_by(&b, BLOCKED);

        c.command(Command::Connect(b.id));

        assert_eq!(c.next().await, Event::Closed(Reason::Declined));
    }

    #[tokio::test(start_paused = true)]
    async fn many_changes_nearby_are_told_together() {
        let mut pc = Pc::start().await;

        for number in 1..=100 {
            pc.sees(PeerId([number; 32]), BLOCKED);
            yield_now().await;
        }

        let mut lists = 0;
        while !matches!(pc.peers().await[..], [ref peer] if peer.id == PeerId([100; 32])) {
            lists += 1;
        }
        assert!(lists <= 1, "{lists}");
    }

    #[tokio::test]
    async fn few_strangers_that_ask_for_a_meeting_are_answered_at_once() {
        let mut pc = Pc::start().await;

        pc.is_asked_by((0..100).map(|number| PeerId([number; 32])), BLOCKED);

        pc.answers(ANSWERS).await;
        // Everything the strangers caused has started before this.
        pc.command(Command::Add(vec!["/nowhere".into()]));
        pc.next().await;
        pc.answers(ANSWERS).await;
    }

    #[tokio::test]
    async fn disconnecting_ends_both_sides() {
        let (mut a, mut b) = paired().await;

        a.command(Command::Disconnect);

        assert_eq!(a.next().await, Event::Closed(Reason::Ended));
        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
    }

    /// A PC that has started to pair with `pc` and leaves it at that.
    async fn silent_stranger(pc: &Pc) -> Connection {
        let connection = dial(&Identity::generate(), pc.id, pc.address).await;
        let mut connection = connection.ok().unwrap();
        connection.outbox.control(Message::Commit([0; 32]));
        assert!(matches!(
            within(connection.incoming.recv()).await,
            Some(Message::Nonce(_))
        ));
        connection
    }

    #[tokio::test]
    async fn silent_stranger_does_not_block_connecting() {
        let (mut a, b) = (Pc::start().await, Pc::start().await);
        a.sees(b.id, b.address);
        let _stranger = silent_stranger(&a).await;

        a.command(Command::Connect(b.id));

        a.code().await;
    }

    #[tokio::test]
    async fn peer_that_only_stays_connected_is_dropped() {
        let pc = Pc::start().await;
        let connection = dial(&Identity::generate(), pc.id, pc.address).await;

        let dropped = within(connection.ok().unwrap().incoming.recv()).await;

        assert!(dropped.is_none());
    }

    #[tokio::test]
    async fn peer_that_never_answers_is_unreachable() {
        let mut a = Pc::start().await;
        let (them, address, mut opened) = listening().await;
        a.sees(them.id, address);

        a.command(Command::Connect(them.id));
        let _silent = within(opened.recv()).await.unwrap().unwrap();

        assert_eq!(a.next().await, Event::Closed(Reason::Unreachable));
    }

    #[tokio::test]
    async fn slower_of_two_simultaneous_connections_is_not_awaited() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        if a.id > b.id {
            std::mem::swap(&mut a, &mut b);
        }
        let wire = Wire::to(b.address).await;
        wire.allow(0);
        a.sees(b.id, wire.address);
        b.sees(a.id, a.address);
        a.command(Command::Connect(b.id));
        wire.connected().await;

        b.command(Command::Connect(a.id));

        assert_eq!(a.code().await, b.code().await);
    }

    #[tokio::test]
    async fn disconnecting_while_the_link_is_down_ends_both_sides_once_it_is_back() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        let wire = Wire::to(b.address).await;
        a.pair_with(wire.address, &mut b).await;
        wire.cut();
        assert_eq!(a.next().await, Event::Reconnecting);
        assert_eq!(b.next().await, Event::Reconnecting);

        a.command(Command::Disconnect);
        assert_eq!(a.next().await, Event::Closed(Reason::Ended));
        wire.restore();

        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
    }

    #[tokio::test]
    async fn peers_that_have_both_ended_the_lost_session_can_pair_again() {
        let (mut a, mut b, wire) = parted().await;
        for pc in [&mut a, &mut b] {
            pc.command(Command::Disconnect);
            assert_eq!(pc.next().await, Event::Closed(Reason::Ended));
        }

        a.command(Command::Connect(b.id));
        wire.restore();

        assert_eq!(a.code().await, b.code().await);
    }

    #[tokio::test]
    async fn closed_app_is_not_announced_while_it_looks_for_the_lost_peer() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        let wire = Wire::to(b.address).await;
        a.pair_with(wire.address, &mut b).await;
        wire.cut();
        assert_eq!(a.next().await, Event::Reconnecting);

        a.close();
        assert_eq!(a.next().await, Event::Closed(Reason::Ended));
        a.unlisted().await;
        wire.restore();

        while b.next().await != Event::Closed(Reason::Ended) {}
    }

    #[tokio::test]
    async fn selected_pc_that_closes_while_the_link_is_down_ends_both_sides() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        let wires = [Wire::to(a.address).await, Wire::to(b.address).await];
        b.sees(a.id, wires[0].address);
        a.pair_with(wires[1].address, &mut b).await;
        for wire in &wires {
            wire.cut();
        }
        assert_eq!(a.next().await, Event::Reconnecting);
        assert_eq!(b.next().await, Event::Reconnecting);
        // The others are forgotten when the network of a PC goes down.
        b.sees_nobody();

        b.close();
        wires[0].restore();

        assert_eq!(a.next().await, Event::Closed(Reason::Ended));
    }

    #[tokio::test]
    async fn end_of_the_last_session_does_not_end_the_next() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        let wire = Wire::to(b.address).await;
        a.pair_with(wire.address, &mut b).await;
        wire.cut();
        assert_eq!(a.next().await, Event::Reconnecting);
        assert_eq!(b.next().await, Event::Reconnecting);
        a.command(Command::Disconnect);
        assert_eq!(a.next().await, Event::Closed(Reason::Ended));

        a.sees(b.id, b.address);
        a.command(Command::Connect(b.id));
        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
        for pc in [&mut a, &mut b] {
            pc.code().await;
            pc.command(Command::ConfirmCode(true));
        }
        for pc in [&mut a, &mut b] {
            assert!(matches!(pc.next().await, Event::Connected(_)));
        }

        // Long enough for the farewell to try again.
        sleep(4 * RETRY).await;
        a.command(Command::Add(vec!["/nowhere".into()]));
        assert!(matches!(b.next().await, Event::Transfer(_)));
    }

    #[tokio::test]
    async fn loss_that_only_the_peer_has_noticed_is_reported() {
        let (identity, _lost, mut b) = paired_by_hand().await;

        let _connection = reconnect_by_hand(&identity, &b).await;

        assert_eq!(b.next().await, Event::Reconnecting);
        assert!(matches!(b.next().await, Event::Connected(_)));
    }

    #[tokio::test]
    async fn connection_that_was_opened_before_the_current_one_does_not_replace_it() {
        let (identity, _lost, mut b) = paired_by_hand().await;
        let _current = reconnect_by_hand(&identity, &b).await;
        assert_eq!(b.next().await, Event::Reconnecting);
        assert!(matches!(b.next().await, Event::Connected(_)));

        let mut outdated = dial(&identity, b.id, b.address).await.ok().unwrap();
        outdated.outbox.control(Message::Resume(1));

        assert!(within(outdated.incoming.recv()).await.is_none());
        b.command(Command::Add(vec!["/nowhere".into()]));
        assert!(matches!(b.next().await, Event::Transfer(_)));
    }

    /// Both users have selected the other PC, and each PC has started on a connection of its own.
    #[tokio::test]
    async fn pc_with_the_lower_id_has_started_if_both_have() {
        for lower in [true, false] {
            let mut pc = Pc::start().await;
            let (them, address, mut opened) = loop {
                let other = listening().await;
                if (pc.id < other.0.id) == lower {
                    break other;
                }
            };
            pc.sees(them.id, address);
            pc.command(Command::Connect(them.id));
            let mut first = within(opened.recv()).await.unwrap().unwrap();
            let Some(Message::Commit(commitment)) = within(first.incoming.recv()).await else {
                panic!()
            };

            let mut second = dial(&them, pc.id, pc.address).await.ok().unwrap();
            let code = if lower {
                second.outbox.control(Message::Commit([0; 32]));
                assert!(within(second.incoming.recv()).await.is_none());
                within(respond(first, them.id, commitment)).await
            } else {
                within(initiate(second, them.id)).await
            };

            assert_eq!(code.ok().unwrap().1, pc.code().await);
        }
    }

    #[tokio::test]
    async fn connection_from_before_the_session_does_not_end_it() {
        for late in [Message::Commit([0; 32]), Message::Ended] {
            let mut pc = Pc::start().await;
            let identity = Identity::generate();
            let mut unused = dial(&identity, pc.id, pc.address).await.ok().unwrap();
            let connection = dial(&identity, pc.id, pc.address).await.ok().unwrap();
            let (connection, _) = initiate(connection, identity.id).await.ok().unwrap();
            pc.code().await;
            pc.command(Command::ConfirmCode(true));
            connection.outbox.control(Message::Confirm);
            assert!(matches!(pc.next().await, Event::Connected(_)));

            unused.outbox.control(late);

            assert!(within(unused.incoming.recv()).await.is_none());
            pc.command(Command::Add(vec!["/nowhere".into()]));
            assert!(matches!(pc.next().await, Event::Transfer(_)));
        }
    }

    #[tokio::test]
    async fn peer_that_has_ended_the_lost_session_can_pair_again() {
        let (identity, _lost, mut b) = paired_by_hand().await;

        let connection = dial(&identity, b.id, b.address).await;
        let _again = initiate(connection.ok().unwrap(), identity.id).await;

        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
        b.code().await;
    }
}

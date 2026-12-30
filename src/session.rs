use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use futures_util::future::{BoxFuture, FutureExt, pending};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    task::{AbortHandle, JoinSet},
    time::{sleep, timeout},
};

use crate::{
    Command, Event, Peer, PeerId, Reason,
    discovery::Found,
    protocol::{Message, initiate, respond},
    queue::Queue,
    transport::{Arrival, Connection, FAREWELL, Identity, dial, listen},
};

const RETRY: Duration = Duration::from_millis(250);
/// How long it may take from selecting a peer to seeing the code.
const EXCHANGE: Duration = Duration::from_secs(5);
/// How many connections are closed politely at the same time.
const CLOSING: usize = 64;

/// Runs until `commands` is closed. `visible` is what announces this PC.
pub async fn run(
    identity: Arc<Identity>,
    listener: TcpListener,
    mut visible: JoinSet<()>,
    mut peers: watch::Receiver<Found>,
    folder: PathBuf,
    mut commands: mpsc::UnboundedReceiver<Command>,
    events: mpsc::UnboundedSender<Event>,
) {
    let (sender, mut arrivals) = mpsc::channel(1);
    visible.spawn(listen(identity.clone(), listener, sender));
    let queue = Queue::new(folder, events.clone());
    let mut session = Session {
        identity,
        peers: peers.clone(),
        events,
        queue,
        phase: Phase::Idle,
        closing: JoinSet::new(),
        farewell: None,
    };
    loop {
        tokio::select! {
            command = commands.recv() => match command {
                Some(command) => session.command(command).await,
                None => break,
            },
            Some(arrival) = arrivals.recv() => match arrival {
                Ok(arrival) => session.arrival(arrival).await,
                Err(reason) => session.turned_away(reason),
            },
            Some(_) = session.closing.join_next() => {}
            // While a disk is slow, the peer is not read from.
            step = session.phase.next(), if session.queue.has_room() => session.step(step).await,
            () = session.queue.work() => {}
            Ok(()) = peers.changed() => {
                let _ = session.events.send(match peers.borrow_and_update().clone() {
                    Ok(peers) => Event::Peers(peers),
                    Err(reason) => Event::DiscoveryFailed(reason),
                });
            }
        }
    }
    // The port and the name are free for the next start, even if partial files still have to be deleted or
    // the peer still has to be told.
    drop(visible);
    session.end(Reason::Ended).await;
    while session.closing.join_next().await.is_some() {}
}

struct Session {
    identity: Arc<Identity>,
    peers: watch::Receiver<Found>,
    events: mpsc::UnboundedSender<Event>,
    queue: Queue,
    phase: Phase,
    /// Connections that are being closed, and lost ones whose peer still has to be told.
    closing: JoinSet<()>,
    farewell: Option<(PeerId, AbortHandle)>,
}

enum Phase {
    Idle,
    Pairing {
        peer: Peer,
        initiator: bool,
        /// Whether the user waits for this. Otherwise, only the code shows that a peer has connected.
        wanted: bool,
        exchange: BoxFuture<'static, Result<(Connection, u32), Reason>>,
        /// From the same peer. Kept open, because the peer would take its end for a refusal.
        spare: Option<(Connection, [u8; 32])>,
    },
    Confirming {
        peer: Peer,
        initiator: bool,
        connection: Connection,
        ours: bool,
        theirs: bool,
    },
    Paired {
        peer: Peer,
        initiator: bool,
        link: Link,
    },
}

enum Link {
    Up(Connection),
    /// Resolves when the peer has been reached again; never on the PC that did not dial.
    Down(BoxFuture<'static, Connection>),
}

enum Step {
    Exchanged(Result<(Connection, u32), Reason>),
    Redialled(Connection),
    Received(Message),
    Lost,
}

impl Phase {
    async fn next(&mut self) -> Step {
        match self {
            Self::Idle => pending().await,
            Self::Pairing { exchange, .. } => Step::Exchanged(exchange.await),
            Self::Confirming { connection, .. }
            | Self::Paired {
                link: Link::Up(connection),
                ..
            } => connection
                .incoming
                .recv()
                .await
                .map_or(Step::Lost, Step::Received),
            Self::Paired {
                link: Link::Down(redial),
                ..
            } => Step::Redialled(redial.await),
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
                    Some(peer) => self.connect(peer),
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

    async fn arrival(
        &mut self,
        Arrival {
            connection,
            opening,
        }: Arrival,
    ) {
        match (opening, &mut self.phase) {
            (Message::Commit(commitment), Phase::Idle) => {
                self.answer(connection, commitment, false)
            }
            // Both sides decide the same way, so exactly one of the two connections is kept.
            (
                Message::Commit(commitment),
                Phase::Pairing {
                    peer,
                    initiator: true,
                    spare,
                    ..
                },
            ) if peer.id == connection.peer => {
                if connection.peer < self.identity.id {
                    self.answer(connection, commitment, true);
                } else {
                    *spare = Some((connection, commitment));
                }
            }
            // The peer has ended the session while it could not tell.
            (Message::Commit(commitment), Phase::Paired { peer, .. })
                if peer.id == connection.peer =>
            {
                self.end(Reason::Ended).await;
                self.answer(connection, commitment, false);
            }
            (Message::Resume, Phase::Paired { peer, link, .. }) if peer.id == connection.peer => {
                // The peer may notice first that a connection is lost.
                if let Link::Up(_) = link {
                    self.unlinked();
                }
                self.linked(connection);
            }
            // Without an answer, the peer would try again.
            (Message::Resume, _) if self.closing.len() < CLOSING => {
                self.closing.spawn(connection.close());
            }
            _ => {}
        }
    }

    fn turned_away(&self, reason: Reason) {
        // During a session, this would look like its end.
        if let Phase::Idle = self.phase {
            let _ = self.events.send(Event::Closed(reason));
        }
    }

    async fn step(&mut self, step: Step) {
        match (step, &mut self.phase) {
            (
                Step::Exchanged(Ok((connection, code))),
                Phase::Pairing {
                    peer, initiator, ..
                },
            ) => {
                let (peer, initiator) = (peer.clone(), *initiator);
                let _ = self.events.send(Event::Code(peer.clone(), code));
                self.phase = Phase::Confirming {
                    peer,
                    initiator,
                    connection,
                    ours: false,
                    theirs: false,
                };
            }
            (Step::Exchanged(Err(reason)), Phase::Pairing { spare, .. }) => match spare.take() {
                Some((connection, commitment)) => self.answer(connection, commitment, true),
                None => self.end(reason).await,
            },
            (Step::Redialled(connection), _) => self.linked(connection),
            (Step::Received(Message::Confirm), Phase::Confirming { theirs, .. }) => {
                *theirs = true;
                self.confirmed();
            }
            (Step::Received(_), Phase::Confirming { .. }) => self.end(Reason::Declined).await,
            (Step::Received(Message::Bye), _) => self.end(Reason::Ended).await,
            (Step::Received(message), _) => self.queue.message(message),
            (
                Step::Lost,
                Phase::Paired {
                    peer,
                    initiator,
                    link: link @ Link::Up(_),
                },
            ) => {
                let Link::Up(connection) = link else { return };
                *link = Link::Down(if *initiator {
                    redial(
                        self.identity.clone(),
                        peer.id,
                        vec![connection.address],
                        self.peers.clone(),
                    )
                    .boxed()
                } else {
                    pending().boxed()
                });
                self.unlinked();
            }
            (Step::Lost, _) => self.end(Reason::Unreachable).await,
            _ => {}
        }
    }

    fn known(&self, id: PeerId) -> Option<Peer> {
        self.peers
            .borrow()
            .iter()
            .flatten()
            .find(|peer| peer.id == id)
            .cloned()
    }

    fn connect(&mut self, peer: Peer) {
        let (identity, id, addresses) = (self.identity.clone(), peer.id, peer.addresses.clone());
        let exchange = async move {
            let connection = dial(&identity, id, &addresses).await?;
            initiate(connection, identity.id)
                .await
                .ok_or(Reason::Declined)
        };
        self.pair(peer, true, true, exchange);
    }

    fn answer(&mut self, connection: Connection, commitment: [u8; 32], wanted: bool) {
        // Announcements may not get through a firewall that lets the connection pass.
        let peer = self.known(connection.peer).unwrap_or_else(|| Peer {
            id: connection.peer,
            name: connection.address.ip().to_string(),
            addresses: vec![],
        });
        let me = self.identity.id;
        let exchange = async move {
            respond(connection, me, commitment)
                .await
                .ok_or(Reason::Declined)
        };
        self.pair(peer, false, wanted, exchange);
    }

    fn pair(
        &mut self,
        peer: Peer,
        initiator: bool,
        wanted: bool,
        exchange: impl Future<Output = Result<(Connection, u32), Reason>> + Send + 'static,
    ) {
        // Told late, the end of the last session would end this one.
        if let Some((_, farewell)) = self.farewell.take_if(|(id, _)| *id == peer.id) {
            farewell.abort();
        }
        let exchange = timeout(EXCHANGE, exchange)
            .map(|result| result.unwrap_or(Err(Reason::Unreachable)))
            .boxed();
        self.phase = Phase::Pairing {
            peer,
            initiator,
            wanted,
            exchange,
            spare: None,
        };
    }

    fn confirmed(&mut self) {
        match std::mem::replace(&mut self.phase, Phase::Idle) {
            Phase::Confirming {
                peer,
                initiator,
                connection,
                ours: true,
                theirs: true,
            } => {
                self.phase = Phase::Paired {
                    peer,
                    initiator,
                    link: Link::Down(pending().boxed()),
                };
                self.linked(connection);
            }
            waiting => self.phase = waiting,
        }
    }

    fn unlinked(&mut self) {
        self.queue.unlinked();
        let _ = self.events.send(Event::Reconnecting);
    }

    fn linked(&mut self, connection: Connection) {
        let Phase::Paired { peer, link, .. } = &mut self.phase else {
            return;
        };
        connection.trust();
        let _ = self.events.send(Event::Connected(peer.clone()));
        self.queue.linked(connection.outbox.clone());
        *link = Link::Up(connection);
    }

    /// Files added before pairing stay in the queue; everything else ends with the session.
    async fn end(&mut self, reason: Reason) {
        match std::mem::replace(&mut self.phase, Phase::Idle) {
            Phase::Pairing { wanted: false, .. } => return,
            Phase::Idle | Phase::Pairing { .. } => {}
            Phase::Confirming { connection, .. } => drop(self.closing.spawn(connection.close())),
            Phase::Paired {
                peer,
                initiator,
                link,
            } => {
                match link {
                    Link::Up(connection) => drop(self.closing.spawn(connection.close())),
                    Link::Down(waiting) => {
                        let redial = if initiator {
                            waiting
                        } else {
                            let peers = self.peers.clone();
                            redial(self.identity.clone(), peer.id, peer.addresses, peers).boxed()
                        };
                        let farewell = async move {
                            if let Ok(connection) = timeout(FAREWELL, redial).await {
                                connection.trust();
                                connection.close().await;
                            }
                        };
                        self.farewell = Some((peer.id, self.closing.spawn(farewell)));
                    }
                }
                self.queue.clear().await;
            }
        }
        let _ = self.events.send(Event::Closed(reason));
    }
}

/// Tries the `last` addresses as well as those that are known at the moment.
async fn redial(
    identity: Arc<Identity>,
    peer: PeerId,
    last: Vec<SocketAddr>,
    peers: watch::Receiver<Found>,
) -> Connection {
    loop {
        sleep(RETRY).await;
        let mut addresses: Vec<_> = peers
            .borrow()
            .iter()
            .flatten()
            .filter(|known| known.id == peer)
            .flat_map(|known| known.addresses.clone())
            .chain(last.iter().copied())
            .collect();
        addresses.sort();
        addresses.dedup();
        if let Ok(connection) = dial(&identity, peer, &addresses).await {
            connection.outbox.control(Message::Resume);
            return connection;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::{
        Direction, Reason, State,
        entry::scan,
        protocol::{Message, Piece, Progress, initiate},
        testing::{Pc, Scratch, Wire, listening, paired, paired_by_hand, within},
        transport::dial,
    };

    #[tokio::test]
    async fn nothing_is_accepted_before_both_confirm() {
        let mut receiver = Pc::start().await;
        let source = Pc::start().await;
        fs::write(source.folder.join("a"), "contents").unwrap();
        let attacker = Identity::generate();
        let connection = dial(&attacker, receiver.id, &[receiver.address])
            .await
            .unwrap();
        let (mut connection, _) = initiate(connection, attacker.id).await.unwrap();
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
        let mut connection = dial(&attacker, b.id, &[b.address]).await.unwrap();
        connection.outbox.control(Message::Resume);

        assert!(matches!(
            within(connection.incoming.recv()).await,
            Some(Message::Bye)
        ));
        wire.restore();
        assert!(matches!(b.next().await, Event::Connected(peer) if peer.id == a.id));
    }

    #[tokio::test]
    async fn key_that_does_not_match_the_id_is_refused() {
        let (mut a, b, other) = (Pc::start().await, Pc::start().await, Pc::start().await);
        a.sees(b.id, other.address);

        a.command(Command::Connect(b.id));

        assert_eq!(a.next().await, Event::Closed(Reason::Unreachable));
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
        assert_eq!(b.next().await, Event::Closed(Reason::Incompatible));
    }

    #[tokio::test]
    async fn other_programs_that_connect_are_not_reported() {
        let mut browser = Arc::into_inner(Identity::generate()).unwrap();
        browser.versions = vec![b"h2".into(), b"http/1.1".into()];
        let mut a = Pc::start().await;

        assert!(dial(&browser, a.id, &[a.address]).await.is_err());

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

    #[tokio::test]
    async fn disconnecting_ends_both_sides() {
        let (mut a, mut b) = paired().await;

        a.command(Command::Disconnect);

        assert_eq!(a.next().await, Event::Closed(Reason::Ended));
        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
    }

    /// A PC that has started to pair with `pc` and leaves it at that.
    async fn silent_stranger(pc: &Pc) -> Connection {
        let mut connection = dial(&Identity::generate(), pc.id, &[pc.address])
            .await
            .unwrap();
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
    async fn peer_that_never_answers_is_unreachable() {
        let mut a = Pc::start().await;
        let (them, address, mut arrivals) = listening().await;
        a.sees(them.id, address);

        a.command(Command::Connect(them.id));
        let _silent = within(arrivals.recv()).await.unwrap().unwrap();

        assert_eq!(a.next().await, Event::Closed(Reason::Unreachable));
    }

    #[tokio::test]
    async fn slower_of_two_simultaneous_connections_is_awaited() {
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
        // By then, `a` has decided about the connection from `b`.
        sleep(RETRY).await;
        wire.allow(usize::MAX);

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

        assert!(matches!(b.next().await, Event::Connected(_)));
        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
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
        assert!(within(&mut a.announced).await.is_err());
        wire.restore();

        while b.next().await != Event::Closed(Reason::Ended) {}
    }

    #[tokio::test]
    async fn selected_pc_that_closes_while_the_link_is_down_ends_both_sides() {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        let wire = Wire::to(b.address).await;
        b.sees(a.id, a.address);
        a.pair_with(wire.address, &mut b).await;
        wire.cut();
        assert_eq!(a.next().await, Event::Reconnecting);
        assert_eq!(b.next().await, Event::Reconnecting);
        // Avahi forgets the others when the network of its PC goes down.
        b.sees_nobody();

        b.close();

        assert!(matches!(a.next().await, Event::Connected(_)));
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

        let connection = dial(&identity, b.id, &[b.address]).await.unwrap();
        connection.outbox.control(Message::Resume);

        assert_eq!(b.next().await, Event::Reconnecting);
        assert!(matches!(b.next().await, Event::Connected(_)));
    }

    #[tokio::test]
    async fn peer_that_has_ended_the_lost_session_can_pair_again() {
        let (identity, _lost, mut b) = paired_by_hand().await;

        let connection = dial(&identity, b.id, &[b.address]).await.unwrap();
        let _again = initiate(connection, identity.id).await.unwrap();

        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
        b.code().await;
    }
}

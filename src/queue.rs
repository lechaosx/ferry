use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::{Path, PathBuf},
    sync::Arc,
};

use tokio::{
    sync::{OnceCell, mpsc, oneshot},
    task::JoinSet,
};

use crate::{
    Direction, Event, State, Transfer, TransferId,
    entry::{self, Manifest},
    protocol::{Message, Piece, Progress},
    transfer::{Report, receive, send},
    transport::Outbox,
};

/// How many transfers may be sent before the receiver confirms the first of them. Waiting for each
/// one would cost a round trip per added file.
const AHEAD: usize = 64;

/// The transfers of both directions, which are sent and received one after the other.
pub struct Queue {
    folder: PathBuf,
    events: mpsc::UnboundedSender<Event>,
    /// Nothing while there is no connection.
    outbox: Option<Outbox>,
    next: u64,
    /// By transfer id, which is also the number that the other PC knows them by.
    outgoing: BTreeMap<u64, Outgoing>,
    /// What the other PC already had when it was connected. Nothing until it has told.
    resume: Option<BTreeMap<u64, Progress>>,
    /// The last transfer that was sent over this connection, perhaps not completely yet.
    sent: u64,
    unconfirmed: BTreeSet<u64>,
    sending: JoinSet<()>,
    /// By the numbers of the other PC.
    incoming: BTreeMap<u64, Incoming>,
    waiting: BTreeMap<u64, Offered>,
    receiving: JoinSet<()>,
    /// Waits until the disk has caught up.
    held: Option<(mpsc::Sender<Piece>, Piece)>,
    reporter: mpsc::UnboundedSender<Report>,
    reports: mpsc::UnboundedReceiver<Report>,
}

struct Outgoing {
    transfer: Transfer,
    /// Scanned only once, because the receiver continues with what it was offered first.
    manifest: Arc<OnceCell<Arc<Manifest>>>,
}

struct Incoming {
    transfer: Transfer,
    copy: Option<Copy>,
}

struct Copy {
    pieces: mpsc::Sender<Piece>,
    /// Everything before this has been passed on.
    at: Progress,
    /// Nothing once it has been used.
    stop: Option<oneshot::Sender<State>>,
}

/// Received once everything before it has ended.
struct Offered {
    manifest: Arc<Manifest>,
    pieces: mpsc::Receiver<Piece>,
    stop: oneshot::Receiver<State>,
}

impl Queue {
    pub fn new(folder: PathBuf, events: mpsc::UnboundedSender<Event>) -> Self {
        let (reporter, reports) = mpsc::unbounded_channel();
        Self {
            folder,
            events,
            outbox: None,
            next: 0,
            outgoing: BTreeMap::new(),
            resume: None,
            sent: 0,
            unconfirmed: BTreeSet::new(),
            sending: JoinSet::new(),
            incoming: BTreeMap::new(),
            waiting: BTreeMap::new(),
            receiving: JoinSet::new(),
            held: None,
            reporter,
            reports,
        }
    }

    pub fn add(&mut self, paths: Vec<PathBuf>) {
        for path in paths {
            let transfer = Transfer {
                id: self.id(),
                path,
                direction: Direction::Sending,
                state: State::Queued,
            };
            self.emit(&transfer);
            let manifest = Arc::default();
            self.outgoing
                .insert(transfer.id.0, Outgoing { transfer, manifest });
        }
        self.announce();
        self.send_next();
    }

    pub fn cancel(&mut self, id: TransferId) {
        if self.outgoing.contains_key(&id.0) {
            self.stop_sending(id.0, None);
        } else if let Some((number, _)) = self
            .incoming
            .iter()
            .find(|(_, incoming)| incoming.transfer.id == id)
        {
            self.stop_receiving(*number, State::Cancelled);
        }
    }

    /// Applies to transfers that have not started.
    pub fn receive_into(&mut self, folder: PathBuf) {
        self.folder = folder;
        let mut moved = vec![];
        for (number, Incoming { transfer, copy }) in &mut self.incoming {
            let started = copy.is_some() && !self.waiting.contains_key(number);
            if !started && !transfer.state.ended() {
                transfer.path = self
                    .folder
                    .join(transfer.path.file_name().unwrap_or_default());
                moved.push(transfer.clone());
            }
        }
        for transfer in moved {
            self.emit(&transfer);
        }
    }

    pub fn linked(&mut self, outbox: Outbox) {
        self.unlinked();
        self.outbox = Some(outbox);
        // The sender may have missed these, and even show another end by now.
        for (number, incoming) in &self.incoming {
            if incoming.transfer.state.ended() {
                self.tell(Message::State(*number, incoming.transfer.state.clone()));
            }
        }
        self.announce();
    }

    pub fn unlinked(&mut self) {
        self.outbox = None;
        self.resume = None;
        self.sent = 0;
        self.unconfirmed.clear();
        self.sending = JoinSet::new();
    }

    /// Ends every transfer and returns when no partial file is left.
    pub async fn clear(&mut self) {
        self.unlinked();
        for number in self.outgoing.keys().copied().collect::<Vec<_>>() {
            self.stop_sending(number, None);
        }
        for number in self.incoming.keys().copied().collect::<Vec<_>>() {
            self.stop_receiving(number, State::Cancelled);
        }
        while self.receiving.join_next().await.is_some() {}
        while let Ok(report) = self.reports.try_recv() {
            self.report(report);
        }
        self.outgoing.clear();
        self.incoming.clear();
        self.held = None;
    }

    /// Whether `message` may be called.
    pub fn has_room(&self) -> bool {
        self.held.is_none()
    }

    /// Does the next piece of work, if there is any. Can be dropped at any time.
    pub async fn work(&mut self) {
        let room = async {
            match &self.held {
                Some((pieces, _)) => pieces.clone().reserve_owned().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            Some(report) = self.reports.recv() => self.report(report),
            Some(_) = self.sending.join_next() => self.send_next(),
            Some(_) = self.receiving.join_next() => self.receive_next(),
            room = room => if let (Ok(room), Some((_, piece))) = (room, self.held.take()) {
                room.send(piece);
            },
        }
    }

    pub fn message(&mut self, message: Message) {
        match message {
            Message::Queue(unfinished) => self.announced(unfinished),
            Message::Progress(resume) => {
                // Only the first one describes the time before anything was sent.
                if self.resume.is_none() {
                    self.resume = Some(resume);
                    self.send_next();
                }
            }
            Message::Offer(number, manifest) => self.offered(number, manifest),
            Message::Data(number, piece) => self.pass(number, piece),
            Message::Stop(number, None) => self.stop_receiving(number, State::Cancelled),
            Message::Stop(number, Some(reason)) => {
                self.stop_receiving(number, State::Failed(reason));
            }
            Message::State(number, state) => self.confirmed(number, state),
            _ => {}
        }
    }

    fn report(&mut self, report: Report) {
        match report {
            Report::Unsendable(number, reason) => self.stop_sending(number, Some(reason)),
            Report::Receiving(number, path, state) => {
                if let Some(incoming) = self.incoming.get_mut(&number) {
                    if let Some(path) = path {
                        incoming.transfer.path = path;
                    }
                    if state.ended() {
                        incoming.copy = None;
                    }
                    self.received(number, state);
                }
            }
        }
    }

    fn announce(&self) {
        let unfinished = self
            .outgoing
            .values()
            .map(|outgoing| &outgoing.transfer)
            .filter(|transfer| !transfer.state.ended());
        let name = |path: &Path| path.file_name().unwrap_or(path.as_os_str()).to_owned();
        self.tell(Message::Queue(
            unfinished
                .map(|transfer| (transfer.id.0, name(&transfer.path)))
                .collect(),
        ));
    }

    fn send_next(&mut self) {
        let (Some(outbox), Some(resume)) = (&self.outbox, &self.resume) else {
            return;
        };
        if !self.sending.is_empty() || self.unconfirmed.len() >= AHEAD {
            return;
        }
        let mut later = self.outgoing.range(self.sent + 1..);
        let Some((number, Outgoing { transfer, manifest })) =
            later.find(|(_, outgoing)| !outgoing.transfer.state.ended())
        else {
            return;
        };
        self.sent = *number;
        self.unconfirmed.insert(*number);
        self.sending.spawn(send(
            *number,
            transfer.path.clone(),
            manifest.clone(),
            resume.get(number).copied(),
            outbox.data.clone(),
            self.reporter.clone(),
        ));
    }

    /// Takes over what the receiver knows about a transfer.
    fn confirmed(&mut self, number: u64, state: State) {
        let Some(Outgoing { transfer, manifest }) = self.outgoing.get_mut(&number) else {
            return;
        };
        // The receiver may have finished just before it heard of a cancellation.
        if transfer.state == state || transfer.state.ended() && !state.ended() {
            return;
        }
        transfer.state = state;
        let transfer = transfer.clone();
        if transfer.state.ended() {
            *manifest = Arc::default();
            self.unconfirmed.remove(&number);
            if self.sent == number {
                self.sending = JoinSet::new();
            }
            self.send_next();
        }
        self.emit(&transfer);
    }

    /// Without a reason, the user has cancelled it.
    fn stop_sending(&mut self, number: u64, reason: Option<String>) {
        if self
            .outgoing
            .get(&number)
            .is_some_and(|outgoing| !outgoing.transfer.state.ended())
        {
            self.tell(Message::Stop(number, reason.clone()));
            self.confirmed(number, reason.map_or(State::Cancelled, State::Failed));
        }
    }

    fn announced(&mut self, unfinished: BTreeMap<u64, OsString>) {
        let stopped = self
            .incoming
            .keys()
            .filter(|number| !unfinished.contains_key(number));
        for number in stopped.copied().collect::<Vec<_>>() {
            self.stop_receiving(number, State::Cancelled);
        }
        for (number, name) in unfinished {
            if !self.incoming.contains_key(&number) && entry::is_name(&name) {
                let transfer = Transfer {
                    id: self.id(),
                    path: self.folder.join(name),
                    direction: Direction::Receiving,
                    state: State::Queued,
                };
                self.emit(&transfer);
                let copy = None;
                self.incoming.insert(number, Incoming { transfer, copy });
            }
        }
        let started = self.incoming.iter();
        let started = started
            .filter_map(|(number, incoming)| incoming.copy.as_ref().map(|copy| (*number, copy.at)));
        self.tell(Message::Progress(started.collect()));
    }

    fn offered(&mut self, number: u64, manifest: Arc<Manifest>) {
        let Some(incoming) = self.incoming.get_mut(&number) else {
            return;
        };
        if incoming.copy.is_some() || incoming.transfer.state.ended() {
            return;
        }
        let (sender, pieces) = mpsc::channel(1);
        let (stopper, stop) = oneshot::channel();
        incoming.copy = Some(Copy {
            pieces: sender,
            at: Progress::default(),
            stop: Some(stopper),
        });
        let offered = Offered {
            manifest,
            pieces,
            stop,
        };
        self.waiting.insert(number, offered);
        self.receive_next();
    }

    fn receive_next(&mut self) {
        if !self.receiving.is_empty() {
            return;
        }
        let Some((number, offered)) = self.waiting.pop_first() else {
            return;
        };
        self.receiving.spawn(receive(
            number,
            offered.manifest,
            self.folder.clone(),
            offered.pieces,
            offered.stop,
            self.reporter.clone(),
        ));
    }

    fn pass(&mut self, number: u64, piece: Piece) {
        let Some(copy) = self
            .incoming
            .get_mut(&number)
            .and_then(|incoming| incoming.copy.as_mut())
        else {
            return;
        };
        copy.at = piece.to;
        if let Err(mpsc::error::TrySendError::Full(piece)) = copy.pieces.try_send(piece) {
            self.held = Some((copy.pieces.clone(), piece));
        }
    }

    fn stop_receiving(&mut self, number: u64, state: State) {
        let Some(incoming) = self.incoming.get_mut(&number) else {
            return;
        };
        if self.waiting.remove(&number).is_some() {
            incoming.copy = None;
        }
        match &mut incoming.copy {
            // The copy reports how it ended, because it may have finished already.
            Some(copy) => drop(copy.stop.take().map(|stop| stop.send(state))),
            None if !incoming.transfer.state.ended() => self.received(number, state),
            None => {}
        }
    }

    fn received(&mut self, number: u64, state: State) {
        let Some(incoming) = self.incoming.get_mut(&number) else {
            return;
        };
        incoming.transfer.state = state.clone();
        let transfer = incoming.transfer.clone();
        self.emit(&transfer);
        self.tell(Message::State(number, state));
    }

    fn id(&mut self) -> TransferId {
        self.next += 1;
        TransferId(self.next)
    }

    fn tell(&self, message: Message) {
        if let Some(outbox) = &self.outbox {
            outbox.control(message);
        }
    }

    fn emit(&self, transfer: &Transfer) {
        let _ = self.events.send(Event::Transfer(transfer.clone()));
    }
}

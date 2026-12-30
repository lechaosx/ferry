use std::{
    collections::BTreeSet,
    ffi::{OsStr, OsString},
    fs::{self, File},
    io, iter,
    os::{
        fd::{AsFd, OwnedFd},
        unix::{
            ffi::OsStrExt,
            fs::{FileExt, OpenOptionsExt},
        },
    },
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

use futures_util::{StreamExt, stream};
use rustix::{
    fs::{
        AtFlags, Mode, OFlags, RenameFlags, ResolveFlags, Timespec, Timestamps, UTIME_OMIT,
        fstatvfs, futimens, mkdirat, openat2, renameat, renameat_with, statat, unlinkat,
    },
    io::Errno,
};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{OnceCell, mpsc, oneshot},
    task::{JoinSet, spawn_blocking},
    time::interval,
};

use crate::{
    entry::{self, Kind, Manifest, Node},
    protocol::{Message, Piece, Progress},
};

/// At most this much is read, sent and written together: a piece of a large file or many small files.
const PIECE: u64 = 256 << 10;
const FILES: usize = 64;
/// How many of these are read or written at the same time.
const AT_ONCE: usize = 16;
const REPORT_EVERY: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TransferId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Direction {
    Sending,
    Receiving,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum State {
    Queued,
    /// Bytes the receiver has written.
    Running {
        done: u64,
        total: u64,
    },
    /// The receiver could not start it.
    Refused(String),
    Failed(String),
    Cancelled,
    /// `total` is the size of everything offered in bytes. `missing` changed, could not be read or was
    /// refused by the file system of the receiver; `skipped` counts symlinks and special files.
    Done {
        total: u64,
        missing: Vec<OsString>,
        skipped: u64,
    },
}

impl State {
    pub fn ended(&self) -> bool {
        !matches!(self, Self::Queued | Self::Running { .. })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Transfer {
    pub id: TransferId,
    /// On this PC: the original or the received copy.
    pub path: PathBuf,
    pub direction: Direction,
    pub state: State,
}

/// What the work on a transfer tells the queue.
pub enum Report {
    /// Nothing of it can be sent, for this reason.
    Unsendable(u64, String),
    Receiving(u64, Option<PathBuf>, State),
}

/// Offers a transfer, unless the receiver has some of it, and sends the rest in the order of the
/// manifest.
pub async fn send(
    number: u64,
    path: PathBuf,
    manifest: Arc<OnceCell<Arc<Manifest>>>,
    resume: Option<Progress>,
    data: mpsc::Sender<Message>,
    reports: mpsc::UnboundedSender<Report>,
) {
    let unsendable = |reason| drop(reports.send(Report::Unsendable(number, reason)));
    let scanned = manifest.get_or_try_init(async || {
        let path = path.clone();
        let scan = spawn_blocking(move || entry::scan(&path)).await;
        scan.expect("scanning does not panic").map(Arc::new)
    });
    let manifest = match scanned.await {
        Ok(manifest) => manifest,
        Err(error) => return unsendable(error.to_string()),
    };
    if resume.is_none() {
        let offer = Message::Offer(number, manifest.clone());
        if data.send(offer).await.is_err() {
            return;
        }
    }
    // A large file that could not be read, so that the rest of it is not even tried.
    let unread = AtomicUsize::new(usize::MAX);
    let nodes = &manifest.nodes;
    let steps = iter::successors(resume.or_else(|| Some(Progress::default())), |from| {
        Some(step(nodes, *from))
    });
    let pieces = steps
        .take_while(|from| from.node < nodes.len())
        .filter(|from| from.node != unread.load(Relaxed));
    let reads = pieces.map(|from| {
        let (manifest, path) = (manifest.clone(), path.clone());
        async move {
            let read = spawn_blocking(move || read(&path, &manifest.nodes, from));
            (from, read.await.expect("reading does not panic"))
        }
    });
    let mut reads = stream::iter(reads).buffered(AT_ONCE);
    while let Some((from, mut piece)) = reads.next().await {
        if from.node == unread.load(Relaxed) {
            continue;
        }
        if !piece.missing.is_empty() && nodes[0].kind != Kind::Folder {
            return unsendable("it changed or could not be read".into());
        }
        if !piece.missing.is_empty() && in_pieces(&nodes[from.node]) {
            unread.store(from.node, Relaxed);
            piece.to = start_of(from.node + 1);
        }
        if data.send(Message::Data(number, piece)).await.is_err() {
            return;
        }
    }
}

fn start_of(node: usize) -> Progress {
    Progress { node, offset: 0 }
}

/// Large files are sent in several pieces, which are written in any order.
fn in_pieces(node: &Node) -> bool {
    node.size() > PIECE
}

/// Where the piece that starts at a point ends.
fn step(nodes: &[Node], from: Progress) -> Progress {
    let next = from.offset.saturating_add(PIECE);
    let mut bytes = 0;
    let small = nodes.iter().skip(from.node).take(FILES).take_while(|node| {
        bytes += node.size();
        !in_pieces(node) && bytes <= PIECE
    });
    match nodes.get(from.node) {
        Some(large) if in_pieces(large) && next < large.size() => Progress {
            offset: next,
            ..from
        },
        Some(large) if in_pieces(large) => start_of(from.node + 1),
        _ => start_of(from.node + small.count()),
    }
}

/// Node, offset and length of every part of a file between two points.
fn parts(nodes: &[Node], from: Progress, to: Progress) -> impl Iterator<Item = (usize, u64, u64)> {
    let reached = move |index| index < to.node || index == to.node && to.offset > 0;
    let nodes = nodes.iter().enumerate().skip(from.node);
    let files = nodes
        .take_while(move |(index, _)| reached(*index))
        .filter(|(_, node)| node.kind != Kind::Folder);
    files.map(move |(index, node)| {
        let start = if index == from.node { from.offset } else { 0 };
        let end = if index == to.node {
            to.offset
        } else {
            node.size()
        };
        (index, start, end.saturating_sub(start))
    })
}

fn read(entry: &Path, nodes: &[Node], from: Progress) -> Piece {
    let folder = entry.parent().unwrap_or(entry);
    let to = step(nodes, from);
    let (mut bytes, mut missing) = (vec![], BTreeSet::new());
    for (index, offset, length) in parts(nodes, from, to) {
        let start = bytes.len();
        bytes.resize(start + length as usize, 0);
        if read_part(folder, &nodes[index], offset, &mut bytes[start..]).is_err() {
            bytes.truncate(start);
            missing.insert(index);
        }
    }
    Piece { to, missing, bytes }
}

/// Fails if the file is not the one that was scanned any more.
fn read_part(folder: &Path, node: &Node, offset: u64, bytes: &mut [u8]) -> io::Result<()> {
    // Without `NONBLOCK`, opening a named pipe that took the file's place would never return.
    let flags = (OFlags::NONBLOCK | OFlags::NOCTTY).bits() as i32;
    let file = File::options()
        .read(true)
        .custom_flags(flags)
        .open(folder.join(&node.path))?;
    let check = || match entry::node(node.path.clone(), &file.metadata()?) {
        Some(now) if now == *node => Ok(()),
        _ => Err(io::Error::other("it changed")),
    };
    check()?;
    file.read_exact_at(bytes, offset)?;
    check()
}

/// Writes one transfer. Once `stop` is used, nothing is left of it, unless it was already complete.
pub async fn receive(
    number: u64,
    manifest: Arc<Manifest>,
    folder: PathBuf,
    mut pieces: mpsc::Receiver<Piece>,
    stop: oneshot::Receiver<State>,
    reports: mpsc::UnboundedSender<Report>,
) {
    let report = |path, state| drop(reports.send(Report::Receiving(number, path, state)));
    let created = spawn_blocking(move || Target::create(manifest, folder))
        .await
        .expect("creating does not panic");
    let target = match created {
        Ok(target) => Arc::new(target),
        Err(error) => return report(None, State::Refused(error.to_string())),
    };
    let mut writes = JoinSet::new();
    let running = |done, total| {
        report(
            Some(target.folder_path.join(target.name(target.attempt))),
            State::Running { done, total },
        )
    };
    let copied = tokio::select! {
        biased;
        state = stop => Err(state.unwrap_or(State::Cancelled)),
        copied = copy(&target, &mut writes, &mut pieces, running) => {
            copied.map_err(|error| State::Failed(error.to_string()))
        }
    };
    let finishing = target.clone();
    let finished = match copied {
        Ok(missing) => spawn_blocking(move || {
            let path = finishing.finish(&missing)?;
            Ok((path, missing))
        })
        .await
        .expect("finishing does not panic")
        .map_err(|error: io::Error| State::Failed(error.to_string())),
        Err(state) => Err(state),
    };
    match finished {
        Ok((path, missing)) => {
            let manifest = &target.manifest;
            let missing = &missing | &target.refused;
            let missing = missing.iter().map(|index| &manifest.nodes[*index].path);
            report(
                Some(path),
                State::Done {
                    total: manifest.total(),
                    missing: manifest.missing.iter().chain(missing).cloned().collect(),
                    skipped: manifest.skipped,
                },
            );
        }
        Err(state) => {
            report(None, state);
            while writes.join_next().await.is_some() {}
            // Nobody can be told any more if this fails.
            let _ = spawn_blocking(move || target.discard()).await;
        }
    }
}

/// Returns the files that the sender could not read and those that the file system refused, once
/// everything else has been written.
async fn copy(
    target: &Arc<Target>,
    writes: &mut JoinSet<io::Result<Written>>,
    pieces: &mut mpsc::Receiver<Piece>,
    running: impl Fn(u64, u64),
) -> io::Result<BTreeSet<usize>> {
    let nodes = &target.manifest.nodes;
    let total = target.manifest.total();
    let mut at = Progress::default();
    let mut missing = BTreeSet::new();
    let (mut done, mut reported) = (0, None);
    let mut tick = interval(REPORT_EVERY);
    while at.node < nodes.len() || !writes.is_empty() {
        tokio::select! {
            Some(written) = writes.join_next() => {
                let written = written.expect("writing does not panic")?;
                done += written.bytes;
                missing.extend(written.refused);
            }
            Some(piece) = pieces.recv(), if at.node < nodes.len() && writes.len() < AT_ONCE => {
                let Some(parts) = expected(nodes, at, &piece) else {
                    return Err(io::Error::other("the other PC sent something unexpected"));
                };
                at = piece.to;
                missing.extend(piece.missing);
                let target = target.clone();
                writes.spawn_blocking(move || target.write(&parts, &piece.bytes));
            }
            _ = tick.tick(), if reported != Some(done) => {
                running(done, total);
                reported = Some(done);
            }
        }
    }
    Ok(missing)
}

/// The parts of files in a piece. Nothing if the piece cannot follow what has arrived.
fn expected(nodes: &[Node], at: Progress, piece: &Piece) -> Option<Vec<(usize, u64, u64)>> {
    let Piece { to, missing, bytes } = piece;
    let size = nodes.get(to.node).map_or(0, Node::size);
    if *to < at || to.node > nodes.len() || to.offset > size {
        return None;
    }
    let parts = parts(nodes, at, *to).filter(|(index, ..)| !missing.contains(index));
    let parts: Vec<_> = parts.collect();
    let length: u64 = parts.iter().map(|(.., length)| length).sum();
    let known = missing.iter().all(|node| (at.node..to.node).contains(node));
    (known && length == bytes.len() as u64).then_some(parts)
}

struct Written {
    bytes: u64,
    refused: Vec<usize>,
}

/// The place where a transfer is written.
struct Target {
    manifest: Arc<Manifest>,
    folder: OwnedFd,
    folder_path: PathBuf,
    /// Which of the possible names was free at the start.
    attempt: u32,
    /// The name until the transfer is complete.
    partial: OsString,
    /// Folders and large files that could not be created. Everything else goes on without them.
    refused: BTreeSet<usize>,
}

impl Target {
    /// Reserves a free name and creates all folders and large files.
    fn create(manifest: Arc<Manifest>, folder_path: PathBuf) -> io::Result<Self> {
        entry::validate(&manifest)
            .map_err(|_| io::Error::other("the other PC sent an invalid list of files"))?;
        fs::create_dir_all(&folder_path)?;
        let folder = OwnedFd::from(File::open(&folder_path)?);
        let disk = fstatvfs(&folder)?;
        let blocks = |node: &Node| match node.kind {
            Kind::File { size, .. } => size.div_ceil(disk.f_frsize),
            Kind::Folder => 1,
        };
        if manifest
            .nodes
            .iter()
            .map(blocks)
            .fold(0, u64::saturating_add)
            > disk.f_bavail
        {
            return Err(io::Error::other("there is not enough free space"));
        }
        let mut target = Self {
            manifest,
            folder,
            folder_path,
            attempt: 0,
            partial: OsString::new(),
            refused: BTreeSet::new(),
        };
        loop {
            target.attempt += 1;
            let name = target.name(target.attempt);
            if statat(&target.folder, &name, AtFlags::SYMLINK_NOFOLLOW).is_ok() {
                continue;
            }
            target.partial = shortened(&name, LONGEST_NAME - PARTIAL.len());
            target.partial.push(PARTIAL);
            match target.add(0) {
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
                Ok(_) => break,
            }
        }
        for index in 1..target.manifest.nodes.len() {
            if target.is_added_first(index)
                && let Err(error) = target.add(index)
            {
                if !is_refused_name(&error) {
                    target.discard()?;
                    return Err(error);
                }
                target.refused.insert(index);
            }
        }
        Ok(target)
    }

    /// The name to try after `attempt - 1` names were taken.
    fn name(&self, attempt: u32) -> OsString {
        let root = &self.manifest.nodes[0];
        if attempt == 1 {
            return root.path.clone();
        }
        let (stem, extension) = match (
            Path::new(&root.path).file_stem(),
            Path::new(&root.path).extension(),
        ) {
            (Some(stem), Some(extension)) if root.kind != Kind::Folder => (stem, Some(extension)),
            _ => (&*root.path, None),
        };
        let mut suffix = OsString::from(format!(" ({attempt})"));
        if let Some(extension) = extension {
            suffix.push(".");
            suffix.push(extension);
        }
        // Leaves room for the suffix of the partial name, which would otherwise be the same for every attempt.
        let mut name = shortened(
            stem,
            (LONGEST_NAME - PARTIAL.len()).saturating_sub(suffix.len()),
        );
        name.push(suffix);
        name
    }

    /// Where a node is until the transfer is complete, relative to the receiving folder.
    fn place(&self, node: &Node) -> PathBuf {
        let root = self.manifest.nodes[0].path.len();
        let mut place = self.partial.clone();
        place.push(OsStr::from_bytes(&node.path.as_bytes()[root..]));
        place.into()
    }

    fn open(&self, path: &Path, flags: OFlags, mode: Mode) -> io::Result<OwnedFd> {
        let resolve = ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS;
        Ok(openat2(
            &self.folder,
            path,
            flags | OFlags::CLOEXEC,
            mode,
            resolve,
        )?)
    }

    /// Small files are created when they are written.
    fn is_added_first(&self, index: usize) -> bool {
        let node = &self.manifest.nodes[index];
        index == 0 || node.kind == Kind::Folder || in_pieces(node)
    }

    /// Creates a file or folder, which must not exist, and opens it.
    fn add(&self, index: usize) -> io::Result<OwnedFd> {
        let node = &self.manifest.nodes[index];
        let place = self.place(node);
        if node.kind == Kind::Folder {
            let (parent, name) = self.parent(&place)?;
            mkdirat(parent, name, Mode::from_raw_mode(0o777))?;
            return self.open(&place, OFlags::RDONLY, Mode::empty());
        }
        let executable = matches!(
            node.kind,
            Kind::File {
                executable: true,
                ..
            }
        );
        let mode = Mode::from_raw_mode(if executable { 0o777 } else { 0o666 });
        self.open(&place, OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL, mode)
    }

    fn parent<'a>(&self, place: &'a Path) -> io::Result<(OwnedFd, &'a OsStr)> {
        let parent = Path::new(".").join(place.parent().unwrap_or(Path::new("")));
        let name = place.file_name().unwrap_or_default();
        Ok((
            self.open(&parent, OFlags::PATH | OFlags::DIRECTORY, Mode::empty())?,
            name,
        ))
    }

    fn write(&self, parts: &[(usize, u64, u64)], mut bytes: &[u8]) -> io::Result<Written> {
        let mut written = Written {
            bytes: 0,
            refused: vec![],
        };
        for (index, offset, length) in parts {
            let node = &self.manifest.nodes[*index];
            let (part, rest) = bytes.split_at(*length as usize);
            bytes = rest;
            if self.refused.contains(index) {
                continue;
            }
            let file = if self.is_added_first(*index) {
                self.open(&self.place(node), OFlags::WRONLY, Mode::empty())?
            } else {
                match self.add(*index) {
                    Err(error) if is_refused_name(&error) => {
                        written.refused.push(*index);
                        continue;
                    }
                    file => file?,
                }
            };
            let file = File::from(file);
            match file.write_all_at(part, *offset) {
                Err(error) if error.kind() == io::ErrorKind::FileTooLarge && *index > 0 => {
                    written.refused.push(*index);
                    continue;
                }
                result => result?,
            }
            written.bytes += length;
            if !in_pieces(node) {
                set_modified(&file, node);
            }
        }
        Ok(written)
    }

    /// Returns the path of the complete file or folder.
    fn finish(&self, missing: &BTreeSet<usize>) -> io::Result<PathBuf> {
        let nodes = &self.manifest.nodes;
        // Every write changes the time, so times are set last.
        for (index, node) in nodes.iter().enumerate() {
            if self.refused.contains(&index) || !(node.kind == Kind::Folder || in_pieces(node)) {
                continue;
            }
            let place = self.place(node);
            if missing.contains(&index) {
                let (parent, name) = self.parent(&place)?;
                unlinkat(parent, name, AtFlags::empty())?;
            } else {
                set_modified(self.open(&place, OFlags::RDONLY, Mode::empty())?, node);
            }
        }
        let mut attempt = self.attempt;
        loop {
            let name = self.name(attempt);
            match rename_to_free(&self.folder, &self.partial, &name) {
                Ok(()) => return Ok(self.folder_path.join(name)),
                Err(Errno::EXIST) => attempt += 1,
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn discard(&self) -> io::Result<()> {
        let partial = self.folder_path.join(&self.partial);
        match self.manifest.nodes[0].kind {
            Kind::Folder => fs::remove_dir_all(partial),
            Kind::File { .. } => fs::remove_file(partial),
        }
    }
}

/// Whether only this file or folder cannot be created: its name is not possible in this file system,
/// is taken because upper and lower case are the same, or is in a folder that was refused.
fn is_refused_name(error: &io::Error) -> bool {
    matches!(
        Errno::from_io_error(error),
        Some(Errno::INVAL | Errno::ILSEQ | Errno::NAMETOOLONG | Errno::EXIST | Errno::NOENT)
    )
}

const PARTIAL: &str = ".ferry-part";
const LONGEST_NAME: usize = 255;

fn shortened(name: &OsStr, length: usize) -> OsString {
    OsStr::from_bytes(&name.as_bytes()[..name.len().min(length)]).into()
}

fn rename_to_free(folder: &OwnedFd, from: &OsStr, to: &OsStr) -> Result<(), Errno> {
    match renameat_with(folder, from, folder, to, RenameFlags::NOREPLACE) {
        // NFS and some FUSE filesystems cannot refuse to replace.
        Err(Errno::INVAL) => match statat(folder, to, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => Err(Errno::EXIST),
            Err(_) => renameat(folder, from, folder, to),
        },
        result => result,
    }
}

/// Some file systems refuse this, which is no reason to lose the contents.
fn set_modified(file: impl AsFd, node: &Node) {
    let (tv_sec, tv_nsec) = node.modified;
    let last_access = Timespec {
        tv_sec: 0,
        tv_nsec: UTIME_OMIT,
    };
    let last_modification = Timespec { tv_sec, tv_nsec };
    let _ = futimens(
        file,
        &Timestamps {
            last_access,
            last_modification,
        },
    );
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        os::unix::fs::{PermissionsExt, symlink},
        time::UNIX_EPOCH,
    };

    use super::*;
    use crate::{
        Command, Event, Reason,
        testing::{Pc, Scratch, Wire, paired, paired_by_hand, within},
        transport::{Connection, SILENCE, dial},
    };

    const BIG: usize = 20_000_000;

    /// Two paired PCs; `a` dialled through the wire.
    async fn wired() -> (Pc, Pc, Wire) {
        let (mut a, mut b) = (Pc::start().await, Pc::start().await);
        let wire = Wire::to(b.address).await;
        a.pair_with(wire.address, &mut b).await;
        (a, b, wire)
    }

    /// Every part of it is different, so that a misplaced part shows.
    fn contents(seed: u64) -> Vec<u8> {
        (0..BIG as u64 / 8)
            .flat_map(|number| (number ^ seed << 32).to_le_bytes())
            .collect()
    }

    /// Metadata and contents by path.
    fn tree(path: &Path) -> BTreeMap<OsString, (Node, Option<Vec<u8>>)> {
        let nodes = entry::scan(path).unwrap().nodes.into_iter();
        let contents = |node: &Node| fs::read(path.parent().unwrap().join(&node.path)).ok();
        nodes
            .map(|node| (node.path.clone(), (node.clone(), contents(&node))))
            .collect()
    }

    async fn appears(path: &Path) {
        within(async {
            while !path.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    async fn becomes_empty(pc: &Pc) {
        within(async {
            while !pc.received().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }

    #[tokio::test]
    async fn a_folder_arrives_unchanged() {
        let (mut a, mut b) = paired().await;
        let folder = a.folder.join("photos");
        fs::create_dir_all(folder.join("empty")).unwrap();
        fs::create_dir_all(folder.join("2026/12")).unwrap();
        fs::write(folder.join("nothing"), "").unwrap();
        fs::write(folder.join("2026/big"), contents(1)).unwrap();
        fs::write(
            folder.join("2026/12").join(OsStr::from_bytes(b"\xff.jpg")),
            "x",
        )
        .unwrap();
        fs::write(folder.join("run"), "#!/bin/sh").unwrap();
        fs::set_permissions(folder.join("run"), PermissionsExt::from_mode(0o755)).unwrap();
        for node in entry::scan(&folder).unwrap().nodes {
            let old = Duration::new(1_000_000_000 - node.path.len() as u64, 123_456_789);
            let file = File::open(a.folder.join(&node.path)).unwrap();
            file.set_modified(UNIX_EPOCH + old).unwrap();
        }

        a.add("photos");

        let sent = a.done(Direction::Sending).await;
        assert_eq!(sent.path, folder);
        let received = b.done(Direction::Receiving).await;
        assert_eq!(received.path, b.received.join("photos"));
        assert!(tree(&folder) == tree(&received.path));
        assert_eq!(b.received(), ["photos"]);
    }

    #[tokio::test]
    async fn many_large_files_arrive() {
        let (mut a, mut b) = paired().await;
        let folder = a.folder.join("photos");
        fs::create_dir(&folder).unwrap();
        for number in 0..40u8 {
            fs::write(folder.join(number.to_string()), vec![number; 1_000_000]).unwrap();
        }

        a.add("photos");

        a.done(Direction::Sending).await;
        let received = b.done(Direction::Receiving).await;
        assert!(tree(&folder) == tree(&received.path));
    }

    fn small(path: &str) -> Node {
        Node {
            path: path.into(),
            kind: Kind::File {
                size: 1,
                executable: false,
            },
            modified: (0, 0),
        }
    }

    fn folder(path: &str) -> Node {
        Node {
            kind: Kind::Folder,
            ..small(path)
        }
    }

    fn offer(connection: &Connection, nodes: Vec<Node>) {
        let name = nodes[0].path.clone();
        let manifest = Manifest {
            nodes,
            ..Manifest::default()
        };
        let outbox = &connection.outbox;
        outbox.control(Message::Queue([(1, name)].into()));
        outbox.control(Message::Offer(1, manifest.into()));
    }

    fn data(connection: &Connection, to: Progress, bytes: &[u8]) {
        let piece = Piece {
            to,
            missing: [].into(),
            bytes: bytes.into(),
        };
        connection.outbox.control(Message::Data(1, piece));
    }

    #[tokio::test]
    async fn impossible_data_ends_the_transfer() {
        let (_, connection, mut b) = paired_by_hand().await;
        offer(
            &connection,
            vec![folder("folder"), small("folder/a"), small("folder/b")],
        );

        let to = Progress {
            node: 2,
            offset: u64::MAX,
        };
        data(&connection, to, &[]);

        assert!(matches!(
            b.ended(Direction::Receiving).await.state,
            State::Failed(_)
        ));
    }

    #[tokio::test]
    async fn transfer_that_waits_for_another_can_be_cancelled() {
        let (_, mut connection, mut b) = paired_by_hand().await;
        let queue = || Message::Queue([(1, "first".into()), (2, "next".into())].into());
        connection.outbox.control(queue());
        for (number, name) in [(1, "first"), (2, "next")] {
            let manifest = Manifest {
                nodes: vec![small(name)],
                ..Manifest::default()
            };
            let offer = Message::Offer(number, manifest.into());
            connection.outbox.control(offer);
        }
        connection.outbox.control(queue());
        while !matches!(
            within(connection.incoming.recv()).await,
            Some(Message::Progress(offered)) if offered.contains_key(&2)
        ) {}
        // Created any later, it could outlive the test's folder.
        appears(&b.received.join("first.ferry-part")).await;
        let next = |transfer: &Transfer| transfer.path.ends_with("next");
        let id = b.transfer(next).await.id;

        b.command(Command::Cancel(id));

        assert_eq!(b.transfer(next).await.state, State::Cancelled);
    }

    #[tokio::test]
    async fn names_that_the_file_system_refuses_are_missing_and_the_rest_arrives() {
        let (_, connection, mut b) = paired_by_hand().await;
        let long = |letter: &str| format!("folder/{}", letter.repeat(LONGEST_NAME + 1));
        let large = Node {
            kind: Kind::File {
                size: PIECE + 1,
                executable: false,
            },
            ..small(&long("y"))
        };
        let refused = [
            small(&long("x")),
            large,
            folder(&long("z")),
            small(&format!("{}/a", long("z"))),
        ];
        let names = refused.each_ref().map(|node| node.path.clone());
        let mut nodes = vec![folder("folder")];
        nodes.extend(refused);
        nodes.push(small("folder/a"));
        let end = start_of(nodes.len());
        offer(&connection, nodes);

        data(&connection, end, &[b'a'; PIECE as usize + 4]);

        let State::Done { missing, .. } = b.ended(Direction::Receiving).await.state else {
            panic!()
        };
        assert_eq!(missing, names);
        let arrived: Vec<_> = tree(&b.received.join("folder")).into_keys().collect();
        assert_eq!(arrived, ["folder", "folder/a"]);
    }

    #[tokio::test]
    async fn end_that_was_lost_with_the_connection_is_told_again() {
        let (identity, connection, mut b) = paired_by_hand().await;
        offer(&connection, vec![small("a")]);
        data(&connection, start_of(1), b"a");
        let done = b.done(Direction::Receiving).await.state;

        let mut connection = dial(&identity, b.id, &[b.address]).await.unwrap();
        connection.outbox.control(Message::Resume);
        // The user has cancelled it in the meantime.
        connection.outbox.control(Message::Queue([].into()));

        let told = within(async {
            loop {
                if let Message::State(1, state) = connection.incoming.recv().await.unwrap() {
                    break state;
                }
            }
        });
        assert_eq!(told.await, done);
    }

    #[tokio::test]
    async fn repeated_progress_repeats_nothing() {
        let (_, mut connection, b) = paired_by_hand().await;
        fs::write(b.folder.join("big"), contents(1)).unwrap();
        fs::write(b.folder.join("next"), "").unwrap();
        b.add("big");
        b.add("next");

        let mut offers = 0;
        let mut length = 0;
        connection.outbox.control(Message::Progress([].into()));
        while offers < 2 {
            match within(connection.incoming.recv()).await.unwrap() {
                Message::Offer(..) => offers += 1,
                Message::Data(_, piece) => {
                    length += piece.bytes.len();
                    connection.outbox.control(Message::Progress([].into()));
                }
                _ => {}
            }
        }

        assert_eq!(length, BIG);
    }

    #[tokio::test]
    async fn separate_files_arrive_in_order_despite_a_lost_connection() {
        let (a, mut b, wire) = wired().await;
        let names: Vec<_> = (0..200).map(|number| format!("{number:03}")).collect();
        for name in &names {
            fs::write(a.folder.join(name), name.repeat(20_000)).unwrap();
        }
        wire.allow(5_000_000);
        a.command(Command::Add(
            names.iter().map(|name| a.folder.join(name)).collect(),
        ));
        wire.used_up().await;

        wire.cut();
        // Not enough to send it all again.
        wire.allow(200 * 60_000 - 5_000_000 + 2_000_000);
        wire.restore();

        let mut arrived = vec![];
        while arrived.len() < names.len() {
            let path = b.done(Direction::Receiving).await.path;
            arrived.push(path.file_name().unwrap().to_str().unwrap().to_owned());
        }
        assert_eq!(arrived, names);
        for name in &names {
            let contents = fs::read_to_string(b.received.join(name)).unwrap();
            assert!(contents == name.repeat(20_000));
        }
    }

    #[tokio::test]
    async fn queued_transfer_is_listed_where_it_will_arrive() {
        let (a, mut b, wire) = wired().await;
        fs::write(a.folder.join("big"), contents(1)).unwrap();
        fs::write(a.folder.join("next"), "x").unwrap();
        wire.allow(BIG / 2);
        a.add("big");
        a.add("next");
        wire.used_up().await;
        let other = Scratch::new();
        let next = |transfer: &Transfer| transfer.path.ends_with("next");
        b.transfer(next).await;
        b.transfer(|transfer| matches!(transfer.state, State::Running { .. }))
            .await;

        b.command(Command::ReceiveInto(other.to_path_buf()));

        assert_eq!(b.transfer(next).await.path, other.join("next"));
        wire.allow(usize::MAX);
        let paths = [
            b.done(Direction::Receiving).await.path,
            b.done(Direction::Receiving).await.path,
        ];
        assert_eq!(paths, [b.received.join("big"), other.join("next")]);
        assert_eq!(fs::read(other.join("next")).unwrap(), b"x");
    }

    #[tokio::test]
    async fn continues_from_the_last_byte_after_reconnect() {
        let (mut a, mut b, wire) = wired().await;
        fs::write(a.folder.join("big"), contents(1)).unwrap();
        wire.allow(BIG / 2);
        a.add("big");
        wire.used_up().await;

        wire.cut();
        for pc in [&mut a, &mut b] {
            while pc.next().await != Event::Reconnecting {}
        }
        // Not enough to send it all again.
        wire.allow(BIG / 2 + 2_000_000);
        wire.restore();

        a.done(Direction::Sending).await;
        b.done(Direction::Receiving).await;
        assert!(fs::read(b.received.join("big")).unwrap() == contents(1));
    }

    #[tokio::test]
    async fn existing_file_is_kept() {
        let (a, mut b) = paired().await;
        fs::write(b.received.join("report.pdf"), "old").unwrap();
        fs::write(
            b.received.join("report (2).pdf.ferry-part"),
            "left by a crash",
        )
        .unwrap();
        fs::write(a.folder.join("report.pdf"), "new").unwrap();

        a.add("report.pdf");

        assert_eq!(
            b.done(Direction::Receiving).await.path,
            b.received.join("report (3).pdf")
        );
        assert_eq!(
            b.received(),
            ["report (2).pdf.ferry-part", "report (3).pdf", "report.pdf"]
        );
        assert_eq!(fs::read(b.received.join("report.pdf")).unwrap(), b"old");
        assert_eq!(fs::read(b.received.join("report (3).pdf")).unwrap(), b"new");
    }

    #[tokio::test]
    async fn name_taken_during_the_copy_is_kept() {
        let (a, mut b, wire) = wired().await;
        fs::write(a.folder.join("big"), contents(1)).unwrap();
        wire.allow(BIG / 2);
        a.add("big");
        wire.used_up().await;
        fs::write(b.received.join("big"), "taken").unwrap();

        wire.allow(usize::MAX);

        assert_eq!(
            b.done(Direction::Receiving).await.path,
            b.received.join("big (2)")
        );
        assert_eq!(b.received(), ["big", "big (2)"]);
        assert_eq!(fs::read(b.received.join("big")).unwrap(), b"taken");
    }

    #[tokio::test]
    async fn longest_name_arrives_twice() {
        let (a, mut b) = paired().await;
        let name = "x".repeat(255);
        fs::write(a.folder.join(&name), "x").unwrap();

        a.add(&name);
        a.add(&name);

        assert_eq!(
            b.done(Direction::Receiving).await.path,
            b.received.join(&name)
        );
        let second = b.done(Direction::Receiving).await.path;
        assert!(second.to_str().unwrap().ends_with("x (2)"), "{second:?}");
        assert_eq!(b.received().len(), 2);
    }

    #[tokio::test]
    async fn cancelled_transfer_leaves_nothing() {
        for (by, connected) in [
            (Direction::Sending, true),
            (Direction::Receiving, true),
            (Direction::Sending, false),
            (Direction::Receiving, false),
        ] {
            let (mut a, mut b, wire) = wired().await;
            fs::create_dir(a.folder.join("folder")).unwrap();
            fs::write(a.folder.join("folder/big"), contents(1)).unwrap();
            fs::write(a.folder.join("next"), "next").unwrap();
            wire.allow(BIG / 2);
            a.add("folder");
            wire.used_up().await;
            let running = |transfer: &Transfer| matches!(transfer.state, State::Running { .. });
            let ids = (a.transfer(running).await.id, b.transfer(running).await.id);
            if !connected {
                wire.cut();
                for pc in [&mut a, &mut b] {
                    while pc.next().await != Event::Reconnecting {}
                }
            }

            let (pc, id) = match by {
                Direction::Sending => (&mut a, ids.0),
                Direction::Receiving => (&mut b, ids.1),
            };
            pc.command(Command::Cancel(id));
            assert_eq!(pc.ended(by).await.state, State::Cancelled);
            wire.allow(usize::MAX);
            wire.restore();

            let (pc, other) = match by {
                Direction::Sending => (&mut b, Direction::Receiving),
                Direction::Receiving => (&mut a, Direction::Sending),
            };
            assert_eq!(pc.ended(other).await.state, State::Cancelled);
            becomes_empty(&b).await;
            a.add("next");
            b.done(Direction::Receiving).await;
            assert_eq!(b.received(), ["next"]);
        }
    }

    #[tokio::test]
    async fn closing_the_app_leaves_nothing() {
        let (mut a, mut b, wire) = wired().await;
        fs::write(a.folder.join("big"), contents(1)).unwrap();
        wire.allow(BIG / 2);
        a.add("big");
        wire.used_up().await;

        b.close();

        assert_eq!(b.ended(Direction::Receiving).await.state, State::Cancelled);
        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
        assert_eq!(b.received(), [""; 0]);
        assert_eq!(a.ended(Direction::Sending).await.state, State::Cancelled);
        assert_eq!(a.next().await, Event::Closed(Reason::Ended));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn closed_app_can_start_again_before_the_partial_files_are_gone() {
        let (mut a, mut b, wire) = wired().await;
        fs::write(a.folder.join("big"), contents(1)).unwrap();
        wire.allow(BIG / 4);
        a.add("big");
        wire.used_up().await;
        let stall = Stall::of(&b.received.join("big.ferry-part")).await;
        wire.allow(usize::MAX);
        stall.keeps_somebody_waiting().await;

        b.close();

        assert!(within(&mut b.announced).await.is_err());
        assert_eq!(b.received(), ["big.ferry-part"]);
        drop(stall);
        while b.next().await != Event::Closed(Reason::Ended) {}
        assert_eq!(b.received(), [""; 0]);
        while a.next().await != Event::Closed(Reason::Ended) {}
    }

    #[tokio::test]
    async fn failed_write_leaves_nothing() {
        let (mut a, mut b, wire) = wired().await;
        fs::create_dir_all(a.folder.join("folder/later")).unwrap();
        fs::write(a.folder.join("folder/big"), contents(1)).unwrap();
        fs::write(a.folder.join("folder/later/small"), "x").unwrap();
        wire.allow(BIG / 2);
        a.add("folder");
        wire.used_up().await;
        let later = b.received.join("folder.ferry-part/later");
        appears(&later).await;
        fs::set_permissions(later, PermissionsExt::from_mode(0o500)).unwrap();

        wire.allow(usize::MAX);

        let failed = State::Failed("Permission denied (os error 13)".into());
        assert_eq!(a.ended(Direction::Sending).await.state, failed);
        assert_eq!(b.ended(Direction::Receiving).await.state, failed);
        becomes_empty(&b).await;
    }

    #[tokio::test]
    async fn symlink_put_into_a_partial_folder_is_not_followed() {
        let (a, mut b, wire) = wired().await;
        let elsewhere = Scratch::new();
        fs::create_dir_all(a.folder.join("folder/later")).unwrap();
        fs::write(a.folder.join("folder/big"), contents(1)).unwrap();
        fs::write(a.folder.join("folder/later/small"), "x").unwrap();
        wire.allow(BIG / 2);
        a.add("folder");
        wire.used_up().await;
        let later = b.received.join("folder.ferry-part/later");
        appears(&later).await;
        fs::remove_dir(&later).unwrap();
        symlink(&*elsewhere, later).unwrap();

        wire.allow(usize::MAX);

        assert!(matches!(
            b.ended(Direction::Receiving).await.state,
            State::Failed(_)
        ));
        assert_eq!(fs::read_dir(&*elsewhere).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn too_large_transfer_is_refused() {
        let (mut a, mut b, wire) = wired().await;
        let disk = rustix::fs::statvfs(&*b.received).unwrap();
        let file = File::create(a.folder.join("huge")).unwrap();
        file.set_len(disk.f_blocks * disk.f_frsize).unwrap();
        // If it were not refused, this keeps it from filling the disk.
        wire.allow(1_000_000);

        a.add("huge");

        let refused = State::Refused("there is not enough free space".into());
        assert_eq!(b.ended(Direction::Receiving).await.state, refused);
        wire.allow(usize::MAX);
        assert_eq!(a.ended(Direction::Sending).await.state, refused);
        assert_eq!(b.received(), [""; 0]);
    }

    #[tokio::test]
    async fn changed_file_is_missing_and_the_rest_arrives() {
        let (mut a, mut b, wire) = wired().await;
        let folder = a.folder.join("folder");
        fs::create_dir(&folder).unwrap();
        // One of these is copied halfway when both change, the other has not been read yet.
        fs::write(folder.join("rewritten"), contents(1)).unwrap();
        fs::write(folder.join("deleted"), contents(2)).unwrap();
        fs::write(folder.join("unreadable"), "x").unwrap();
        fs::set_permissions(folder.join("unreadable"), PermissionsExt::from_mode(0o000)).unwrap();
        fs::create_dir(folder.join("rest")).unwrap();
        fs::write(folder.join("rest/of it"), "x").unwrap();
        wire.allow(BIG / 2);
        a.add("folder");
        wire.used_up().await;
        fs::write(folder.join("rewritten"), contents(3)).unwrap();
        fs::remove_file(folder.join("deleted")).unwrap();

        wire.allow(usize::MAX);

        for (pc, direction) in [(&mut a, Direction::Sending), (&mut b, Direction::Receiving)] {
            let State::Done {
                mut missing,
                skipped: 0,
                ..
            } = pc.ended(direction).await.state
            else {
                panic!()
            };
            missing.sort();
            assert_eq!(
                missing,
                ["folder/deleted", "folder/rewritten", "folder/unreadable"]
            );
        }
        let arrived: Vec<_> = tree(&b.received.join("folder")).into_keys().collect();
        assert_eq!(arrived, ["folder", "folder/rest", "folder/rest/of it"]);
    }

    #[tokio::test]
    async fn changed_file_on_its_own_fails() {
        let (mut a, mut b, wire) = wired().await;
        fs::write(a.folder.join("big"), contents(1)).unwrap();
        wire.allow(BIG / 2);
        a.add("big");
        wire.used_up().await;
        fs::write(a.folder.join("big"), contents(2)).unwrap();

        wire.allow(usize::MAX);

        let failed = State::Failed("it changed or could not be read".into());
        assert_eq!(a.ended(Direction::Sending).await.state, failed);
        assert_eq!(b.ended(Direction::Receiving).await.state, failed);
        becomes_empty(&b).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn slow_disk_does_not_break_the_connection() {
        let (mut a, mut b, wire) = wired().await;
        fs::write(a.folder.join("big"), contents(1)).unwrap();
        wire.allow(BIG / 4);
        a.add("big");
        wire.used_up().await;
        let stall = Stall::of(&b.received.join("big.ferry-part")).await;

        wire.allow(usize::MAX);
        tokio::time::sleep(2 * SILENCE).await;
        drop(stall);

        for (pc, direction) in [(&mut a, Direction::Sending), (&mut b, Direction::Receiving)] {
            loop {
                match pc.next().await {
                    Event::Transfer(transfer) if transfer.state.ended() => {
                        assert_eq!(transfer.direction, direction);
                        assert_eq!(
                            transfer.state,
                            State::Done {
                                total: BIG as u64,
                                missing: vec![],
                                skipped: 0
                            }
                        );
                        break;
                    }
                    Event::Transfer(_) => {}
                    event => panic!("{event:?}"),
                }
            }
        }
        assert!(fs::read(b.received.join("big")).unwrap() == contents(1));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn closing_the_app_while_the_other_disk_is_slow_ends_both_sides() {
        // The PC that closes only waits for a while, which a busy disk could use up.
        let (mut a, mut b) = (
            Pc::start().await,
            Pc::receiving_into(Scratch::in_memory()).await,
        );
        let wire = Wire::to(b.address).await;
        a.pair_with(wire.address, &mut b).await;
        fs::write(a.folder.join("huge"), vec![1; 5 * BIG]).unwrap();
        wire.allow(BIG / 4);
        a.add("huge");
        wire.used_up().await;
        let stall = Stall::of(&b.received.join("huge.ferry-part")).await;
        wire.allow(usize::MAX);
        // Until then, the connection is full.
        tokio::time::sleep(SILENCE).await;

        a.close();
        tokio::time::sleep(2 * SILENCE).await;
        drop(stall);

        assert_eq!(b.ended(Direction::Receiving).await.state, State::Cancelled);
        assert_eq!(b.next().await, Event::Closed(Reason::Ended));
        assert_eq!(b.received(), [""; 0]);
    }

    /// Lets nobody open a file for writing, by means of a lease. Needs a test with several threads: if the
    /// disk is slow under the test itself, a single one would keep both PCs from working.
    struct Stall(File);

    impl Stall {
        /// Starts as soon as everything that has arrived is written.
        async fn of(path: &Path) -> Self {
            appears(path).await;
            let stall = Self(File::open(path).unwrap());
            within(async {
                while !stall.lease(libc::F_RDLCK) {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            stall
        }

        async fn keeps_somebody_waiting(&self) {
            use std::os::fd::AsRawFd;
            // SAFETY: this only takes numbers.
            let lease = || unsafe { libc::fcntl(self.0.as_raw_fd(), libc::F_GETLEASE) };
            within(async {
                while lease() == libc::F_RDLCK {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }

        fn lease(&self, kind: i32) -> bool {
            use std::os::fd::AsRawFd;
            // SAFETY: both only take numbers. Without the first, a waiting writer would end the process.
            unsafe {
                libc::signal(libc::SIGIO, libc::SIG_IGN);
                libc::fcntl(self.0.as_raw_fd(), libc::F_SETLEASE, kind) == 0
            }
        }
    }
}

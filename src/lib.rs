mod discovery;
pub mod entry;
mod protocol;
mod queue;
mod session;
#[cfg(test)]
mod testing;
mod transfer;
mod transport;

use std::{
    io,
    net::{self, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    thread,
};

use tokio::{
    net::TcpListener,
    runtime::Runtime,
    sync::{mpsc, watch},
    task::JoinSet,
};

pub use protocol::PeerId;
pub use transfer::{Direction, State, Transfer, TransferId};

#[derive(Debug)]
pub enum Command {
    /// Leads to `Code` or `Closed`, unless this peer is connected already. A session with another peer
    /// ends first.
    Connect(PeerId),
    ConfirmCode(bool),
    Add(Vec<PathBuf>),
    /// Applies to transfers that start later.
    ReceiveInto(PathBuf),
    Cancel(TransferId),
    Disconnect,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    Peers(Vec<Peer>),
    /// No other PC can be found until the next `Peers`, for example because Avahi is not running.
    DiscoveryFailed(String),
    /// The code to compare with this PC, which may have connected by itself; answered with `ConfirmCode`.
    Code(Peer, u32),
    Connected(Peer),
    Reconnecting,
    Transfer(Transfer),
    Closed(Reason),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Peer {
    pub id: PeerId,
    /// Not to be trusted: any PC on the network can choose any name.
    pub name: String,
    pub addresses: Vec<SocketAddr>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Reason {
    Unreachable,
    /// The codes did not match, or the other PC is busy.
    Declined,
    /// One of the users disconnected.
    Ended,
    /// The two PCs have no version of the protocol in common. Also reported when such a PC tried to
    /// connect to this one while it was idle.
    Incompatible,
}

/// Not configurable, because firewalls have to let it through.
pub const PORT: u16 = 47474;

/// Runs until the returned sender is dropped. `Closed` then shows that no transfer is left. The events
/// end once the other PC has been told, or cannot be reached for a while. `folder` receives files until
/// `ReceiveInto` names another.
pub fn start(
    folder: PathBuf,
    events: mpsc::UnboundedSender<Event>,
) -> io::Result<mpsc::UnboundedSender<Command>> {
    // IPv6 can be turned off in the kernel.
    let listener = net::TcpListener::bind((Ipv6Addr::UNSPECIFIED, PORT))
        .or_else(|_| net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, PORT)))?;
    listener.set_nonblocking(true)?;
    let runtime = Runtime::new()?;
    let listener = {
        let _guard = runtime.enter();
        TcpListener::from_std(listener)?
    };
    let identity = transport::Identity::generate();
    let (commands, queue) = mpsc::unbounded_channel();
    let (sender, peers) = watch::channel(Ok(vec![]));
    let mut visible = JoinSet::new();
    let discovery = discovery::run(identity.id, PORT, sender);
    visible.spawn_on(discovery, runtime.handle());
    thread::spawn(move || {
        runtime.block_on(session::run(
            identity, listener, visible, peers, folder, queue, events,
        ))
    });
    Ok(commands)
}

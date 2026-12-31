//! Gets a connection to one other PC, even if the firewalls of both drop or reject incoming connections.
//!
//! Each PC opens a door, a port for this meeting only, and announces it. Both dial the other's door from
//! their own, so each firewall takes the other PC's attempt for the answer to its own PC's. Dialling the
//! port that every Ferry listens on is quicker where the firewall lets it through.

use std::{
    collections::BTreeSet,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use futures_util::{StreamExt, future::pending, stream::FuturesUnordered};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{
    net::{TcpListener, TcpSocket, TcpStream},
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{
    PeerId,
    discovery::{Announcement, Door, Found, MOST_ADDRESSES, Nearby},
    transport::{Identity, OPENING, Opened, SILENCE, listen, open_and_send},
};

/// How long a door is used. Firewalls remember a pair of ports that has carried a connection for minutes,
/// and a new connection between the same two would not get through. Announcing the next door also makes
/// up for a lost announcement.
const DOOR: Duration = Duration::from_millis(2500);
const OPENINGS: usize = 16;
pub const RETRY: Duration = Duration::from_millis(250);
/// How long this PC does its part when another one asks for a meeting.
const ANSWER: Duration = Duration::from_secs(5);
/// Any PC on the network can ask, also in the name of others. These keep that from making this PC dial
/// many addresses quickly.
const ANSWER_RETRY: Duration = Duration::from_secs(1);
const ANSWER_ADDRESSES: usize = 8;

pub struct Meetings {
    pub identity: Arc<Identity>,
    pub nearby: watch::Receiver<Found>,
    pub announcement: watch::Sender<Announcement>,
    pub opened: mpsc::Sender<Opened>,
}

/// Ends when dropped.
pub struct Meeting(JoinHandle<()>);

impl Meeting {
    pub fn is_over(&self) -> bool {
        self.0.is_finished()
    }
}

impl Drop for Meeting {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Meetings {
    /// Tries the `last` addresses as well as those that are known at the moment, and asks the other PC to
    /// do the same.
    pub fn meet(&self, peer: PeerId, last: Vec<SocketAddr>) -> Meeting {
        Meeting(tokio::spawn(self.attempt(peer, last, true).run()))
    }

    /// The part of the PC that was asked.
    pub fn answer(&self, peer: PeerId) -> Meeting {
        let attempt = self.attempt(peer, vec![], false);
        Meeting(tokio::spawn(async {
            let _ = timeout(ANSWER, attempt.run()).await;
        }))
    }

    fn attempt(&self, peer: PeerId, last: Vec<SocketAddr>, asks: bool) -> Attempt {
        Attempt {
            identity: self.identity.clone(),
            nearby: self.nearby.clone(),
            announcement: self.announcement.clone(),
            opened: self.opened.clone(),
            peer,
            last,
            asks,
        }
    }
}

struct Attempt {
    identity: Arc<Identity>,
    nearby: watch::Receiver<Found>,
    announcement: watch::Sender<Announcement>,
    opened: mpsc::Sender<Opened>,
    peer: PeerId,
    last: Vec<SocketAddr>,
    asks: bool,
}

impl Attempt {
    async fn run(self) {
        tokio::join!(
            self.everywhere(|address| self.dial(address)),
            self.open_doors()
        );
    }

    async fn dial(&self, address: SocketAddr) {
        loop {
            let connecting = timeout(SILENCE, self.connect(0, address));
            if let Ok(Ok(stream)) = connecting.await
                && self.open(stream).await
            {
                sleep(OPENING).await;
            }
            sleep(self.pause()).await;
        }
    }

    async fn open_doors(&self) {
        let mut _announced;
        loop {
            let door = listener().and_then(|door| Ok((door.local_addr()?.port(), door)));
            let Ok((port, listener)) = door else {
                sleep(DOOR).await;
                continue;
            };
            _announced = self.announce(port);
            let _ = timeout(DOOR, async {
                tokio::join!(
                    listen(
                        self.identity.clone(),
                        listener,
                        OPENINGS,
                        self.opened.clone()
                    ),
                    self.everywhere(|address| self.knock(address, port))
                )
            })
            .await;
        }
    }

    /// Dials the other PC's door from the one at `port`.
    async fn knock(&self, mut address: SocketAddr, port: u16) {
        let mut nearby = self.nearby.clone();
        loop {
            let door = self.door(&nearby.borrow());
            let replaced = nearby.wait_for(|found| self.door(found) != door);
            if let Some(door) = door {
                address.set_port(door);
                let connected = tokio::select! {
                    connected = self.connect(port, address) => connected.ok(),
                    _ = replaced => None,
                };
                if let Some(stream) = connected {
                    // Goes on when this door is closed.
                    let (identity, opened) = (self.identity.clone(), self.opened.clone());
                    tokio::spawn(open_and_send(identity, stream, Some(self.peer), opened));
                    return pending().await;
                }
                sleep(self.pause()).await;
            } else {
                let _ = replaced.await;
            }
        }
    }

    fn door(&self, found: &Found) -> Option<u16> {
        Some(self.find(found)?.door?.port)
    }

    /// Does the same with every address for as long as it is known.
    async fn everywhere<F: Future<Output = ()>>(&self, reach: impl Fn(SocketAddr) -> F) {
        let most = if self.asks {
            MOST_ADDRESSES
        } else {
            ANSWER_ADDRESSES
        };
        let mut nearby = self.nearby.clone();
        let mut known = BTreeSet::new();
        let mut running = FuturesUnordered::new();
        loop {
            for address in self.addresses(&nearby.borrow_and_update()) {
                if known.len() < most && known.insert(address) {
                    let reaching = reach(address);
                    let mut nearby = self.nearby.clone();
                    running.push(async move {
                        let gone =
                            nearby.wait_for(|found| !self.addresses(found).contains(&address));
                        tokio::select! {
                            () = reaching => {}
                            Ok(_) = gone => {}
                        }
                        address
                    });
                }
            }
            tokio::select! {
                Ok(()) = nearby.changed() => {}
                Some(gone) = running.next() => drop(known.remove(&gone)),
                else => pending().await,
            }
        }
    }

    fn addresses(&self, found: &Found) -> Vec<SocketAddr> {
        let announced = self.find(found).map(|pc| &pc.peer.addresses);
        let last = self.last.iter();
        last.chain(announced.into_iter().flatten())
            .copied()
            .collect()
    }

    fn find<'a>(&self, found: &'a Found) -> Option<&'a Nearby> {
        found.iter().flatten().find(|pc| pc.peer.id == self.peer)
    }

    async fn connect(&self, from: u16, to: SocketAddr) -> io::Result<TcpStream> {
        let any = match to {
            SocketAddr::V4(_) => IpAddr::from(Ipv4Addr::UNSPECIFIED),
            SocketAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
        };
        let socket = bind(SocketAddr::new(any, from))?;
        if !self.asks {
            // Routers drop it: whoever asks can name any address, but none outside of this network.
            match to {
                SocketAddr::V4(_) => socket.set_ttl_v4(1)?,
                SocketAddr::V6(_) => socket.set_unicast_hops_v6(1)?,
            }
        }
        TcpSocket::from_std_stream(socket.into()).connect(to).await
    }

    async fn open(&self, stream: TcpStream) -> bool {
        let (identity, opened) = (self.identity.clone(), self.opened.clone());
        open_and_send(identity, stream, Some(self.peer), opened).await
    }

    fn pause(&self) -> Duration {
        if self.asks { RETRY } else { ANSWER_RETRY }
    }

    fn announce(&self, port: u16) -> Announced<'_> {
        let door = Door {
            port,
            asks: self.asks,
        };
        self.announcement.send_modify(|announcement| {
            announcement.doors.insert(self.peer, door);
        });
        Announced(self, port)
    }
}

/// Withdraws a door that no later one has replaced when dropped.
struct Announced<'a>(&'a Attempt, u16);

impl Drop for Announced<'_> {
    fn drop(&mut self) {
        let Self(attempt, port) = self;
        attempt.announcement.send_if_modified(|announcement| {
            let current = announcement.doors.get(&attempt.peer);
            let withdrawn = current.is_some_and(|door| door.port == *port);
            if withdrawn {
                announcement.doors.remove(&attempt.peer);
            }
            withdrawn
        });
    }
}

fn listener() -> io::Result<TcpListener> {
    // IPv6 can be turned off in the kernel.
    let socket = bind((Ipv6Addr::UNSPECIFIED, 0).into())
        .or_else(|_| bind((Ipv4Addr::UNSPECIFIED, 0).into()))?;
    socket.listen(OPENINGS as i32)?;
    TcpListener::from_std(socket.into())
}

/// Several sockets of this process can use the same port.
fn bind(address: SocketAddr) -> io::Result<Socket> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    socket.set_nonblocking(true)?;
    socket.set_reuse_port(true)?;
    socket.bind(&address.into())?;
    Ok(socket)
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;

    use super::*;
    use crate::testing::{Pc, within};

    /// Lets `syn` read how a connection to this socket began.
    fn save_syn(listener: &TcpListener) {
        let on: libc::c_int = 1;
        let size = size_of_val(&on) as libc::socklen_t;
        let (level, option) = (libc::IPPROTO_TCP, libc::TCP_SAVE_SYN);
        // SAFETY: `on` is an integer of the given size.
        let result = unsafe {
            libc::setsockopt(
                listener.as_raw_fd(),
                level,
                option,
                (&raw const on).cast(),
                size,
            )
        };
        assert_eq!(result, 0);
    }

    /// The first packet, from its IP header on.
    fn syn(stream: &TcpStream) -> [u8; 256] {
        let mut packet = [0; 256];
        let mut size = packet.len() as libc::socklen_t;
        let (level, option) = (libc::IPPROTO_TCP, libc::TCP_SAVED_SYN);
        let buffer = packet.as_mut_ptr().cast();
        // SAFETY: the kernel writes at most `size` bytes to `buffer`.
        let result =
            unsafe { libc::getsockopt(stream.as_raw_fd(), level, option, buffer, &mut size) };
        assert_eq!(result, 0);
        packet
    }

    #[tokio::test]
    async fn stranger_that_asks_cannot_make_this_pc_connect_beyond_its_network() {
        for (address, hops) in [("127.0.0.1:0", 8), ("[::1]:0", 7)] {
            let listener = TcpListener::bind(address).await.unwrap();
            save_syn(&listener);
            let pc = Pc::start().await;

            pc.is_asked_by(
                [PeerId([1; 32])].into_iter(),
                listener.local_addr().unwrap(),
            );

            let (stream, _) = within(listener.accept()).await.unwrap();
            assert_eq!(syn(&stream)[hops], 1);
        }
    }
}

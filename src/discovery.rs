use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    net::{IpAddr, SocketAddr, SocketAddrV6},
    time::Duration,
};

use mdns_sd::{Error, IfKind, ResolvedService, ScopedIp, ServiceDaemon, ServiceEvent, ServiceInfo};
use rustix::system::uname;
use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, interval_at, sleep},
};

use crate::{Peer, PeerId};

const SERVICE: &str = "_ferry._tcp.local.";
const RETRY: Duration = Duration::from_secs(2);
/// How soon a cable that was plugged in is noticed, in seconds.
const CHECK_NETWORKS: u32 = 1;
/// How often the search starts anew, and with it the pauses between the questions, which double. Otherwise,
/// a PC whose announcement got lost could stay unknown for up to an hour.
const SEARCH: Duration = Duration::from_secs(10);
/// A new search repeats up to two events for each known service at once, and ends if its channel, which
/// holds 1000 events, is full.
const MOST_REPEATED: usize = 400;
/// Any PC on the network can announce any number of these.
const MOST_PEERS: usize = 256;
pub const MOST_ADDRESSES: usize = 32;
/// Before the number of a door.
const ASKS: &str = "ask ";

/// The other PCs, or why none can be found.
pub type Found = Result<Vec<Nearby>, String>;

#[derive(Clone, Debug, PartialEq)]
pub struct Nearby {
    pub peer: Peer,
    /// Whether a user can select it. A PC that only wants to end a session cannot be selected.
    pub listed: bool,
    /// Only the one for this PC.
    pub door: Option<Door>,
}

/// A port that a PC has opened to meet one other PC.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Door {
    pub port: u16,
    /// Whether the other PC is asked to open one too.
    pub asks: bool,
}

/// What this PC tells the others.
#[derive(Clone, Debug, PartialEq)]
pub struct Announcement {
    pub listed: bool,
    pub doors: BTreeMap<PeerId, Door>,
}

/// What the session needs to know of `run`.
pub struct Discovery {
    pub announcement: watch::Sender<Announcement>,
    pub nearby: watch::Receiver<Found>,
    pub running: JoinSet<()>,
}

/// Keeps the list of the others up to date. Ends once `announcement` has no sender and the others know
/// that this PC is gone.
pub async fn run(
    id: PeerId,
    port: u16,
    mut announcement: watch::Receiver<Announcement>,
    nearby: watch::Sender<Found>,
) {
    while let Err(error) = announce_and_browse(id, port, &mut announcement, &nearby).await {
        publish(&nearby, Err(error.to_string()));
        tokio::select! {
            () = sleep(RETRY) => {}
            Err(_) = announcement.changed() => return,
        }
    }
}

fn publish(nearby: &watch::Sender<Found>, found: Found) {
    nearby.send_if_modified(|nearby| {
        let changed = *nearby != found;
        *nearby = found;
        changed
    });
}

async fn announce_and_browse(
    id: PeerId,
    port: u16,
    announcement: &mut watch::Receiver<Announcement>,
    nearby: &watch::Sender<Found>,
) -> Result<(), Error> {
    let daemon = ServiceDaemon::new()?;
    let ended = async {
        daemon.set_ip_check_interval(CHECK_NETWORKS)?;
        daemon.disable_interface(vec![IfKind::LoopbackV4, IfKind::LoopbackV6])?;
        daemon.register(service(id, port, announcement)?)?;
        let mut events = daemon.browse(SERVICE)?;
        // Replaces `events` once these have ended, so that no event is lost.
        let mut next = None;
        let mut search = interval_at(Instant::now() + SEARCH, SEARCH);
        let mut known = BTreeSet::new();
        let mut found = BTreeMap::new();
        loop {
            publish(nearby, Ok(found.values().cloned().collect()));
            tokio::select! {
                event = events.recv_async() => match event {
                    Ok(event) => {
                        match &event {
                            ServiceEvent::ServiceFound(_, name) => drop(known.insert(name.clone())),
                            ServiceEvent::ServiceRemoved(_, name) => drop(known.remove(name)),
                            _ => {}
                        }
                        update(&mut found, event, id);
                    }
                    // Without a next one, there were more events than the channel holds. The same could
                    // happen to every new search of this daemon, as it repeats what the daemon knows.
                    Err(_) => events = next.take().ok_or(Error::Again)?,
                },
                _ = search.tick(), if next.is_none() && known.len() <= MOST_REPEATED => {
                    next = Some(daemon.browse(SERVICE)?);
                }
                changed = announcement.changed() => match changed {
                    Ok(()) => daemon.register(service(id, port, announcement)?)?,
                    Err(_) => return Ok(()),
                },
            }
        }
    }
    .await;
    // Tells the others and ends the daemon's thread.
    if let Ok(status) = daemon.shutdown() {
        let _ = status.recv_async().await;
    }
    ended
}

fn service(
    id: PeerId,
    port: u16,
    announcement: &mut watch::Receiver<Announcement>,
) -> Result<ServiceInfo, Error> {
    let Announcement { listed, doors } = &*announcement.borrow_and_update();
    let mut text = HashMap::from([("id".to_string(), id.to_string())]);
    if *listed {
        let name = uname().nodename().to_string_lossy().into_owned();
        text.insert("name".into(), name);
    }
    for (peer, door) in doors {
        let asks = if door.asks { ASKS } else { "" };
        text.insert(peer.to_string(), format!("{asks}{}", door.port));
    }
    let name = instance(id);
    // Avahi would rename the PC if another program announced the PC's own host name.
    let host = format!("ferry-{name}.local.");
    let mut service = ServiceInfo::new(SERVICE, &name, &host, "", port, text)?.enable_addr_auto();
    // No other PC has the same id, and finding that out would delay every change by a second.
    service.set_requires_probe(false);
    Ok(service)
}

/// Unlike an id, it fits into a part of a host name.
fn instance(id: PeerId) -> String {
    id.to_string()[..32].into()
}

fn update(found: &mut BTreeMap<String, Nearby>, event: ServiceEvent, me: PeerId) {
    match event {
        ServiceEvent::ServiceResolved(service) => {
            let nearby = read(&service, me);
            let name = service.fullname;
            match nearby {
                Some(nearby) if found.len() < MOST_PEERS || found.contains_key(&name) => {
                    found.insert(name, nearby);
                }
                _ => drop(found.remove(&name)),
            }
        }
        ServiceEvent::ServiceRemoved(_, name) => drop(found.remove(&name)),
        _ => {}
    }
}

/// Nothing if it does not look like another Ferry; any program can announce anything.
fn read(service: &ResolvedService, me: PeerId) -> Option<Nearby> {
    let id: PeerId = service.get_property_val_str("id")?.parse().ok()?;
    let instance = service.fullname.strip_suffix(SERVICE)?.strip_suffix('.')?;
    if id == me || instance != self::instance(id) {
        return None;
    }
    let name = service.get_property_val_str("name");
    let addresses: BTreeSet<_> = service
        .addresses
        .iter()
        .filter(|ip| !leads_here(ip.to_ip_addr()))
        .map(|ip| address(ip, service.port))
        .collect();
    let door = service
        .get_property_val_str(&me.to_string())
        .and_then(|door| {
            let port = door.strip_prefix(ASKS);
            Some(Door {
                port: port.unwrap_or(door).parse().ok()?,
                asks: port.is_some(),
            })
        });
    Some(Nearby {
        peer: Peer {
            id,
            name: name.unwrap_or_default().into(),
            addresses: addresses.into_iter().take(MOST_ADDRESSES).collect(),
        },
        listed: name.is_some(),
        door,
    })
}

/// Another program could use these to make this PC connect to its own services.
fn leads_here(ip: IpAddr) -> bool {
    let ip = ip.to_canonical();
    ip.is_loopback() || ip.is_unspecified()
}

fn address(ip: &ScopedIp, port: u16) -> SocketAddr {
    match ip {
        ScopedIp::V6(ip) if ip.addr().is_unicast_link_local() => {
            SocketAddrV6::new(*ip.addr(), port, 0, ip.scope_id().index).into()
        }
        ip => SocketAddr::new(ip.to_ip_addr(), port),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ME: PeerId = PeerId([1; 32]);

    fn announced(instance: &str, text: &[(&str, &str)]) -> ResolvedService {
        ServiceInfo::new(SERVICE, instance, "other.local.", "10.0.0.5", 47474, text)
            .unwrap()
            .as_resolved_service()
    }

    #[test]
    fn what_a_pc_announces_is_read_by_the_others() {
        let id = PeerId([2; 32]);
        for (listed, asks) in [(true, true), (false, false)] {
            let door = Door { port: 40123, asks };
            let doors = [(ME, door), (PeerId([3; 32]), Door { port: 1, asks })].into();
            let (_sender, mut announcement) = watch::channel(Announcement { listed, doors });
            let service = service(id, 47474, &mut announcement).unwrap();

            let nearby = read(&service.as_resolved_service(), ME).unwrap();

            assert_eq!(
                (nearby.peer.id, nearby.listed, nearby.door),
                (id, listed, Some(door))
            );
        }
    }

    #[test]
    fn addresses_of_this_pc_are_ignored() {
        let id = PeerId([2; 32]);
        let own = "127.0.0.1,0.0.0.0,::1,::,::ffff:127.0.0.1,10.0.0.5";
        let text = [("id", &*id.to_string())];
        let service = ServiceInfo::new(
            SERVICE,
            &instance(id),
            "other.local.",
            own,
            47474,
            &text[..],
        );

        let nearby = read(&service.unwrap().as_resolved_service(), ME).unwrap();

        assert_eq!(nearby.peer.addresses, ["10.0.0.5:47474".parse().unwrap()]);
    }

    #[test]
    fn other_programs_are_ignored() {
        let id = PeerId([2; 32]);
        let (name, id) = (instance(id), id.to_string());
        assert!(read(&announced(&name, &[("id", &id)]), ME).is_some());

        for (name, text) in [
            (&*name, &[][..]),
            (&name, &[("id", "2")]),
            // Announced by someone else, or by a program that adds to what this PC announces.
            ("laptop", &[("id", &id)]),
            (&instance(ME), &[("id", &ME.to_string())]),
        ] {
            assert_eq!(read(&announced(name, text), ME), None);
        }
    }
}

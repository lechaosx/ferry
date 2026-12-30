use std::{
    collections::{BTreeMap, HashMap},
    net::{IpAddr, SocketAddr, SocketAddrV6},
    num::NonZeroUsize,
    time::Duration,
};

use futures_util::StreamExt;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    sync::{mpsc, watch},
    time::sleep,
};
use zbus::{
    Connection, DynamicType, MessageStream,
    fdo::DBusProxy,
    wire::{OwnedObjectPath, Type},
};

use crate::{Event, Peer, PeerId};

const AVAHI: &str = "org.freedesktop.Avahi";
const SERVICE: &str = "_ferry._tcp";
/// Every network interface, and both IPv4 and IPv6.
const ANY: i32 = -1;
const SERVER_RUNNING: i32 = 2;
const GROUP_COLLISION: i32 = 3;
const RETRY: Duration = Duration::from_secs(2);

/// Announces this PC and keeps the list of the others up to date.
pub async fn run(
    id: PeerId,
    port: u16,
    peers: watch::Sender<Vec<Peer>>,
    events: mpsc::UnboundedSender<Event>,
) {
    let mut reported = None;
    loop {
        let error = announce_and_browse(id, port, &peers)
            .await
            .err()
            .map(|error| error.to_string());
        peers.send_replace(vec![]);
        if let Some(error) = &error
            && reported.as_ref() != Some(error)
        {
            let _ = events.send(Event::DiscoveryFailed(error.clone()));
        }
        reported = error;
        sleep(RETRY).await;
    }
}

/// Returns when everything has to be set up again, as Avahi asks for when its host name changes.
async fn announce_and_browse(
    id: PeerId,
    port: u16,
    peers: &watch::Sender<Vec<Peer>>,
) -> zbus::Result<()> {
    let bus = Connection::system().await?;
    let mut signals = MessageStream::from(&bus);
    // Signals that arrive while a call waits for its reply must not block the reply.
    signals.set_max_queued(NonZeroUsize::new(4096).expect("it is not zero"));
    let dbus = DBusProxy::new(&bus).await?;
    for rule in [
        "type='signal',sender='org.freedesktop.Avahi',interface='org.freedesktop.Avahi.Server'",
        "type='signal',sender='org.freedesktop.DBus',member='NameOwnerChanged',arg0='org.freedesktop.Avahi'",
    ] {
        dbus.add_match_rule(rule.try_into()?).await?;
    }
    let state: i32 = call(&bus, "/", "Server", "GetState", &()).await?;
    if state != SERVER_RUNNING {
        return Ok(());
    }

    let mut name: String = call(&bus, "/", "Server", "GetHostName", &()).await?;
    let mut group = announce(&bus, &name, id, port).await?;
    let browse = (ANY, ANY, SERVICE, "", 0u32);
    let _browser: OwnedObjectPath = call(&bus, "/", "Server", "ServiceBrowserNew", &browse).await?;
    let mut resolvers = HashMap::new();
    let mut found = BTreeMap::new();
    while let Some(signal) = signals.next().await {
        let signal = signal?;
        let (header, body) = (signal.header(), signal.body());
        let (Some(interface), Some(member), Some(path)) =
            (header.interface(), header.member(), header.path())
        else {
            continue;
        };
        match (
            interface
                .as_str()
                .trim_start_matches("org.freedesktop.Avahi."),
            member.as_str(),
        ) {
            ("ServiceBrowser", "ItemNew") => {
                let (interface, protocol, name, kind, domain, _): (
                    i32,
                    i32,
                    String,
                    String,
                    String,
                    u32,
                ) = body.deserialize()?;
                let resolve = (interface, protocol, &name, kind, domain, protocol, 0u32);
                let resolver: OwnedObjectPath =
                    call(&bus, "/", "Server", "ServiceResolverNew", &resolve).await?;
                resolvers.insert((interface, protocol, name), resolver);
            }
            ("ServiceBrowser", "ItemRemove") => {
                let (interface, protocol, name, ..): (i32, i32, String, String, String, u32) =
                    body.deserialize()?;
                if let Some(resolver) = resolvers.remove(&(interface, protocol, name)) {
                    found.remove(resolver.as_str());
                    let () = call(&bus, resolver.as_str(), "ServiceResolver", "Free", &()).await?;
                }
            }
            ("ServiceResolver", "Found") => {
                let service: Service = body.deserialize()?;
                match service.peer() {
                    Some(peer) if peer.id != id => found.insert(path.to_string(), peer),
                    _ => found.remove(path.as_str()),
                };
            }
            ("EntryGroup", "StateChanged") if path.as_str() == group.as_str() => {
                let (state, _): (i32, String) = body.deserialize()?;
                if state == GROUP_COLLISION {
                    let () = call(&bus, group.as_str(), "EntryGroup", "Free", &()).await?;
                    name = call(&bus, "/", "Server", "GetAlternativeServiceName", &name).await?;
                    group = announce(&bus, &name, id, port).await?;
                }
            }
            ("Server", "StateChanged") | ("org.freedesktop.DBus", "NameOwnerChanged") => {
                return Ok(());
            }
            _ => {}
        }
        let known = merge(found.values());
        peers.send_if_modified(|peers| {
            let changed = *peers != known;
            *peers = known;
            changed
        });
    }
    Ok(())
}

async fn announce(
    bus: &Connection,
    name: &str,
    id: PeerId,
    port: u16,
) -> zbus::Result<OwnedObjectPath> {
    let group: OwnedObjectPath = call(bus, "/", "Server", "EntryGroupNew", &()).await?;
    let text = vec![format!("id={id}").into_bytes()];
    let service = (ANY, ANY, 0u32, name, SERVICE, "", "", port, text);
    let () = call(bus, group.as_str(), "EntryGroup", "AddService", &service).await?;
    let () = call(bus, group.as_str(), "EntryGroup", "Commit", &()).await?;
    Ok(group)
}

async fn call<R: DeserializeOwned + Type>(
    bus: &Connection,
    path: &str,
    interface: &str,
    method: &str,
    body: &(impl Serialize + DynamicType),
) -> zbus::Result<R> {
    let interface = format!("{AVAHI}.{interface}");
    bus.call_method(Some(AVAHI), path, Some(interface), method, body)
        .await?
        .body()
        .deserialize()
}

/// What `ServiceResolver` reports.
#[derive(Deserialize, Type)]
struct Service {
    interface: i32,
    _protocol: i32,
    name: String,
    _kind: String,
    _domain: String,
    _host: String,
    _address_protocol: i32,
    address: String,
    port: u16,
    text: Vec<Vec<u8>>,
    _flags: u32,
}

impl Service {
    /// Nothing if it does not look like Ferry; any program can announce anything.
    fn peer(self) -> Option<Peer> {
        let id = self
            .text
            .iter()
            .find_map(|text| str::from_utf8(text).ok()?.strip_prefix("id=")?.parse().ok())?;
        let address = match self.address.parse().ok()? {
            IpAddr::V6(ip) if ip.is_unicast_link_local() => {
                SocketAddrV6::new(ip, self.port, 0, self.interface.try_into().ok()?).into()
            }
            ip => SocketAddr::new(ip, self.port),
        };
        Some(Peer {
            id,
            name: self.name,
            addresses: vec![address],
        })
    }
}

/// The same PC is found once per network interface.
fn merge<'a>(found: impl Iterator<Item = &'a Peer>) -> Vec<Peer> {
    let mut peers = Vec::<Peer>::new();
    for peer in found {
        match peers.iter_mut().find(|known| known.id == peer.id) {
            Some(known) => {
                let new = peer
                    .addresses
                    .iter()
                    .filter(|address| !known.addresses.contains(address));
                let new: Vec<_> = new.copied().collect();
                known.addresses.extend(new);
            }
            None => peers.push(peer.clone()),
        }
    }
    peers
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(interface: i32, address: &str, text: &str) -> Service {
        Service {
            interface,
            _protocol: 0,
            name: "laptop".into(),
            _kind: SERVICE.into(),
            _domain: "local".into(),
            _host: "laptop.local".into(),
            _address_protocol: 0,
            address: address.into(),
            port: 47474,
            text: vec![b"other=1".into(), text.into()],
            _flags: 0,
        }
    }

    #[test]
    fn a_pc_on_several_networks_is_listed_once() {
        let id = |digit: &str| format!("id={}", digit.repeat(64));
        let found = [
            service(2, "192.168.1.5", &id("1")).peer().unwrap(),
            service(3, "10.0.0.5", &id("2")).peer().unwrap(),
            service(4, "10.0.0.6", &id("1")).peer().unwrap(),
            service(5, "10.0.0.6", &id("1")).peer().unwrap(),
        ];

        let peers = merge(found.iter());

        let addresses: Vec<Vec<_>> = peers
            .iter()
            .map(|peer| peer.addresses.iter().map(SocketAddr::to_string).collect())
            .collect();
        assert_eq!(
            addresses,
            [
                vec!["192.168.1.5:47474", "10.0.0.6:47474"],
                vec!["10.0.0.5:47474"]
            ]
        );
    }

    #[test]
    fn link_local_addresses_name_their_interface() {
        let id = format!("id={}", "1".repeat(64));

        let peer = service(3, "fe80::1", &id).peer().unwrap();

        assert_eq!(peer.addresses[0].to_string(), "[fe80::1%3]:47474");
    }

    #[test]
    fn other_programs_are_ignored() {
        assert_eq!(service(3, "10.0.0.1", "id=1").peer(), None);
        assert_eq!(
            service(3, "nowhere", &format!("id={}", "1".repeat(64))).peer(),
            None
        );
    }
}

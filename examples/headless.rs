//! Drives Ferry without a window: `headless FOLDER` receives into FOLDER, reads one command per line
//! and prints one JSON event per line. It ends when its input does. Tabs separate the paths of `add`.

use std::{env, io, thread};

use ferry::{Command, Event, State, Transfer, TransferId};
use serde_json::{Value, json};
use tokio::sync::mpsc;

fn main() -> io::Result<()> {
    let folder = env::args_os().nth(1).expect("a folder to receive into");
    let (sender, mut events) = mpsc::unbounded_channel();
    let commands = ferry::start(folder.into(), sender)?;
    thread::spawn(move || {
        for line in io::stdin().lines() {
            let line = line.expect("commands are UTF-8");
            commands
                .send(command(&line).expect("a valid command"))
                .expect("Ferry runs");
        }
    });
    while let Some(event) = events.blocking_recv() {
        println!("{}", describe(event));
    }
    Ok(())
}

fn command(line: &str) -> Option<Command> {
    let (name, argument) = line.split_once(' ').unwrap_or((line, ""));
    Some(match name {
        "connect" => Command::Connect(argument.parse().ok()?),
        "confirm" => Command::ConfirmCode(argument.parse().ok()?),
        "add" => Command::Add(argument.split('\t').map(Into::into).collect()),
        "receive-into" => Command::ReceiveInto(argument.into()),
        "cancel" => Command::Cancel(TransferId(argument.parse().ok()?)),
        "disconnect" => Command::Disconnect,
        _ => return None,
    })
}

fn describe(event: Event) -> Value {
    match event {
        Event::Peers(peers) => {
            let peers = peers.iter().map(|peer| {
                json!({ "id": peer.id.to_string(), "name": peer.name, "addresses": peer.addresses })
            });
            json!({ "peers": peers.collect::<Vec<_>>() })
        }
        Event::DiscoveryFailed(reason) => json!({ "discovery failed": reason }),
        Event::Code(_, code) => json!({ "code": code }),
        Event::Connected(peer) => json!({ "connected": peer.id.to_string() }),
        Event::Reconnecting => json!({ "reconnecting": true }),
        Event::Transfer(Transfer {
            id: TransferId(id),
            path,
            direction,
            state,
        }) => {
            let (state, details) = match state {
                State::Queued => ("queued", json!(null)),
                State::Running { done, total } => {
                    ("running", json!({ "done": done, "total": total }))
                }
                State::Refused(reason) => ("refused", json!(reason)),
                State::Failed(reason) => ("failed", json!(reason)),
                State::Cancelled => ("cancelled", json!(null)),
                State::Done {
                    missing, skipped, ..
                } => {
                    let missing: Vec<_> =
                        missing.iter().map(|path| path.to_string_lossy()).collect();
                    ("done", json!({ "missing": missing, "skipped": skipped }))
                }
            };
            json!({
                "transfer": id,
                "path": path.to_string_lossy(),
                "direction": format!("{direction:?}").to_lowercase(),
                "state": state,
                "details": details,
            })
        }
        Event::Incompatible => json!({ "incompatible": true }),
        Event::Closed(reason) => json!({ "closed": format!("{reason:?}").to_lowercase() }),
    }
}

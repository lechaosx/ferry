use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fmt, io,
    str::FromStr,
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::watch,
};

use crate::{entry::Manifest, transfer::State, transport::Connection};

/// The fingerprint of a PC's public key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerId(pub [u8; 32]);

impl fmt::Display for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(&blake3::Hash::from_bytes(self.0).to_hex())
    }
}

impl FromStr for PeerId {
    type Err = blake3::HexError;
    fn from_str(hex: &str) -> Result<Self, Self::Err> {
        Ok(Self(blake3::Hash::from_hex(hex)?.into()))
    }
}

/// Transfers are numbered by the PC that sends the files.
#[derive(Debug, Serialize, Deserialize)]
pub enum Message {
    /// Opens a connection for pairing.
    Commit([u8; 32]),
    /// Opens a connection that replaces a lost one.
    Resume,
    Nonce([u8; 32]),
    Reveal([u8; 32]),
    Confirm,
    Heartbeat,
    Bye,

    /// Every transfer that has not ended for the sender, with the name of the file or folder.
    Queue(BTreeMap<u64, OsString>),
    Offer(u64, Arc<Manifest>),
    Data(u64, Piece),
    /// The sender has ended the transfer: it failed for this reason, or was cancelled.
    Stop(u64, Option<String>),
    /// Answers `Queue`: what has arrived of each offered transfer that has not ended.
    Progress(BTreeMap<u64, Progress>),
    State(u64, State),
}

/// The contents of everything from the previous point up to this one.
#[derive(Debug, Serialize, Deserialize)]
pub struct Piece {
    pub to: Progress,
    /// Nodes in between that could not be read. Whatever has arrived of them before is worthless.
    pub missing: BTreeSet<usize>,
    /// Without the missing nodes.
    #[serde(with = "serde_bytes")]
    pub bytes: Vec<u8>,
}

/// A point in the contents of all files, in the order of the manifest.
#[derive(Clone, Copy, Debug, Default, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct Progress {
    pub node: usize,
    pub offset: u64,
}

/// Bounds what a PC that has not been paired can make Ferry store.
const UNTRUSTED: u64 = 1024;

/// Larger messages wait until the peer is trusted.
pub async fn read(
    reader: &mut (impl AsyncRead + Unpin),
    trusted: &mut watch::Receiver<bool>,
) -> io::Result<Message> {
    let length = reader.read_u64_le().await?;
    if length > UNTRUSTED {
        trusted
            .wait_for(|trusted| *trusted)
            .await
            .map_err(io::Error::other)?;
    }
    let mut body = Vec::with_capacity(length.min(1 << 20) as usize);
    reader.take(length).read_to_end(&mut body).await?;
    postcard::from_bytes(&body).map_err(io::Error::other)
}

pub async fn write(writer: &mut (impl AsyncWrite + Unpin), message: &Message) -> io::Result<()> {
    let body = postcard::to_stdvec(message).map_err(io::Error::other)?;
    writer.write_u64_le(body.len() as u64).await?;
    writer.write_all(&body).await
}

/// 0 to 999 999.
pub fn pairing_code(
    initiator: &PeerId,
    responder: &PeerId,
    nonce_i: &[u8; 32],
    nonce_r: &[u8; 32],
) -> u32 {
    let input = [&initiator.0, &responder.0, nonce_i, nonce_r]
        .map(|part| *part)
        .concat();
    let key = blake3::derive_key("ferry 2026-12-30 pairing code", &input);
    let number = u64::from_le_bytes(*key.first_chunk().expect("a key has 32 bytes"));
    (number % 1_000_000) as u32
}

/// The first half of pairing, on the PC that dialled. Nothing if the other PC refuses.
pub async fn initiate(mut connection: Connection, me: PeerId) -> Option<(Connection, u32)> {
    let nonce = nonce();
    connection
        .outbox
        .control(Message::Commit(blake3::hash(&nonce).into()));
    let Some(Message::Nonce(theirs)) = connection.incoming.recv().await else {
        return None;
    };
    connection.outbox.control(Message::Reveal(nonce));
    let code = pairing_code(&me, &connection.peer, &nonce, &theirs);
    Some((connection, code))
}

/// The counterpart of `initiate`.
pub async fn respond(
    mut connection: Connection,
    me: PeerId,
    commitment: [u8; 32],
) -> Option<(Connection, u32)> {
    let nonce = nonce();
    connection.outbox.control(Message::Nonce(nonce));
    let Some(Message::Reveal(theirs)) = connection.incoming.recv().await else {
        return None;
    };
    // Without this check, the initiator could search for a nonce that gives a code of its choice.
    if blake3::hash(&theirs) != commitment {
        return None;
    }
    let code = pairing_code(&connection.peer, &me, &theirs, &nonce);
    Some((connection, code))
}

fn nonce() -> [u8; 32] {
    let mut nonce = [0; 32];
    aws_lc_rs::rand::fill(&mut nonce).expect("the system provides random numbers");
    nonce
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt;

    use super::*;
    use crate::{
        testing::listening,
        transport::{Identity, dial},
    };

    #[tokio::test]
    async fn both_sides_compute_the_same_code() {
        let (them, address, mut arrivals) = listening().await;
        let me = Identity::generate();
        let connection = dial(&me, them.id, &[address]).await.unwrap();
        let initiating = tokio::spawn(initiate(connection, me.id));

        let arrival = arrivals.recv().await.unwrap().unwrap();
        let Message::Commit(commitment) = arrival.opening else {
            panic!("{:?}", arrival.opening)
        };
        let (_responder, theirs) = respond(arrival.connection, them.id, commitment)
            .await
            .unwrap();

        let (_initiator, ours) = initiating.await.unwrap().unwrap();
        assert_eq!(ours, theirs);
    }

    #[test]
    fn code_depends_on_each_input() {
        let (a, b, c) = ([1; 32], [2; 32], [3; 32]);
        let codes = [
            pairing_code(&PeerId(a), &PeerId(b), &a, &b),
            pairing_code(&PeerId(c), &PeerId(b), &a, &b),
            pairing_code(&PeerId(a), &PeerId(c), &a, &b),
            pairing_code(&PeerId(a), &PeerId(b), &c, &b),
            pairing_code(&PeerId(a), &PeerId(b), &a, &c),
        ];
        let different: std::collections::HashSet<_> = codes.iter().collect();
        assert_eq!(different.len(), codes.len(), "{codes:?}");
        assert!(codes.iter().all(|code| *code <= 999_999), "{codes:?}");
    }

    #[tokio::test]
    async fn wrong_commitment_closes_the_connection() {
        let (them, address, mut arrivals) = listening().await;
        let me = Identity::generate();
        let mut connection = dial(&me, them.id, &[address]).await.unwrap();
        let committed = blake3::hash(&[1; 32]).into();
        connection.outbox.control(Message::Commit(committed));
        let responder = arrivals.recv().await.unwrap().unwrap().connection;
        let responding = tokio::spawn(respond(responder, them.id, committed));
        assert!(matches!(
            connection.incoming.recv().await,
            Some(Message::Nonce(_))
        ));

        connection.outbox.control(Message::Reveal([2; 32]));

        assert!(responding.await.unwrap().is_none());
        assert!(connection.incoming.recv().await.is_none());
    }

    #[tokio::test]
    async fn large_message_waits_until_the_peer_is_trusted() {
        let (mut near, mut far) = tokio::io::duplex(1 << 20);
        let trusted = watch::Sender::new(false);
        let large = Message::Stop(0, Some("x".repeat(UNTRUSTED as usize)));
        write(&mut near, &large).await.unwrap();
        let mut seen = trusted.subscribe();
        let mut reading = std::pin::pin!(read(&mut far, &mut seen));

        assert!(reading.as_mut().now_or_never().is_none());
        trusted.send_replace(true);

        assert!(matches!(reading.await, Ok(Message::Stop(..))));
    }
}

use std::{collections::VecDeque, io, net::SocketAddr, pin::Pin, sync::Arc, time::Duration};

use aws_lc_rs::{rand::SystemRandom, signature::Ed25519KeyPair};
use rustls::{
    AlertDescription, CertificateError, ClientConfig, DigitallySignedStruct, DistinguishedName,
    Error, ServerConfig, SignatureScheme,
    client::{
        AlwaysResolvesClientRawPublicKeys,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::{CryptoProvider, aws_lc_rs::default_provider, verify_tls13_signature_with_raw_key},
    pki_types::{
        CertificateDer, PrivatePkcs8KeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime,
    },
    server::{
        AlwaysResolvesServerRawPublicKeys,
        danger::{ClientCertVerified, ClientCertVerifier},
    },
    sign::CertifiedKey,
};
use socket2::SockRef;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::{AbortHandle, JoinSet},
    time::{sleep, timeout},
};
use tokio_io_timeout::TimeoutReader;
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

use crate::protocol::{self, Message, PeerId};

/// A connection that stays silent for this long is lost.
pub const SILENCE: Duration = Duration::from_secs(2);
const HEARTBEAT: Duration = Duration::from_millis(500);
/// How long a paired peer is given to hear that the session has ended.
pub const FAREWELL: Duration = Duration::from_secs(30);
/// How long a new connection may take until the peer has proved its key, and then until its first message.
pub const OPENING: Duration = Duration::from_secs(5);

/// The versions of Ferry's protocol in this one, best first.
const VERSIONS: &[&[u8]] = &[b"ferry/1"];

pub struct Identity {
    pub id: PeerId,
    pub versions: Vec<Vec<u8>>,
    key: Arc<CertifiedKey>,
    provider: Arc<CryptoProvider>,
}

impl Identity {
    pub fn generate() -> Arc<Self> {
        let provider = default_provider();
        let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .expect("the system provides random numbers");
        let key = PrivatePkcs8KeyDer::from(key.as_ref().to_vec());
        let key = provider
            .key_provider
            .load_private_key(key.into())
            .expect("the key was just generated");
        let public =
            CertificateDer::from(key.public_key().expect("Ed25519 keys have one").to_vec());
        Arc::new(Self {
            id: fingerprint(&public),
            versions: VERSIONS.iter().map(|version| version.to_vec()).collect(),
            key: Arc::new(CertifiedKey::new(vec![public], key)),
            provider: Arc::new(provider),
        })
    }

    fn client(&self, peer: PeerId) -> ClientConfig {
        let mut config = ClientConfig::builder_with_provider(self.provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("the provider supports TLS 1.3")
            .dangerous()
            .with_custom_certificate_verifier(self.only(peer))
            .with_client_cert_resolver(Arc::new(AlwaysResolvesClientRawPublicKeys::new(
                self.key.clone(),
            )));
        config.alpn_protocols = self.versions.clone();
        config
    }

    fn server(&self, peer: PeerId) -> ServerConfig {
        let mut config = ServerConfig::builder_with_provider(self.provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("the provider supports TLS 1.3")
            .with_client_cert_verifier(self.only(peer))
            .with_cert_resolver(Arc::new(AlwaysResolvesServerRawPublicKeys::new(
                self.key.clone(),
            )));
        config.send_tls13_tickets = 0;
        config.alpn_protocols = self.versions.clone();
        config
    }

    fn only(&self, peer: PeerId) -> Arc<Pinned> {
        Arc::new(Pinned {
            expected: peer,
            provider: self.provider.clone(),
        })
    }
}

/// With raw public keys, rustls passes the key in place of a certificate.
fn fingerprint(key: &CertificateDer) -> PeerId {
    PeerId(blake3::hash(key).into())
}

/// Accepts only a peer that proves the key it is named after.
#[derive(Debug)]
struct Pinned {
    expected: PeerId,
    provider: Arc<CryptoProvider>,
}

impl Pinned {
    fn check(&self, key: &CertificateDer) -> Result<(), Error> {
        if self.expected == fingerprint(key) {
            Ok(())
        } else {
            Err(CertificateError::ApplicationVerificationFailure.into())
        }
    }

    fn verify(
        &self,
        message: &[u8],
        key: &CertificateDer,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let key = SubjectPublicKeyInfoDer::from(key.as_ref());
        verify_tls13_signature_with_raw_key(
            message,
            &key,
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        key: &CertificateDer,
        _: &[CertificateDer],
        _: &ServerName,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.check(key).map(|()| ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        unreachable!("rustls is built without TLS 1.2")
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        key: &CertificateDer,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.verify(message, key, signature)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

impl ClientCertVerifier for Pinned {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        key: &CertificateDer,
        _: &[CertificateDer],
        _: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        self.check(key).map(|()| ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        unreachable!("rustls is built without TLS 1.2")
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        key: &CertificateDer,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.verify(message, key, signature)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

/// An encrypted connection to a peer that has proved its key. Dropping it closes it at once.
pub struct Connection {
    pub peer: PeerId,
    pub address: SocketAddr,
    /// Ends when the connection is lost. A peer that is not read from is slowed down, not lost.
    pub incoming: mpsc::Receiver<Message>,
    pub outbox: Outbox,
    trusted: watch::Sender<bool>,
    task: JoinSet<()>,
}

/// Control messages overtake file contents.
#[derive(Clone)]
pub struct Outbox {
    control: mpsc::UnboundedSender<Message>,
    pub data: mpsc::Sender<Message>,
}

impl Outbox {
    pub fn control(&self, message: Message) {
        // A lost connection is noticed when reading from it.
        let _ = self.control.send(message);
    }
}

impl Connection {
    fn new(stream: TlsStream<Socket>, peer: PeerId, address: SocketAddr) -> Self {
        let (received, incoming) = mpsc::channel(4);
        let (control, control_queue) = mpsc::unbounded_channel();
        let (data, data_queue) = mpsc::channel(4);
        let trusted = watch::Sender::new(false);
        let mut task = JoinSet::new();
        task.spawn(run(
            stream,
            received,
            trusted.subscribe(),
            control_queue,
            data_queue,
        ));
        Self {
            peer,
            address,
            incoming,
            outbox: Outbox { control, data },
            trusted,
            task,
        }
    }

    /// Lets the peer send messages of any size.
    pub fn trust(&self) {
        self.trusted.send_replace(true);
    }

    /// Tells the peer that this is no lost connection, before closing it. While the disk of a paired
    /// peer is slow, it hears this only after everything that was sent before.
    pub async fn close(self) {
        let Self {
            outbox,
            incoming,
            trusted,
            mut task,
            ..
        } = self;
        outbox.control(Message::Bye);
        drop((outbox, incoming));
        let patience = if *trusted.borrow() { FAREWELL } else { SILENCE };
        let _ = timeout(patience, task.join_next()).await;
    }
}

type Socket = BufReader<Pin<Box<TimeoutReader<TcpStream>>>>;

fn socket(stream: TcpStream) -> io::Result<Socket> {
    stream.set_nodelay(true)?;
    let options = SockRef::from(&stream);
    // Without BBR in the kernel, the default stays.
    let _ = options.set_tcp_congestion(b"bbr");
    // Keeps file contents out of the socket's buffer, where control messages could not overtake them.
    options.set_tcp_notsent_lowat(256 << 10)?;
    let mut stream = TimeoutReader::new(stream);
    stream.set_timeout(Some(SILENCE));
    // rustls itself reads 4 KiB at a time.
    Ok(BufReader::with_capacity(256 << 10, Box::pin(stream)))
}

async fn run(
    stream: TlsStream<Socket>,
    received: mpsc::Sender<Message>,
    mut trusted: watch::Receiver<bool>,
    mut control: mpsc::UnboundedReceiver<Message>,
    mut data: mpsc::Receiver<Message>,
) {
    let (mut reader, writer) = tokio::io::split(stream);
    let mut writer = BufWriter::with_capacity(64 << 10, writer);
    let reading = async {
        loop {
            match protocol::read(&mut reader, &mut trusted).await? {
                Message::Heartbeat => {}
                // After `close`, this only waits for the peer to close as well.
                message => drop(received.send(message).await),
            }
        }
    };
    let writing = async {
        loop {
            let mut contents = data.try_recv().ok();
            let mut urgent = control.try_recv().ok();
            if contents.is_none() && urgent.is_none() {
                writer.flush().await?;
                tokio::select! {
                    message = control.recv() => match message {
                        Some(message) => urgent = Some(message),
                        None => break writer.shutdown().await?,
                    },
                    Some(message) = data.recv() => contents = Some(message),
                    () = sleep(HEARTBEAT) => urgent = Some(Message::Heartbeat),
                }
            }
            // Looked at after the contents were taken, so that these never overtake an older message.
            while let Some(message) = urgent.or_else(|| control.try_recv().ok()) {
                protocol::write(&mut writer, &message).await?;
                urgent = None;
            }
            if let Some(message) = contents {
                protocol::write(&mut writer, &message).await?;
            }
        }
        std::future::pending().await
    };
    let _: io::Result<()> = tokio::select! {
        result = reading => result,
        result = writing => result,
    };
}

/// Begins every connection, whichever versions of the protocol the two PCs have.
const GREETING: &[u8] = b"ferry\r\n";

pub enum Failure {
    /// This PC and that one have no version of the protocol in common.
    Incompatible(PeerId),
    Other,
}

impl From<io::Error> for Failure {
    fn from(_: io::Error) -> Self {
        Self::Other
    }
}

/// Both PCs do the same, because both have dialled if their attempts met on the way. Fails if the other PC
/// is not the `expected` one.
pub async fn open(
    identity: &Identity,
    stream: TcpStream,
    expected: Option<PeerId>,
) -> Result<Connection, Failure> {
    let address = stream.peer_addr()?;
    let mut stream = socket(stream)?;
    stream
        .write_all(&[GREETING, &identity.id.0].concat())
        .await?;
    let mut greeting = [0; GREETING.len()];
    stream.read_exact(&mut greeting).await?;
    let mut peer = PeerId([0; 32]);
    stream.read_exact(&mut peer.0).await?;
    if greeting != GREETING || peer == identity.id || expected.is_some_and(|id| id != peer) {
        return Err(io::Error::from(io::ErrorKind::InvalidData).into());
    }
    let stream: io::Result<TlsStream<Socket>> = if identity.id < peer {
        let name = ServerName::from(address.ip());
        let connector = TlsConnector::from(Arc::new(identity.client(peer)));
        connector.connect(name, stream).await.map(Into::into)
    } else {
        let acceptor = TlsAcceptor::from(Arc::new(identity.server(peer)));
        acceptor.accept(stream).await.map(Into::into)
    };
    match stream {
        Ok(stream) => Ok(Connection::new(stream, peer, address)),
        Err(error) if is_incompatible(&error) => Err(Failure::Incompatible(peer)),
        Err(error) => Err(error.into()),
    }
}

fn is_incompatible(error: &io::Error) -> bool {
    let error = error.get_ref().and_then(|error| error.downcast_ref());
    matches!(
        error,
        Some(
            Error::NoApplicationProtocol
                | Error::AlertReceived(AlertDescription::NoApplicationProtocol)
        )
    )
}

/// Opens connections from other PCs, up to `limit` at the same time.
pub async fn listen(
    identity: Arc<Identity>,
    listener: TcpListener,
    limit: usize,
    opened: mpsc::Sender<Opened>,
) {
    let mut opening = Newest::new(limit);
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            // Accepting fails at once while the process has too many open files.
            sleep(HEARTBEAT).await;
            continue;
        };
        opening.spawn(open_and_send(
            identity.clone(),
            stream,
            None,
            opened.clone(),
        ));
    }
}

/// A new connection, or the PC that has no version in common with this one.
pub type Opened = Result<Connection, PeerId>;

/// Returns whether there is a connection.
pub async fn open_and_send(
    identity: Arc<Identity>,
    stream: TcpStream,
    expected: Option<PeerId>,
    opened: mpsc::Sender<Opened>,
) -> bool {
    let result = match timeout(OPENING, open(&identity, stream, expected)).await {
        Ok(Ok(connection)) => Ok(connection),
        Ok(Err(Failure::Incompatible(peer))) => Err(peer),
        _ => return false,
    };
    let connected = result.is_ok();
    let _ = opened.send(result).await;
    connected
}

/// Tasks that wait for a peer. A peer that means it needs only a moment, so the oldest task makes room for
/// a new one.
pub struct Newest {
    tasks: VecDeque<AbortHandle>,
    limit: usize,
}

impl Newest {
    pub fn new(limit: usize) -> Self {
        let tasks = VecDeque::new();
        Self { tasks, limit }
    }

    pub fn spawn<T: Send + 'static>(&mut self, task: impl Future<Output = T> + Send + 'static) {
        self.tasks.retain(|task| !task.is_finished());
        if self.tasks.len() == self.limit
            && let Some(oldest) = self.tasks.pop_front()
        {
            oldest.abort();
        }
        self.tasks.push_back(tokio::spawn(task).abort_handle());
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Read, net, thread};

    use futures_util::future::pending;
    use tokio::task::yield_now;

    use super::*;
    use crate::testing::{OPENINGS, dial, listening, within};

    #[tokio::test]
    async fn pc_that_cannot_prove_its_id_is_refused() {
        let me = Identity::generate();
        // The PC with the lower id is the client.
        for claimed in [PeerId([0; 32]), PeerId([255; 32])] {
            let mut stranger = Arc::into_inner(Identity::generate()).unwrap();
            stranger.id = claimed;
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let me_id = me.id;
            tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let _connection = open(&stranger, stream, Some(me_id)).await;
                pending::<()>().await;
            });

            assert!(within(dial(&me, claimed, address)).await.is_err());
        }
    }

    #[tokio::test]
    async fn idle_connections_make_room_for_new_ones() {
        let (_, address, _opened) = listening().await;
        // While its clock stands still, `listen` closes nothing for its age.
        tokio::time::pause();
        let clients = thread::spawn(move || {
            let connect = |_| net::TcpStream::connect(address).unwrap();
            let clients: Vec<_> = (0..=OPENINGS).map(connect).collect();
            let mut oldest = &clients[0];
            oldest
                .set_read_timeout(Some(Duration::from_secs(60)))
                .unwrap();
            oldest.read_to_end(&mut vec![])
        });

        while !clients.is_finished() {
            yield_now().await;
        }

        clients.join().unwrap().unwrap();
    }
}

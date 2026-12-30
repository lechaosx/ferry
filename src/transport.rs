use std::{collections::VecDeque, io, net::SocketAddr, pin::Pin, sync::Arc, time::Duration};

use aws_lc_rs::{rand::SystemRandom, signature::Ed25519KeyPair};
use futures_util::{StreamExt, stream::FuturesUnordered};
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
        Acceptor, AlwaysResolvesServerRawPublicKeys,
        danger::{ClientCertVerified, ClientCertVerifier},
    },
    sign::CertifiedKey,
};
use socket2::SockRef;
use tokio::{
    io::{AsyncWriteExt, BufReader, BufWriter},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::{AbortHandle, JoinSet},
    time::{sleep, timeout},
};
use tokio_io_timeout::TimeoutReader;
use tokio_rustls::{LazyConfigAcceptor, TlsConnector, TlsStream};

use crate::{
    Reason,
    protocol::{self, Message, PeerId},
};

/// A connection that stays silent for this long is lost.
pub const SILENCE: Duration = Duration::from_secs(2);
const HEARTBEAT: Duration = Duration::from_millis(500);
/// How long a paired peer is given to hear that the session has ended.
pub const FAREWELL: Duration = Duration::from_secs(30);
/// How long a new connection may take until its first message.
const OPENING: Duration = Duration::from_secs(5);
/// How many new connections may wait for their first message. Together with everything else that is
/// open, this stays below the usual limit of 1024 files.
const OPENINGS: usize = 512;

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
}

/// With raw public keys, rustls passes the key in place of a certificate.
fn fingerprint(key: &CertificateDer) -> PeerId {
    PeerId(blake3::hash(key).into())
}

/// Accepts a peer that proves its key, and only the expected one if there is any.
#[derive(Debug)]
struct Pinned {
    expected: Option<PeerId>,
    provider: Arc<CryptoProvider>,
}

impl Pinned {
    fn check(&self, key: &CertificateDer) -> Result<(), Error> {
        if self.expected.is_none_or(|peer| peer == fingerprint(key)) {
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
    fn new(stream: TlsStream<Socket>, address: SocketAddr) -> Self {
        let key = &stream
            .get_ref()
            .1
            .peer_certificates()
            .expect("both sides must present a key")[0];
        let peer = fingerprint(key);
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

/// Tries all addresses at once and keeps the first connection. Fails with `Unreachable` or
/// `Incompatible`.
pub async fn dial(
    identity: &Identity,
    peer: PeerId,
    addresses: &[SocketAddr],
) -> Result<Connection, Reason> {
    let attempts = addresses
        .iter()
        .map(|address| connect(identity, peer, *address));
    let mut attempts = attempts.collect::<FuturesUnordered<_>>();
    let mut reason = Reason::Unreachable;
    while let Some(attempt) = attempts.next().await {
        match attempt {
            Ok(connection) => return Ok(connection),
            Err(error) if is_incompatible(&error) => reason = Reason::Incompatible,
            Err(_) => {}
        }
    }
    Err(reason)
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

async fn connect(identity: &Identity, peer: PeerId, address: SocketAddr) -> io::Result<Connection> {
    let mut config = ClientConfig::builder_with_provider(identity.provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Pinned {
            expected: Some(peer),
            provider: identity.provider.clone(),
        }))
        .with_client_cert_resolver(Arc::new(AlwaysResolvesClientRawPublicKeys::new(
            identity.key.clone(),
        )));
    config.alpn_protocols = identity.versions.clone();
    let stream = socket(timeout(SILENCE, TcpStream::connect(address)).await??)?;
    let name = ServerName::from(address.ip());
    let stream = TlsConnector::from(Arc::new(config))
        .connect(name, stream)
        .await?;
    Ok(Connection::new(stream.into(), address))
}

/// A connection from another PC, with its first message.
pub struct Arrival {
    pub connection: Connection,
    pub opening: Message,
}

/// Also passes on that a PC without a common version has tried to connect.
pub async fn listen(
    identity: Arc<Identity>,
    listener: TcpListener,
    arrivals: mpsc::Sender<Result<Arrival, Reason>>,
) {
    let mut config = ServerConfig::builder_with_provider(identity.provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .expect("the provider supports TLS 1.3")
        .with_client_cert_verifier(Arc::new(Pinned {
            expected: None,
            provider: identity.provider.clone(),
        }))
        .with_cert_resolver(Arc::new(AlwaysResolvesServerRawPublicKeys::new(
            identity.key.clone(),
        )));
    config.send_tls13_tickets = 0;
    config.alpn_protocols = identity.versions.clone();
    let config = Arc::new(config);
    let mut opening = VecDeque::<AbortHandle>::new();
    loop {
        let Ok((stream, address)) = listener.accept().await else {
            // Accepting fails at once while the process has too many open files.
            sleep(HEARTBEAT).await;
            continue;
        };
        opening.retain(|task| !task.is_finished());
        // A peer that means it needs only a moment, so the oldest is the least likely to be one.
        if opening.len() == OPENINGS
            && let Some(oldest) = opening.pop_front()
        {
            oldest.abort();
        }
        let (config, arrivals) = (config.clone(), arrivals.clone());
        let arriving = async move {
            let hello = LazyConfigAcceptor::new(Acceptor::default(), socket(stream)?).await?;
            // Other programs may also try to connect, for example a browser.
            let is_ferry = hello.client_hello().alpn().is_some_and(|mut protocols| {
                protocols.any(|protocol| protocol.starts_with(b"ferry/"))
            });
            let stream = match hello.into_stream(config).await {
                Err(error) if is_ferry && is_incompatible(&error) => {
                    let _ = arrivals.send(Err(Reason::Incompatible)).await;
                    return Err(error);
                }
                stream => stream?,
            };
            let mut connection = Connection::new(stream.into(), address);
            if let Some(opening) = connection.incoming.recv().await {
                let arrival = Arrival {
                    connection,
                    opening,
                };
                let _ = arrivals.send(Ok(arrival)).await;
            }
            io::Result::Ok(())
        };
        opening.push_back(tokio::spawn(timeout(OPENING, arriving)).abort_handle());
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Read, net, thread};

    use tokio::task::yield_now;

    use super::*;
    use crate::testing::{listening, within};

    #[tokio::test]
    async fn idle_connections_make_room_for_new_ones() {
        allow_open_files();
        let (_, address, _arrivals) = listening().await;
        // While its clock stands still, `listen` closes nothing for its age.
        tokio::time::pause();
        let clients = thread::spawn(move || {
            let connect = |_| net::TcpStream::connect(address).unwrap();
            let clients: Vec<_> = (0..=OPENINGS).map(connect).collect();
            let mut oldest = &clients[0];
            oldest
                .set_read_timeout(Some(Duration::from_secs(60)))
                .unwrap();
            oldest.read(&mut [0])
        });

        while !clients.is_finished() {
            yield_now().await;
        }

        assert_eq!(clients.join().unwrap().unwrap(), 0);
    }

    #[tokio::test]
    async fn peer_that_only_stays_connected_is_dropped() {
        let (them, address, _arrivals) = listening().await;
        let mut connection = dial(&Identity::generate(), them.id, &[address])
            .await
            .unwrap();

        assert!(within(connection.incoming.recv()).await.is_none());
    }

    /// Here, both ends of the connections count against the limit.
    fn allow_open_files() {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: both only access `limit`.
        unsafe {
            libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit);
            limit.rlim_cur = limit.rlim_max;
            libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
        }
    }
}

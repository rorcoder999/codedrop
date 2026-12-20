//! Sending files to a nearby device: `prepare-upload`, then the uploads.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures_util::Stream;
use reqwest::{header, Client, ClientBuilder, Response, StatusCode};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use serde::de::DeserializeOwned;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use tokio::io::AsyncReadExt;
use tokio::task::JoinSet;
use tokio::time::{sleep_until, Instant};
use tokio_util::sync::CancellationToken;

use super::cert::Identity;
use super::model::{DeviceInfo, LsFile, LsMetadata, PrepareUploadRequest, PrepareUploadResponse};
use super::{lock, tls_provider, Peer, Progress, API, STALL};
use crate::events::{Event, EventTx};
use crate::receive::MAX_IN_FLIGHT;
use crate::send::{CHANGED, LINGER};
use crate::session::blocking;
use crate::wire::{FileEntry, Outgoing};

const CONNECT_WAIT: Duration = Duration::from_secs(5);
/// A person has to answer `prepare-upload`: the other side gives them 300 s.
const ANSWER_WAIT: Duration = Duration::from_secs(310);
/// Connections unused for this long aren't used again.
const IDLE: Duration = Duration::from_secs(10);
/// Largest answer to `prepare-upload`.
const MAX_ANSWER: usize = 16 * 1024 * 1024;
/// Largest answer to `register`.
const MAX_INFO: usize = 64 * 1024;
/// Files are read and sent in pieces of this size. Small, because a piece
/// handed over is how we notice that the other side still takes data.
const PIECE: u64 = 256 * 1024;

/// Why sending to a nearby device failed. `Display` is the text for the user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NearbyError {
    Declined,
    /// They accepted, but ended the transfer before it was done.
    Stopped,
    Busy,
    PinRequired,
    TooManyRequests,
    /// Any other HTTP status.
    Rejected(u16),
    /// The device couldn't be reached, went away or made no sense.
    Network(String),
    /// The selected files can't be read.
    Files(String),
    /// The selection has no file in it.
    NothingToSend,
    /// We cancelled.
    Cancelled,
}

impl std::fmt::Display for NearbyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NearbyError::Declined => f.write_str("They declined."),
            NearbyError::Stopped => f.write_str("They stopped the transfer."),
            NearbyError::Busy => f.write_str("They're busy with another transfer."),
            NearbyError::PinRequired => {
                f.write_str("Their LocalSend asks for a PIN. Turn it off there and try again.")
            }
            NearbyError::TooManyRequests => f.write_str(
                "Their device is getting too many requests. Wait a minute and try again.",
            ),
            NearbyError::Rejected(code) => {
                write!(f, "Their device refused the files (error {code}).")
            }
            NearbyError::Network(e) => write!(f, "Connection problem: {e}."),
            NearbyError::Files(e) => write!(f, "File problem: {e}."),
            NearbyError::NothingToSend => f.write_str("There are no files to send."),
            NearbyError::Cancelled => f.write_str("Cancelled."),
        }
    }
}

impl std::error::Error for NearbyError {}

fn refused(status: StatusCode) -> NearbyError {
    match status {
        StatusCode::FORBIDDEN => NearbyError::Declined,
        StatusCode::CONFLICT => NearbyError::Busy,
        StatusCode::UNAUTHORIZED => NearbyError::PinRequired,
        StatusCode::TOO_MANY_REQUESTS => NearbyError::TooManyRequests,
        other => NearbyError::Rejected(other.as_u16()),
    }
}

fn network(e: &str) -> NearbyError {
    NearbyError::Network(e.into())
}

/// Never quotes the URL: it can hold the session's id and tokens.
fn lost(e: reqwest::Error) -> NearbyError {
    network(if e.is_timeout() {
        "the other device didn't answer"
    } else if e.is_connect() {
        "couldn't connect to the other device"
    } else {
        "the connection was lost"
    })
}

/// LocalSend can't carry empty folders: moves them to the list of things that
/// won't be sent. `send_to` ignores both lists.
pub fn skip_empty_dirs(out: &mut Outgoing) {
    out.offer.skipped.append(&mut out.offer.empty_dirs);
}

/// Offers the files to `peer` and sends those it wants, up to 4 at a time.
///
/// `events` gets `Nearby`, `Progress`, `FileFinished` / `FileFailed` per file
/// and, if it returns `Ok`, `Finished`. A file that changed, or that the other
/// side couldn't save, fails alone. Cancelling returns `Err(Cancelled)`.
pub async fn send_to(
    peer: &Peer,
    me: &DeviceInfo,
    out: &Outgoing,
    events: &EventTx,
    cancel: &CancellationToken,
) -> Result<(), NearbyError> {
    send_to_with_identity(peer, me, None, out, events, cancel).await
}

/// Like [`send_to`], presenting `identity` as a TLS client certificate (required
/// by newer official LocalSend versions).
pub async fn send_to_with_identity(
    peer: &Peer,
    me: &DeviceInfo,
    identity: Option<&Identity>,
    out: &Outgoing,
    events: &EventTx,
    cancel: &CancellationToken,
) -> Result<(), NearbyError> {
    let _ = events.send(Event::Nearby);
    let http = http_with_identity(identity)
        .build()
        .map_err(|_| network("couldn't set up the connection"))?;
    let base = base_url(SocketAddr::new(peer.ip, peer.port), peer.info.protocol.as_deref());
    let answer = if out.offer.files.is_empty() {
        None
    } else {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(NearbyError::Cancelled),
            r = prepare(&http, &base, me, out) => r?,
        }
    };
    let Some(answer) = answer else {
        let _ = events.send(Event::Finished);
        return Ok(());
    };

    let stop = http
        .post(format!("{base}/cancel"))
        .query(&[("sessionId", &answer.session_id)])
        .timeout(LINGER);
    let sent = tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(NearbyError::Cancelled),
        r = send_files(http, base, answer, out, events) => r,
    };
    // Unless the other side ended it or has everything, say that no more comes.
    if !matches!(sent, Ok(true) | Err(NearbyError::Stopped)) {
        let _ = stop.send().await;
    }
    sent?;
    let _ = events.send(Event::Finished);
    Ok(())
}

/// `protocol` is what the device says it speaks: https unless it says http.
fn base_url(addr: SocketAddr, protocol: Option<&str>) -> String {
    let plain = protocol.is_some_and(|p| p.eq_ignore_ascii_case("http"));
    let scheme = if plain { "http" } else { "https" };
    // `SocketAddr` puts an IPv6 address in brackets.
    format!("{scheme}://{addr}{API}")
}

/// Tells the device at `addr` about us and returns who it is. Takes at most
/// `wait`.
pub(super) async fn register(
    http: &Client,
    addr: SocketAddr,
    protocol: Option<&str>,
    me: &DeviceInfo,
    wait: Duration,
) -> Result<Peer, NearbyError> {
    let answer = http
        .post(format!("{}/register", base_url(addr, protocol)))
        .header(header::CONTENT_TYPE, "application/json")
        .timeout(wait)
        .body(serde_json::to_vec(me).expect("our JSON types serialise"))
        .send()
        .await
        .map_err(lost)?;
    if answer.status() != StatusCode::OK {
        return Err(refused(answer.status()));
    }
    let mut info: DeviceInfo = read_json(answer, MAX_INFO).await?;
    // LocalSend leaves these out here. What just worked is right anyway.
    info.port = Some(addr.port());
    info.protocol = Some(protocol.unwrap_or("https").into());
    Ok(Peer::seen(info, addr.ip()))
}

/// Reads an answer's JSON body of at most `limit` bytes.
async fn read_json<T: DeserializeOwned>(
    mut answer: Response,
    limit: usize,
) -> Result<T, NearbyError> {
    let senseless = || network("the other device gave an unexpected answer");
    let mut body = Vec::new();
    while let Some(piece) = answer.chunk().await.map_err(lost)? {
        if piece.len() > limit - body.len() {
            return Err(senseless());
        }
        body.extend_from_slice(&piece);
    }
    serde_json::from_slice(&body).map_err(|_| senseless())
}

/// For the local network only: no proxy, no redirects, any certificate.
pub(super) fn http() -> ClientBuilder {
    http_with_identity(None)
}

/// Same as [`http`], optionally presenting our self-signed TLS client certificate
/// (required by official LocalSend v2.1+ servers).
pub(super) fn http_with_identity(identity: Option<&Identity>) -> ClientBuilder {
    let provider = tls_provider();
    let base = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .expect("ring supports TLS 1.2 and 1.3")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AnyCertificate(provider)));
    let mut tls = match identity {
        Some(id) => base
            .with_client_auth_cert(
                vec![CertificateDer::from(id.cert_der.clone())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(id.key_der.clone())),
            )
            .expect("self-signed identity is valid"),
        None => base.with_no_client_auth(),
    };
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    // Not `danger_accept_invalid_certs`: that uses the process's provider.
    Client::builder()
        .tls_backend_preconfigured(tls)
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(CONNECT_WAIT)
        .pool_idle_timeout(IDLE)
}

/// Our HTTP client, for tests that talk to a server directly.
#[cfg(feature = "testing")]
pub fn test_http() -> ClientBuilder {
    http()
}

/// LocalSend's trust model: certificates are self-signed and not checked. The
/// receiving person is the one who decides.
#[derive(Debug)]
struct AnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// Offers the files and waits for the answer. `None`: nothing needs sending.
async fn prepare(
    http: &Client,
    base: &str,
    me: &DeviceInfo,
    out: &Outgoing,
) -> Result<Option<PrepareUploadResponse>, NearbyError> {
    let (sources, entries) = (out.sources.clone(), out.offer.files.clone());
    let files = blocking(move || describe(&sources, &entries)).await;
    let body = serde_json::to_vec(&PrepareUploadRequest { info: me.clone(), files })
        .expect("our JSON types serialise");
    let answer = http
        .post(format!("{base}/prepare-upload"))
        .header(header::CONTENT_TYPE, "application/json")
        .timeout(ANSWER_WAIT)
        .body(body)
        .send()
        .await
        .map_err(lost)?;
    match answer.status() {
        StatusCode::OK => read_json(answer, MAX_ANSWER).await.map(Some),
        StatusCode::NO_CONTENT => Ok(None),
        other => Err(refused(other)),
    }
}

/// The files as LocalSend lists them, with their position as id.
fn describe(sources: &[PathBuf], entries: &[FileEntry]) -> BTreeMap<String, LsFile> {
    let describe = |(i, (src, entry)): (usize, (&PathBuf, &FileEntry))| {
        let modified = std::fs::metadata(src)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| OffsetDateTime::from(t).format(&Rfc3339).ok());
        let file = LsFile {
            id: i.to_string(),
            file_name: entry.path.clone(),
            size: entry.size,
            file_type: mime_guess::from_path(&entry.path).first_or_octet_stream().to_string(),
            sha256: None,
            preview: None,
            metadata: modified.map(|m| LsMetadata { modified: Some(m), accessed: None }),
        };
        (file.id.clone(), file)
    };
    sources.iter().zip(entries).enumerate().map(describe).collect()
}

/// What the uploads of one transfer share.
struct Transfer {
    http: Client,
    base: String,
    session_id: String,
    progress: Progress,
}

/// One file the other side wants.
struct Wanted {
    id: String,
    token: String,
    source: PathBuf,
    entry: FileEntry,
}

/// Uploads every file the answer has a token for. `Ok(true)`: all arrived.
async fn send_files(
    http: Client,
    base: String,
    mut answer: PrepareUploadResponse,
    out: &Outgoing,
    events: &EventTx,
) -> Result<bool, NearbyError> {
    let mut wanted = VecDeque::new();
    for (i, (source, entry)) in out.sources.iter().zip(&out.offer.files).enumerate() {
        let id = i.to_string();
        if let Some(token) = answer.files.remove(&id) {
            let (source, entry) = (source.clone(), entry.clone());
            wanted.push_back(Wanted { id, token, source, entry });
        }
    }
    let total = wanted.iter().map(|w| w.entry.size).sum();
    let transfer = Arc::new(Transfer {
        http,
        base,
        session_id: answer.session_id,
        progress: Progress::new(events.clone(), total),
    });
    let mut all = true;
    let mut running = JoinSet::new(); // aborts the rest when dropped
    loop {
        while running.len() < MAX_IN_FLIGHT {
            let Some(file) = wanted.pop_front() else { break };
            running.spawn(upload(transfer.clone(), file));
        }
        match running.join_next().await {
            Some(Ok(arrived)) => all &= arrived?,
            Some(Err(e)) => std::panic::resume_unwind(e.into_panic()),
            None => break,
        }
    }
    transfer.progress.emit(true);
    Ok(all)
}

/// Sends one file and reports how it went. `Ok(false)`: only this file failed.
async fn upload(transfer: Arc<Transfer>, file: Wanted) -> Result<bool, NearbyError> {
    let path = file.entry.path.clone();
    let event = match upload_file(&transfer, file).await? {
        Ok(()) => Event::FileFinished { path },
        Err(reason) => Event::FileFailed { path, reason },
    };
    let arrived = matches!(event, Event::FileFinished { .. });
    let _ = transfer.progress.events.send(event);
    Ok(arrived)
}

/// The inner error is why this file alone failed.
async fn upload_file(
    transfer: &Arc<Transfer>,
    file: Wanted,
) -> Result<Result<(), String>, NearbyError> {
    let size = file.entry.size;
    let source = match tokio::fs::File::open(&file.source).await {
        Ok(f) if unchanged(&f, size).await => f,
        _ => return Ok(Err(CHANGED.into())),
    };
    let feed = Arc::new(Feed {
        transfer: transfer.clone(),
        size,
        state: Mutex::new(FeedState { sent: 0, last: Instant::now() }),
        changed: OnceLock::new(),
    });
    let request = transfer
        .http
        .post(format!("{}/upload", transfer.base))
        .query(&[
            ("sessionId", &transfer.session_id),
            ("fileId", &file.id),
            ("token", &file.token),
        ])
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, size)
        .body(reqwest::Body::wrap_stream(pieces(source, feed.clone())))
        .send();
    let answer = tokio::select! {
        r = request => r,
        _ = feed.stalled() => return Err(network("the other device stopped responding")),
    };
    let problem = match answer {
        _ if feed.changed.get().is_some() => CHANGED.to_string(),
        Ok(r) if r.status().is_success() => return Ok(Ok(())),
        // They accepted these files, so this isn't a "no" to the offer.
        Ok(r) if r.status() == StatusCode::FORBIDDEN => return Err(NearbyError::Stopped),
        Ok(r) => match refused(r.status()) {
            NearbyError::Rejected(code) => format!("their device couldn't save it (error {code})"),
            over => return Err(over),
        },
        Err(e) => return Err(lost(e)),
    };
    transfer.progress.undo(lock(&feed.state).sent);
    Ok(Err(problem))
}

/// Whether the open file still has the size we announced.
async fn unchanged(file: &tokio::fs::File, size: u64) -> bool {
    file.metadata().await.is_ok_and(|m| m.len() == size)
}

/// Follows one upload's body while the HTTP client takes it piece by piece.
struct Feed {
    transfer: Arc<Transfer>,
    size: u64,
    state: Mutex<FeedState>,
    /// Set when the file turned out not to be what we announced.
    changed: OnceLock<()>,
}

struct FeedState {
    sent: u64,
    /// When the client last took a piece.
    last: Instant,
}

impl Feed {
    fn took(&self, n: u64) {
        {
            let mut state = lock(&self.state);
            state.sent += n;
            state.last = Instant::now();
        }
        self.transfer.progress.add(n);
    }

    /// Returns once nothing has moved for `STALL`.
    async fn stalled(&self) {
        loop {
            let until = lock(&self.state).last + STALL;
            if until <= Instant::now() {
                return;
            }
            sleep_until(until).await;
        }
    }
}

/// The file's content. If it no longer matches the announced size, the stream
/// fails before the last piece, so the other side never has a complete file.
fn pieces(
    file: tokio::fs::File,
    feed: Arc<Feed>,
) -> impl Stream<Item = io::Result<Vec<u8>>> + Send + 'static {
    futures_util::stream::unfold(file, move |mut file| {
        let feed = feed.clone();
        async move {
            let left = feed.size - lock(&feed.state).sent;
            if left == 0 {
                return None;
            }
            let mut piece = Vec::with_capacity(left.min(PIECE) as usize);
            let read = (&mut file).take(left.min(PIECE)).read_to_end(&mut piece).await;
            let n = piece.len() as u64;
            let last = n == left;
            if read.is_err() || n == 0 || (last && !unchanged(&file, feed.size).await) {
                let _ = feed.changed.set(());
                return Some((Err(io::Error::other(CHANGED)), file));
            }
            feed.took(n);
            Some((Ok(piece), file))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_urls() {
        let url = |ip: &str, protocol: Option<&str>| {
            base_url(SocketAddr::new(ip.parse().unwrap(), 53317), protocol)
        };
        assert_eq!(url("10.0.0.7", None), "https://10.0.0.7:53317/api/localsend/v2");
        assert_eq!(url("10.0.0.7", Some("http")), "http://10.0.0.7:53317/api/localsend/v2");
        assert_eq!(url("10.0.0.7", Some("odd")), "https://10.0.0.7:53317/api/localsend/v2");
        assert_eq!(url("fe80::1", Some("https")), "https://[fe80::1]:53317/api/localsend/v2");
    }
}

//! A whole code-mode transfer: pairing through the matching server, then the
//! transfer over a direct connection, with reconnects and cancellation.
//!
//! Pairing: both sides run the PAKE handshake over the matching server, swap
//! sealed hellos (the sender's address, the receiver's id) and free the slot.
//! A code is good for one attempt: whatever goes wrong after the other side
//! joined, the slot is freed and the secret is never used again.
//!
//! Transfer: the receiver dials, the sender accepts only that receiver. When a
//! connection is lost, the receiver redials and the sender waits for it, for up
//! to ten minutes. A side that ends for good says why in the close code (see
//! [`End`]), so the other one doesn't wait for nothing.

use std::collections::HashSet;
use std::convert::Infallible;
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use base64::{engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD}, Engine};
use chacha20poly1305::{aead::Aead, ChaCha20Poly1305, KeyInit, Nonce};
use hkdf::Hkdf;
use rand::{rngs::OsRng, Rng, RngCore};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use tokio::time::{sleep, sleep_until, timeout, timeout_at, Instant};
use tokio_util::sync::CancellationToken;

use crate::code::Code;
use crate::events::{Event, EventTx};
use crate::net::{self, Connection, End, Net, NetError, PeerAddr, PeerId, RelayChoice};
use crate::pake::{Channel, Handshake, Side};
use crate::receive::{self, Ctl, Plan};
use crate::rendezvous::{Rendezvous, RvError};
use crate::scan::scan;
use crate::send::{self, SendOutcome, TransferError};
use crate::wire::{
    decode_hello, encode_hello, Offer, Outgoing, ReceiverHello, SenderHello, WireError,
};

/// Longest a handshake or hello step may take.
const STEP_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest we wait for the matching server to take our `release`.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(3);
/// How often a kept code is renewed (it expires after 600 s).
const KEEP_EVERY: Duration = Duration::from_secs(540);
/// Wait after a failed renewal.
const KEEP_RETRY: Duration = Duration::from_secs(10);
/// The server drops a slot this long after it was allocated, kept or not.
const KEEP_MAX: Duration = Duration::from_secs(86_400);
/// Longest one attempt to connect may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest silence from the sender while we wait for its offer.
const OFFER_STALL: Duration = Duration::from_secs(30);
/// How long the sender waits for the receiver's first connection.
const FIRST_CONNECT: Duration = Duration::from_secs(60);
/// How long a lost connection may take to come back.
const RECONNECT_WINDOW: Duration = Duration::from_secs(600);
/// Waits before each reconnect attempt; the last one repeats.
const BACKOFF_SECS: [u64; 5] = [1, 2, 4, 8, 15];
/// How often we check whether the connection changed its path.
const PATH_POLL: Duration = Duration::from_secs(1);
/// Longest we wait for the network side to shut down.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer device names are cut: a hello must fit the server's 4 KB frames.
const MAX_NAME_CHARS: usize = 64;

#[derive(Debug, Clone)]
pub struct Config {
    /// The matching server's WebSocket URL.
    pub server_url: String,
    /// Our name as the other side sees it.
    pub device_name: String,
    pub relay: RelayChoice,
    /// The share link without its `#<digits>`.
    pub link_base: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionError {
    /// The two sides used different codes; the code is burned. `Display` gives
    /// the receiver's text: use [`SessionError::message`] on the sender side.
    WrongCode,
    CodeNotFound,
    CodeInUse,
    Expired,
    RateLimited,
    VersionMismatch,
    Declined,
    NoSpace { need: u64, have: u64 },
    Cancelled,
    /// The matching server or the other device couldn't be reached, or the
    /// other device misbehaved.
    Network(String),
    /// Reading or saving files on this device failed.
    Io(String),
}

impl SessionError {
    /// What to tell the user on this side of the transfer.
    pub fn message(&self, side: Side) -> String {
        match (self, side) {
            (SessionError::WrongCode, Side::Sender) => {
                "Someone entered a wrong code. Code cancelled.".into()
            }
            _ => self.to_string(),
        }
    }
}

impl fmt::Display for SessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SessionError::WrongCode => f.write_str("Wrong code. Ask the sender for a new one."),
            SessionError::CodeNotFound => {
                f.write_str("No one is sending with that code. Check it and try again.")
            }
            SessionError::CodeInUse => f.write_str("Someone is already using that code."),
            SessionError::Expired => {
                f.write_str("The code has expired. Start again with a new one.")
            }
            SessionError::RateLimited => {
                f.write_str("Too many tries. Wait a minute and try again.")
            }
            SessionError::VersionMismatch => {
                f.write_str("Ask the other person to update CodeDrop.")
            }
            SessionError::Declined => f.write_str("The other person declined the files."),
            SessionError::NoSpace { need, have } => write!(
                f,
                "Not enough space. The files need {}, but only {} is free.",
                human(*need),
                human(*have)
            ),
            SessionError::Cancelled => f.write_str("Cancelled."),
            SessionError::Network(e) => write!(f, "Connection problem: {e}."),
            SessionError::Io(e) => write!(f, "File problem: {e}."),
        }
    }
}

impl std::error::Error for SessionError {}

/// `1536` → `1.5 KB`.
pub(crate) fn human(bytes: u64) -> String {
    const UNITS: [&str; 6] = ["KB", "MB", "GB", "TB", "PB", "EB"];
    if bytes < 1024 {
        return format!("{bytes} bytes");
    }
    let mut n = bytes as f64 / 1024.0;
    let mut unit = 0;
    while n >= 1024.0 {
        n /= 1024.0;
        unit += 1;
    }
    format!("{n:.1} {}", UNITS[unit])
}

fn network(e: &str) -> SessionError {
    SessionError::Network(e.into())
}

impl From<RvError> for SessionError {
    fn from(e: RvError) -> Self {
        match e {
            RvError::NotFound => SessionError::CodeNotFound,
            RvError::Taken | RvError::Busy => SessionError::CodeInUse,
            RvError::Expired => SessionError::Expired,
            RvError::RateLimited => SessionError::RateLimited,
            RvError::PeerLeft => network("the other device left"),
            RvError::Network(e) => SessionError::Network(e),
            // The details can quote server frames, which hold the slot and its token.
            RvError::TooBig | RvError::BadToken | RvError::Protocol(_) => {
                network("unexpected answer from the matching server")
            }
        }
    }
}

impl From<NetError> for SessionError {
    fn from(e: NetError) -> Self {
        SessionError::Network(e.0)
    }
}

impl From<TransferError> for SessionError {
    fn from(e: TransferError) -> Self {
        match e {
            TransferError::Cancelled => SessionError::Cancelled,
            TransferError::Declined => SessionError::Declined,
            TransferError::NoSpace { need, have } => SessionError::NoSpace { need, have },
            TransferError::Io(e) => SessionError::Io(e),
            TransferError::Path(_) => {
                SessionError::Io("the sender offered a file name that can't be saved".into())
            }
            TransferError::Disconnected | TransferError::Wire(_) | TransferError::Protocol(_) => {
                SessionError::Network(e.to_string())
            }
        }
    }
}

// ---------------------------------------------------------------- sending ---

/// A running send. Dropping it without [`join`](SendHandle::join) cancels the
/// send, and so does dropping the future that `join` returned.
pub struct SendHandle {
    cancel: CancellationToken,
    keep: Arc<Notify>,
    task: Option<JoinHandle<Result<SendOutcome, SessionError>>>,
}

impl SendHandle {
    /// Keeps the code alive past its ten minutes, for up to 24 hours, while no
    /// receiver has joined. Can be called at any time.
    pub fn keep_waiting(&self) {
        self.keep.notify_one();
    }

    /// Returns a handle that triggers [`keep_waiting`](SendHandle::keep_waiting)
    /// while [`join`](SendHandle::join) is being awaited.
    pub fn keeper(&self) -> Arc<Notify> {
        self.keep.clone()
    }

    /// Stops the send, whatever it is doing. `join` then returns
    /// `Ok(SendOutcome::Cancelled)`: at once if the other device can be
    /// reached, otherwise after the few seconds spent trying to tell it.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Cancels this send like [`cancel`](SendHandle::cancel), but can be cloned
    /// and used while `join`, which takes the handle, is being awaited.
    pub fn canceller(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Waits for the end of the send. A cancelled send, by either side and in
    /// any phase, gives `Ok(SendOutcome::Cancelled)`, never
    /// `Err(SessionError::Cancelled)`.
    pub async fn join(mut self) -> Result<SendOutcome, SessionError> {
        let task = self.task.as_mut().expect("only join takes the task");
        match task.await {
            Ok(r) => r,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(_) => Ok(SendOutcome::Cancelled), // the runtime is shutting down
        }
    }
}

impl Drop for SendHandle {
    fn drop(&mut self) {
        self.cancel.cancel(); // no effect on a send that has ended
    }
}

/// Default public open-source ntfy server (Apache-2.0, zero account, self-hostable)
/// used ONLY to exchange the ~150-byte encrypted iroh P2P address for 8-digit codes.
/// File data NEVER touches ntfy — all transfers run directly P2P over iroh QUIC.
pub const DEFAULT_NTFY_URL: &str = "https://ntfy.sh";

/// Prefix for legacy/offline zero-server direct P2P share codes (`CD1-...`).
pub const DIRECT_PREFIX: &str = "CD1-";

/// Returns `true` if `input` is a zero-server direct P2P share code (`CD1-...`).
pub fn is_direct_code(input: &str) -> bool {
    extract_direct_token(input).is_some()
}

/// Normalizes an 8-digit numeric code (accepts spaces, dashes, or links with `#`/`code=`).
pub fn parse_8digit(input: &str) -> Option<String> {
    let trimmed = input.trim();
    let candidate = trimmed
        .rsplit_once('#')
        .map(|(_, f)| f)
        .or_else(|| trimmed.rsplit_once("code=").map(|(_, c)| c))
        .unwrap_or(trimmed);
    let digits: String = candidate
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '-')
        .collect();
    if digits.len() == 8 && digits.bytes().all(|b| b.is_ascii_digit()) {
        Some(digits)
    } else {
        None
    }
}

fn generate_8digit() -> String {
    let n: u32 = OsRng.gen_range(0..100_000_000);
    format!("{n:08}")
}

fn format_8digit(digits: &str) -> String {
    if digits.len() == 8 {
        format!("{} {}", &digits[..4], &digits[4..])
    } else {
        digits.to_string()
    }
}

fn ntfy_topic_and_key(digits: &str) -> (String, [u8; 32]) {
    let mut h = Sha256::new();
    h.update(b"codedrop-ntfy-topic-v1:");
    h.update(digits.as_bytes());
    let digest = h.finalize();
    let hex: String = digest[..12].iter().map(|b| format!("{b:02x}")).collect();
    let topic = format!("cd1-{hex}");

    let hk = Hkdf::<Sha256>::new(Some(b"codedrop-ntfy-enc-v1"), digits.as_bytes());
    let mut key = [0u8; 32];
    hk.expand(b"sender-hello", &mut key).expect("32-byte key");
    (topic, key)
}

fn seal_hello(key: &[u8; 32], hello: &SenderHello) -> String {
    let cipher = ChaCha20Poly1305::new(key.into());
    let mut nonce_bytes = [0u8; 12];
    OsRng.fill_bytes(&mut nonce_bytes);
    let plain = encode_hello(hello);
    let ct = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), plain.as_slice())
        .expect("encryption succeeds");
    let mut out = Vec::with_capacity(12 + ct.len());
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&ct);
    STANDARD.encode(out)
}

fn open_hello(key: &[u8; 32], b64: &str) -> Result<SenderHello, SessionError> {
    let raw = STANDARD.decode(b64.trim()).map_err(|_| SessionError::WrongCode)?;
    if raw.len() < 12 + 16 {
        return Err(SessionError::WrongCode);
    }
    let cipher = ChaCha20Poly1305::new(key.into());
    let plain = cipher
        .decrypt(Nonce::from_slice(&raw[..12]), &raw[12..])
        .map_err(|_| SessionError::WrongCode)?;
    decode_hello(&plain).map_err(|e| match e {
        WireError::Version(_) => SessionError::VersionMismatch,
        _ => SessionError::WrongCode,
    })
}

#[allow(deprecated)]
fn ntfy_http_client() -> Result<reqwest::Client, SessionError> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| network(&format!("TLS error: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .timeout(Duration::from_secs(12))
        .build()
        .map_err(|e| network(&format!("HTTP client error: {e}")))
}

async fn ntfy_publish(base: &str, topic: &str, body: &str) -> Result<(), SessionError> {
    let url = format!("{}/{}", base.trim_end_matches('/'), topic);
    let resp = ntfy_http_client()?
        .post(&url)
        .header("X-Cache", "yes")
        .body(body.to_string())
        .send()
        .await
        .map_err(|e| network(&format!("could not publish code: {e}")))?;
    if !resp.status().is_success() {
        return Err(network(&format!("code publish failed (HTTP {})", resp.status())));
    }
    Ok(())
}

async fn ntfy_fetch_latest(base: &str, topic: &str) -> Result<Option<String>, SessionError> {
    let url = format!(
        "{}/{}/json?poll=1&since=15m",
        base.trim_end_matches('/'),
        topic
    );
    let resp = ntfy_http_client()?
        .get(&url)
        .send()
        .await
        .map_err(|e| network(&format!("could not look up code: {e}")))?;
    if !resp.status().is_success() {
        return Err(network(&format!("code lookup failed (HTTP {})", resp.status())));
    }
    let text = resp
        .text()
        .await
        .map_err(|e| network(&format!("could not read lookup response: {e}")))?;
    let mut latest: Option<String> = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
            if v["event"].as_str() == Some("message") {
                if let Some(msg) = v["message"].as_str() {
                    latest = Some(msg.to_string());
                }
            }
        }
    }
    Ok(latest)
}

/// Zero-setup 8-digit numeric P2P send: publishes ONLY a ~150-byte encrypted
/// `iroh` address to an open-source `ntfy` server (`https://ntfy.sh` by default)
/// and transfers all files directly P2P over `iroh` QUIC at full speed.
pub fn start_send_8digit(
    cfg: Config,
    selection: Vec<PathBuf>,
    multi: bool,
    events: EventTx,
) -> SendHandle {
    let cancel = CancellationToken::new();
    let keep = Arc::new(Notify::new());
    let sender = Sender {
        cfg,
        events,
        cancel: cancel.clone(),
        keep: keep.clone(),
        version: hello_version(),
    };
    let task = tokio::spawn(sender.run_8digit(selection, multi));
    SendHandle { cancel, keep, task: Some(task) }
}

/// Receives from a zero-setup 8-digit numeric P2P code via open-source `ntfy` + `iroh` QUIC.
pub async fn receive_8digit(cfg: &Config, input: &str) -> Result<IncomingOffer, SessionError> {
    let digits = parse_8digit(input).ok_or(SessionError::WrongCode)?;
    let (topic, key) = ntfy_topic_and_key(&digits);
    let base = if cfg.server_url.starts_with("http://") || cfg.server_url.starts_with("https://") {
        cfg.server_url.as_str()
    } else {
        DEFAULT_NTFY_URL
    };

    // Retry briefly in case the sender literally just published the code <1s ago.
    let mut sealed = None;
    for attempt in 0..3 {
        if let Some(msg) = ntfy_fetch_latest(base, &topic).await? {
            sealed = Some(msg);
            break;
        }
        if attempt < 2 {
            sleep(Duration::from_millis(600)).await;
        }
    }
    let sealed = sealed.ok_or(SessionError::CodeNotFound)?;
    let sender = open_hello(&key, &sealed)?;

    let net = Net::bind(&cfg.relay).await?;
    let opened = async {
        let conn = Live(connect(&net, &sender.addr).await?);
        let e = match fetch_offer(&conn.0, None).await {
            Some(Ok((ctl, offer))) => return Ok((sender, Link { conn, ctl }, offer)),
            Some(Err(e)) => ended_by_sender(&conn.0).unwrap_or_else(|| e.into()),
            None => network("the other device did not answer"),
        };
        net::end(&conn.0, End::Failed);
        Err(e)
    }
    .await;
    match opened {
        Ok((sender, link, offer)) => Ok(IncomingOffer { link: Some(link), net, sender, offer }),
        Err(e) => {
            close(&net).await;
            Err(e)
        }
    }
}

fn extract_direct_token(input: &str) -> Option<&str> {
    let trimmed = input.trim();
    let candidate = trimmed
        .rsplit_once('#')
        .map(|(_, f)| f)
        .or_else(|| trimmed.rsplit_once("code=").map(|(_, c)| c))
        .unwrap_or(trimmed)
        .trim();
    candidate.strip_prefix(DIRECT_PREFIX)
}

fn encode_direct_code(hello: &SenderHello) -> String {
    let bytes = encode_hello(hello);
    format!("{DIRECT_PREFIX}{}", URL_SAFE_NO_PAD.encode(bytes))
}

fn decode_direct_code(input: &str) -> Result<SenderHello, SessionError> {
    let payload = extract_direct_token(input).ok_or(SessionError::WrongCode)?;
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|_| SessionError::WrongCode)?;
    decode_hello(&bytes).map_err(|e| match e {
        WireError::Version(_) => SessionError::VersionMismatch,
        _ => SessionError::WrongCode,
    })
}

/// Zero-server direct P2P send: binds an ephemeral `iroh` QUIC endpoint and
/// emits a self-contained `CD1-...` share code (no matching server required).
/// Supports multiple receivers downloading simultaneously when `multi` is true.
pub fn start_send_direct(
    cfg: Config,
    selection: Vec<PathBuf>,
    multi: bool,
    events: EventTx,
) -> SendHandle {
    let cancel = CancellationToken::new();
    let keep = Arc::new(Notify::new());
    let sender = Sender {
        cfg,
        events,
        cancel: cancel.clone(),
        keep: keep.clone(),
        version: hello_version(),
    };
    let task = tokio::spawn(sender.run_direct(selection, multi));
    SendHandle { cancel, keep, task: Some(task) }
}

/// Receives from a zero-server direct P2P share code (`CD1-...`) with no matching server.
pub async fn receive_direct(cfg: &Config, input: &str) -> Result<IncomingOffer, SessionError> {
    let sender = decode_direct_code(input)?;
    let net = Net::bind(&cfg.relay).await?;
    let opened = async {
        let conn = Live(connect(&net, &sender.addr).await?);
        let e = match fetch_offer(&conn.0, None).await {
            Some(Ok((ctl, offer))) => return Ok((sender, Link { conn, ctl }, offer)),
            Some(Err(e)) => ended_by_sender(&conn.0).unwrap_or_else(|| e.into()),
            None => network("the other device did not answer"),
        };
        net::end(&conn.0, End::Failed);
        Err(e)
    }
    .await;
    match opened {
        Ok((sender, link, offer)) => Ok(IncomingOffer { link: Some(link), net, sender, offer }),
        Err(e) => {
            close(&net).await;
            Err(e)
        }
    }
}

/// Offers `selection` (files and folders) under a new code, which arrives as
/// [`Event::Code`]. Runs in the background; must be called inside a tokio runtime.
pub fn start_send(cfg: Config, selection: Vec<PathBuf>, events: EventTx) -> SendHandle {
    let cancel = CancellationToken::new();
    let keep = Arc::new(Notify::new());
    let sender = Sender {
        cfg,
        events,
        cancel: cancel.clone(),
        keep: keep.clone(),
        version: hello_version(),
    };
    let task = tokio::spawn(sender.run(selection));
    SendHandle { cancel, keep, task: Some(task) }
}

/// Offers `selection` under ONE code that multiple receivers can use at the same
/// time until the sender cancels or the code expires.
pub fn start_send_multi(cfg: Config, selection: Vec<PathBuf>, events: EventTx) -> SendHandle {
    let cancel = CancellationToken::new();
    let keep = Arc::new(Notify::new());
    let sender = Sender {
        cfg,
        events,
        cancel: cancel.clone(),
        keep: keep.clone(),
        version: hello_version(),
    };
    let task = tokio::spawn(sender.run_multi(selection));
    SendHandle { cancel, keep, task: Some(task) }
}

struct Sender {
    cfg: Config,
    events: EventTx,
    cancel: CancellationToken,
    keep: Arc<Notify>,
    version: u32,
}

impl Sender {
    async fn run(self, selection: Vec<PathBuf>) -> Result<SendOutcome, SessionError> {
        let scanned = self.cancel.run_until_cancelled(blocking(move || scan(&selection))).await;
        let Some(scanned) = scanned else { return Ok(SendOutcome::Cancelled) };
        let out = Arc::new(scanned.map_err(|e| SessionError::Io(e.to_string()))?);

        let bound = self.cancel.run_until_cancelled(Net::bind(&self.cfg.relay)).await;
        let Some(bound) = bound else { return Ok(SendOutcome::Cancelled) };
        let net = bound?;

        let r = match self.pair(&net).await {
            Ok(Some(peer)) => self.transfer(&net, peer, out).await,
            Ok(None) => Ok(SendOutcome::Cancelled),
            Err(e) => Err(e),
        };
        close(&net).await;
        r
    }

    async fn run_8digit(
        self,
        selection: Vec<PathBuf>,
        multi: bool,
    ) -> Result<SendOutcome, SessionError> {
        let scanned = self.cancel.run_until_cancelled(blocking(move || scan(&selection))).await;
        let Some(scanned) = scanned else { return Ok(SendOutcome::Cancelled) };
        let out = Arc::new(scanned.map_err(|e| SessionError::Io(e.to_string()))?);

        let bound = self.cancel.run_until_cancelled(Net::bind(&self.cfg.relay)).await;
        let Some(bound) = bound else { return Ok(SendOutcome::Cancelled) };
        let net = Arc::new(bound?);

        let digits = generate_8digit();
        let (topic, key) = ntfy_topic_and_key(&digits);
        let device_name: String = self.cfg.device_name.chars().take(MAX_NAME_CHARS).collect();
        let hello = SenderHello { addr: net.addr().await, device_name };
        let sealed = seal_hello(&key, &hello);

        let base = if self.cfg.server_url.starts_with("http://")
            || self.cfg.server_url.starts_with("https://")
        {
            self.cfg.server_url.clone()
        } else {
            DEFAULT_NTFY_URL.to_string()
        };

        let published = self
            .cancel
            .run_until_cancelled(ntfy_publish(&base, &topic, &sealed))
            .await;
        match published {
            None => {
                close(&net).await;
                return Ok(SendOutcome::Cancelled);
            }
            Some(Err(e)) => {
                close(&net).await;
                return Err(e);
            }
            Some(Ok(())) => {}
        }

        let display = format_8digit(&digits);
        let link = format!("codedrop://receive?code={digits}");
        let _ = self.events.send(Event::Code { display, link });

        if !multi {
            let accepted = self.cancel.run_until_cancelled(net.accept_any()).await;
            let r = match accepted {
                None => Ok(SendOutcome::Cancelled),
                Some(Err(e)) => Err(e.into()),
                Some(Ok((peer, first_conn))) => {
                    let _ = self.events.send(Event::PeerJoined);
                    let (tx, mut incoming) = mpsc::unbounded_channel();
                    let _ = tx.send(first_conn);
                    let accept_net = net.clone();
                    let accept = async move {
                        while let Ok(conn) = accept_net.accept_from(peer).await {
                            if tx.send(conn).is_err() {
                                break;
                            }
                        }
                        drop(tx);
                        std::future::pending::<Infallible>().await
                    };
                    tokio::select! {
                        r = self.serve_until_done(&net, peer, out, &mut incoming) => r,
                        never = accept => match never {},
                    }
                }
            };
            close(&net).await;
            return r;
        }

        let _ = self.events.send(Event::Receivers { active: 0, completed: 0 });
        let active = Arc::new(AtomicU32::new(0));
        let completed = Arc::new(AtomicU32::new(0));
        let mut workers = tokio::task::JoinSet::new();

        loop {
            let accepted = self.cancel.run_until_cancelled(net.accept_any()).await;
            let Some(Ok((_peer_id, conn))) = accepted else { break };
            let out_c = out.clone();
            let cancel_c = self.cancel.clone();
            let ev_parent = self.events.clone();
            let act = active.clone();
            let comp = completed.clone();
            workers.spawn(async move {
                let a = act.fetch_add(1, Ordering::SeqCst) + 1;
                let c = comp.load(Ordering::SeqCst);
                let _ = ev_parent.send(Event::Receivers { active: a, completed: c });

                let (tx, _rx) = mpsc::unbounded_channel();
                let res = send::serve(conn.clone(), out_c, tx, cancel_c).await;
                let (why, done) = match res {
                    Ok(SendOutcome::Completed) => (End::Done, true),
                    Ok(SendOutcome::Declined) => (End::Declined, false),
                    Ok(SendOutcome::Cancelled) => (End::Cancelled, false),
                    Err(TransferError::Disconnected) => match net::peer_end(&conn) {
                        Some(End::Done) => (End::Done, true),
                        Some(End::Declined) => (End::Declined, false),
                        Some(End::Cancelled) => (End::Cancelled, false),
                        _ => (End::Lost, false),
                    },
                    Err(_) => (End::Failed, false),
                };
                net::end(&conn, why);

                let a = act.fetch_sub(1, Ordering::SeqCst).saturating_sub(1);
                let c = if done {
                    comp.fetch_add(1, Ordering::SeqCst) + 1
                } else {
                    comp.load(Ordering::SeqCst)
                };
                let _ = ev_parent.send(Event::Receivers { active: a, completed: c });
            });
        }

        while workers.join_next().await.is_some() {}
        close(&net).await;
        if completed.load(Ordering::SeqCst) > 0 {
            Ok(SendOutcome::Completed)
        } else {
            Ok(SendOutcome::Cancelled)
        }
    }

    async fn run_direct(
        self,
        selection: Vec<PathBuf>,
        multi: bool,
    ) -> Result<SendOutcome, SessionError> {
        let scanned = self.cancel.run_until_cancelled(blocking(move || scan(&selection))).await;
        let Some(scanned) = scanned else { return Ok(SendOutcome::Cancelled) };
        let out = Arc::new(scanned.map_err(|e| SessionError::Io(e.to_string()))?);

        let bound = self.cancel.run_until_cancelled(Net::bind(&self.cfg.relay)).await;
        let Some(bound) = bound else { return Ok(SendOutcome::Cancelled) };
        let net = Arc::new(bound?);

        let device_name: String = self.cfg.device_name.chars().take(MAX_NAME_CHARS).collect();
        let hello = SenderHello { addr: net.addr().await, device_name };
        let display = encode_direct_code(&hello);
        let link = format!("codedrop://receive?code={display}");
        let _ = self.events.send(Event::Code { display, link });

        if !multi {
            let accepted = self.cancel.run_until_cancelled(net.accept_any()).await;
            let r = match accepted {
                None => Ok(SendOutcome::Cancelled),
                Some(Err(e)) => Err(e.into()),
                Some(Ok((peer, first_conn))) => {
                    let _ = self.events.send(Event::PeerJoined);
                    // Serve this peer with reconnect support
                    let (tx, mut incoming) = mpsc::unbounded_channel();
                    let _ = tx.send(first_conn);
                    let accept_net = net.clone();
                    let accept = async move {
                        while let Ok(conn) = accept_net.accept_from(peer).await {
                            if tx.send(conn).is_err() {
                                break;
                            }
                        }
                        drop(tx);
                        std::future::pending::<Infallible>().await
                    };
                    tokio::select! {
                        r = self.serve_until_done(&net, peer, out, &mut incoming) => r,
                        never = accept => match never {},
                    }
                }
            };
            close(&net).await;
            return r;
        }

        let _ = self.events.send(Event::Receivers { active: 0, completed: 0 });
        let active = Arc::new(AtomicU32::new(0));
        let completed = Arc::new(AtomicU32::new(0));
        let mut workers = tokio::task::JoinSet::new();

        loop {
            let accepted = self.cancel.run_until_cancelled(net.accept_any()).await;
            let Some(Ok((_peer_id, conn))) = accepted else { break };
            let out_c = out.clone();
            let cancel_c = self.cancel.clone();
            let ev_parent = self.events.clone();
            let act = active.clone();
            let comp = completed.clone();
            workers.spawn(async move {
                let a = act.fetch_add(1, Ordering::SeqCst) + 1;
                let c = comp.load(Ordering::SeqCst);
                let _ = ev_parent.send(Event::Receivers { active: a, completed: c });

                let (tx, _rx) = mpsc::unbounded_channel();
                let res = send::serve(conn.clone(), out_c, tx, cancel_c).await;
                let (why, done) = match res {
                    Ok(SendOutcome::Completed) => (End::Done, true),
                    Ok(SendOutcome::Declined) => (End::Declined, false),
                    Ok(SendOutcome::Cancelled) => (End::Cancelled, false),
                    Err(TransferError::Disconnected) => match net::peer_end(&conn) {
                        Some(End::Done) => (End::Done, true),
                        Some(End::Declined) => (End::Declined, false),
                        Some(End::Cancelled) => (End::Cancelled, false),
                        _ => (End::Lost, false),
                    },
                    Err(_) => (End::Failed, false),
                };
                net::end(&conn, why);

                let a = act.fetch_sub(1, Ordering::SeqCst).saturating_sub(1);
                let c = if done {
                    comp.fetch_add(1, Ordering::SeqCst) + 1
                } else {
                    comp.load(Ordering::SeqCst)
                };
                let _ = ev_parent.send(Event::Receivers { active: a, completed: c });
            });
        }

        while workers.join_next().await.is_some() {}
        close(&net).await;
        if completed.load(Ordering::SeqCst) > 0 {
            Ok(SendOutcome::Completed)
        } else {
            Ok(SendOutcome::Cancelled)
        }
    }

    async fn run_multi(self, selection: Vec<PathBuf>) -> Result<SendOutcome, SessionError> {
        let scanned = self.cancel.run_until_cancelled(blocking(move || scan(&selection))).await;
        let Some(scanned) = scanned else { return Ok(SendOutcome::Cancelled) };
        let out = Arc::new(scanned.map_err(|e| SessionError::Io(e.to_string()))?);

        let bound = self.cancel.run_until_cancelled(Net::bind(&self.cfg.relay)).await;
        let Some(bound) = bound else { return Ok(SendOutcome::Cancelled) };
        let net = Arc::new(bound?);

        let allocate = Rendezvous::allocate_multi(&self.cfg.server_url);
        let Some(allocated) = self.cancel.run_until_cancelled(allocate).await else {
            close(&net).await;
            return Ok(SendOutcome::Cancelled);
        };
        let (mut rv, slot) = match allocated {
            Ok(v) => v,
            Err(e) => {
                close(&net).await;
                return Err(e.into());
            }
        };

        let code = match Code::new(&slot, &Code::generate_secret()) {
            Ok(c) => c,
            Err(_) => {
                release(rv).await;
                close(&net).await;
                return Err(network("unexpected answer from the matching server"));
            }
        };
        let link = code.link(&self.cfg.link_base);
        let _ = self.events.send(Event::Code { display: code.display(), link });
        let _ = self.events.send(Event::Receivers { active: 0, completed: 0 });

        let allowed: Arc<StdMutex<HashSet<PeerId>>> = Arc::new(StdMutex::new(HashSet::new()));
        let active = Arc::new(AtomicU32::new(0));
        let completed = Arc::new(AtomicU32::new(0));

        // Serving task: accepts connections from any paired receiver in parallel.
        let serve_net = net.clone();
        let serve_allowed = allowed.clone();
        let serve_out = out.clone();
        let serve_cancel = self.cancel.clone();
        let serve_events = self.events.clone();
        let serve_active = active.clone();
        let serve_completed = completed.clone();
        let serve_task = tokio::spawn(async move {
            let mut workers = tokio::task::JoinSet::new();
            loop {
                let accepted = serve_cancel
                    .run_until_cancelled(serve_net.accept_allowed(&serve_allowed))
                    .await;
                let Some(Ok((_peer_id, conn))) = accepted else { break };
                let out_c = serve_out.clone();
                let cancel_c = serve_cancel.clone();
                let ev_parent = serve_events.clone();
                let act = serve_active.clone();
                let comp = serve_completed.clone();
                workers.spawn(async move {
                    let a = act.fetch_add(1, Ordering::SeqCst) + 1;
                    let c = comp.load(Ordering::SeqCst);
                    let _ = ev_parent.send(Event::Receivers { active: a, completed: c });

                    let (tx, _rx) = mpsc::unbounded_channel();
                    let res = send::serve(conn.clone(), out_c, tx, cancel_c).await;
                    let (why, done) = match res {
                        Ok(SendOutcome::Completed) => (End::Done, true),
                        Ok(SendOutcome::Declined) => (End::Declined, false),
                        Ok(SendOutcome::Cancelled) => (End::Cancelled, false),
                        Err(TransferError::Disconnected) => match net::peer_end(&conn) {
                            Some(End::Done) => (End::Done, true),
                            Some(End::Declined) => (End::Declined, false),
                            Some(End::Cancelled) => (End::Cancelled, false),
                            _ => (End::Lost, false),
                        },
                        Err(_) => (End::Failed, false),
                    };
                    net::end(&conn, why);

                    let a = act.fetch_sub(1, Ordering::SeqCst).saturating_sub(1);
                    let c = if done {
                        comp.fetch_add(1, Ordering::SeqCst) + 1
                    } else {
                        comp.load(Ordering::SeqCst)
                    };
                    let _ = ev_parent.send(Event::Receivers { active: a, completed: c });
                });
            }
            while workers.join_next().await.is_some() {}
        });

        // Pairing loop: keeps pairing new receivers on the same code until cancelled or expired.
        const MAX_WRONG_TRIES: u32 = 5;
        let mut wrong_tries: u32 = 0;
        let mut stop_err: Option<SessionError> = None;
        let device_name: String = self.cfg.device_name.chars().take(MAX_NAME_CHARS).collect();

        loop {
            let waited = self.cancel.run_until_cancelled(self.wait_for_peer(&mut rv)).await;
            match waited {
                None => break, // user clicked Stop sharing
                Some(Ok(())) => {}
                Some(Err(e)) => {
                    stop_err = Some(e);
                    break;
                }
            }

            let pair_one = async {
                let mut channel = handshake(&mut rv, &code, Side::Sender).await?;
                let hello = SenderHello {
                    addr: net.addr().await,
                    device_name: device_name.clone(),
                };
                let reply =
                    exchange(&mut rv, &channel.seal(&hello_bytes(&hello, self.version))).await?;
                let hello: ReceiverHello = read_hello(&mut channel, &reply)?;
                Ok::<PeerId, SessionError>(hello.id)
            };

            match self.cancel.run_until_cancelled(pair_one).await {
                None => break,
                Some(Ok(peer_id)) => {
                    allowed.lock().unwrap().insert(peer_id);
                }
                Some(Err(SessionError::WrongCode)) => {
                    wrong_tries += 1;
                    if wrong_tries >= MAX_WRONG_TRIES {
                        stop_err = Some(SessionError::WrongCode);
                        break;
                    }
                }
                Some(Err(SessionError::Expired)) => {
                    stop_err = Some(SessionError::Expired);
                    break;
                }
                Some(Err(_)) => {
                    // One receiver failed/disconnected during pairing; keep slot open for others.
                }
            }

            if rv.next_peer().await.is_err() {
                break;
            }
        }

        self.cancel.cancel();
        release(rv).await;
        let _ = serve_task.await;
        close(&net).await;

        let total_done = completed.load(Ordering::SeqCst);
        if let Some(e) = stop_err {
            if total_done > 0 {
                Ok(SendOutcome::Completed)
            } else {
                Err(e)
            }
        } else if total_done > 0 {
            Ok(SendOutcome::Completed)
        } else {
            Ok(SendOutcome::Cancelled)
        }
    }

    /// Gets a code, waits for a receiver and learns its id. `None`: cancelled.
    async fn pair(&self, net: &Net) -> Result<Option<PeerId>, SessionError> {
        let allocate = Rendezvous::allocate(&self.cfg.server_url);
        let Some(allocated) = self.cancel.run_until_cancelled(allocate).await else {
            return Ok(None);
        };
        let (mut rv, slot) = allocated?;
        let paired = self.cancel.run_until_cancelled(self.meet(net, &mut rv, &slot)).await;
        // However that went, this code has had its one chance.
        release(rv).await;
        paired.transpose()
    }

    async fn meet(
        &self,
        net: &Net,
        rv: &mut Rendezvous,
        slot: &str,
    ) -> Result<PeerId, SessionError> {
        let code = Code::new(slot, &Code::generate_secret())
            .map_err(|_| network("unexpected answer from the matching server"))?;
        let link = code.link(&self.cfg.link_base);
        let _ = self.events.send(Event::Code { display: code.display(), link });
        self.wait_for_peer(rv).await?;
        let _ = self.events.send(Event::PeerJoined);

        let mut channel = handshake(rv, &code, Side::Sender).await?;
        let device_name = self.cfg.device_name.chars().take(MAX_NAME_CHARS).collect();
        let hello = SenderHello { addr: net.addr().await, device_name };
        let reply = exchange(rv, &channel.seal(&hello_bytes(&hello, self.version))).await?;
        let hello: ReceiverHello = read_hello(&mut channel, &reply)?;
        Ok(hello.id)
    }

    /// Waits until a receiver joins or the code expires, renewing the code if
    /// `keep_waiting` was called. `wait_peer` is cancel-safe (the client
    /// remembers that the peer joined), so it can be dropped to send a `keep`.
    async fn wait_for_peer(&self, rv: &mut Rendezvous) -> Result<(), SessionError> {
        let give_up = Instant::now() + KEEP_MAX;
        let mut renew_at: Option<Instant> = None;
        loop {
            tokio::select! {
                biased;
                r = rv.wait_peer() => return r.map_err(Into::into),
                _ = self.keep.notified() => {}
                _ = async {
                    match renew_at {
                        Some(t) => sleep_until(t).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
            // A failed renewal is retried; if the slot is really gone,
            // `wait_peer` says so.
            let kept = matches!(timeout(STEP_TIMEOUT, rv.keep()).await, Ok(Ok(())));
            let next = Instant::now() + if kept { KEEP_EVERY } else { KEEP_RETRY };
            renew_at = (next < give_up).then_some(next);
        }
    }

    async fn transfer(
        &self,
        net: &Net,
        peer: PeerId,
        out: Arc<Outgoing>,
    ) -> Result<SendOutcome, SessionError> {
        // Accepts all the time, also while serving: a receiver that lost its
        // connection redials long before we notice the loss.
        let (tx, mut incoming) = mpsc::unbounded_channel();
        let accept = async move {
            while let Ok(conn) = net.accept_from(peer).await {
                if tx.send(conn).is_err() {
                    break;
                }
            }
            drop(tx);
            std::future::pending::<Infallible>().await
        };
        tokio::select! {
            r = self.serve_until_done(net, peer, out, &mut incoming) => r,
            never = accept => match never {},
        }
    }

    async fn serve_until_done(
        &self,
        net: &Net,
        peer: PeerId,
        out: Arc<Outgoing>,
        incoming: &mut mpsc::UnboundedReceiver<Connection>,
    ) -> Result<SendOutcome, SessionError> {
        let mut newer: Option<Connection> = None;
        let mut deadline = Instant::now() + FIRST_CONNECT;
        loop {
            let conn = match newer.take() {
                Some(conn) => conn,
                None => {
                    let next = timeout_at(deadline, incoming.recv());
                    match self.cancel.run_until_cancelled(next).await {
                        None => return Ok(SendOutcome::Cancelled),
                        Some(Ok(Some(conn))) => conn,
                        Some(Ok(None)) => return Err(network("this device went offline")),
                        Some(Err(_)) => return Err(network("the other device did not connect")),
                    }
                }
            };
            let served = self.serve(net, peer, &conn, &out, incoming, &mut newer).await;
            let result = match served {
                Err(TransferError::Disconnected) => match net::peer_end(&conn) {
                    Some(End::Done) => Ok(SendOutcome::Completed),
                    Some(End::Declined) => Ok(SendOutcome::Declined),
                    Some(End::Cancelled) => Ok(SendOutcome::Cancelled),
                    Some(End::Failed) => Err(network("the other device stopped the transfer")),
                    Some(End::Lost) | None => {
                        net::end(&conn, End::Lost);
                        let _ = self.events.send(Event::Reconnecting);
                        deadline = Instant::now() + RECONNECT_WINDOW;
                        continue;
                    }
                },
                r => r.map_err(Into::into),
            };
            let why = match result {
                Ok(SendOutcome::Completed) => End::Done,
                Ok(SendOutcome::Declined) => End::Declined,
                Ok(SendOutcome::Cancelled) => End::Cancelled,
                Err(_) => End::Failed,
            };
            net::end(&conn, why);
            // The receiver may have redialled in the meantime.
            while let Some(conn) = newer.take().or_else(|| incoming.try_recv().ok()) {
                net::end(&conn, why);
            }
            return result;
        }
    }

    /// Serves one connection. If the receiver redials meanwhile, closes this
    /// connection and leaves the new one in `newer`.
    async fn serve(
        &self,
        net: &Net,
        peer: PeerId,
        conn: &Connection,
        out: &Arc<Outgoing>,
        incoming: &mut mpsc::UnboundedReceiver<Connection>,
        newer: &mut Option<Connection>,
    ) -> Result<SendOutcome, TransferError> {
        let mut serve = pin!(send::serve(
            conn.clone(),
            out.clone(),
            self.events.clone(),
            self.cancel.clone(),
        ));
        let mut watch = pin!(watch_path(net, peer, &self.events));
        loop {
            tokio::select! {
                r = &mut serve => return r,
                Some(next) = incoming.recv() => {
                    net::end(conn, End::Lost); // makes `serve` return `Disconnected`
                    if let Some(skipped) = newer.replace(next) {
                        net::end(&skipped, End::Lost);
                    }
                }
                never = &mut watch => match never {},
            }
        }
    }
}

// -------------------------------------------------------------- receiving ---

/// Enters `code` and returns what the sender offers. Dropping the future gives
/// up (and burns the code, if it got as far as claiming it).
pub async fn receive(cfg: &Config, code: &Code) -> Result<IncomingOffer, SessionError> {
    let version = hello_version();
    // Before the claim: a local network problem must not cost the code.
    let net = Net::bind(&cfg.relay).await?;
    let opened = async {
        let sender = meet_sender(cfg, code, net.id(), version).await?;
        let conn = Live(connect(&net, &sender.addr).await?);
        let e = match fetch_offer(&conn.0, None).await {
            Some(Ok((ctl, offer))) => return Ok((sender, Link { conn, ctl }, offer)),
            Some(Err(e)) => ended_by_sender(&conn.0).unwrap_or_else(|| e.into()),
            None => network("the other device did not answer"),
        };
        net::end(&conn.0, End::Failed);
        Err(e)
    }
    .await;
    match opened {
        Ok((sender, link, offer)) => Ok(IncomingOffer { link: Some(link), net, sender, offer }),
        Err(e) => {
            close(&net).await;
            Err(e)
        }
    }
}

/// Claims the slot, proves the code and learns the sender's address.
async fn meet_sender(
    cfg: &Config,
    code: &Code,
    id: PeerId,
    version: u32,
) -> Result<SenderHello, SessionError> {
    let mut rv = Rendezvous::claim(&cfg.server_url, code.slot()).await?;
    let met = async {
        let mut channel = handshake(&mut rv, code, Side::Receiver).await?;
        let sealed = step(rv.recv()).await?;
        let hello = read_hello(&mut channel, &sealed);
        if matches!(hello, Ok(_) | Err(SessionError::VersionMismatch)) {
            // On a mismatch too, so that the sender learns about it.
            let mine = channel.seal(&hello_bytes(&ReceiverHello { id }, version));
            let sent = step(async {
                match rv.send(&mine).await {
                    // The sender frees the slot once it has our hello, maybe
                    // before the server acknowledged it to us. If it really left,
                    // connecting will tell.
                    Err(RvError::PeerLeft) => Ok(()),
                    r => r,
                }
            })
            .await;
            if hello.is_ok() {
                sent?;
            }
        }
        hello
    }
    .await;
    release(rv).await;
    met
}

/// A connection that tells the peer we're gone when it is dropped.
struct Live(Connection);

impl Drop for Live {
    fn drop(&mut self) {
        net::end(&self.0, End::Cancelled);
    }
}

/// Field order matters: dropping `ctl` first would finish our control stream,
/// which tells the sender that we have everything.
struct Link {
    conn: Live,
    ctl: Ctl,
}

/// What a sender offers, waiting for a yes or no. Dropping it cancels the
/// transfer for both sides.
pub struct IncomingOffer {
    link: Option<Link>,
    net: Net,
    sender: SenderHello,
    offer: Offer,
}

impl fmt::Debug for IncomingOffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IncomingOffer")
            .field("sender_name", &self.sender.device_name)
            .field("files", &self.offer.files.len())
            .finish_non_exhaustive()
    }
}

impl IncomingOffer {
    pub fn sender_name(&self) -> &str {
        &self.sender.device_name
    }

    pub fn offer(&self) -> &Offer {
        &self.offer
    }

    /// Says no. The sender's `join` gives `Ok(SendOutcome::Declined)`.
    pub async fn decline(mut self) {
        self.refuse().await;
        self.finish(End::Declined).await;
    }

    /// Downloads everything into `dest`, reconnecting when the connection is
    /// lost. `Ok(())` means every file either finished or failed on its own
    /// (see [`Event::FileFailed`]).
    ///
    /// To stop, cancel the token and await the result, `Err(Cancelled)`: that
    /// also deletes partial files. Dropping the future instead can leave them
    /// behind.
    pub async fn accept(
        mut self,
        dest: PathBuf,
        events: EventTx,
        cancel: CancellationToken,
    ) -> Result<(), SessionError> {
        let offer = self.offer.clone();
        let prepare = blocking(move || {
            receive::check_space(&dest, offer.total_size())?;
            receive::plan(&offer, &dest).map_err(TransferError::from)
        });
        let result = match cancel.run_until_cancelled(prepare).await {
            None => Err(SessionError::Cancelled),
            Some(Err(e)) => {
                self.refuse().await;
                self.finish(End::Declined).await;
                return Err(e.into());
            }
            Some(Ok(plan)) => {
                let plan = Arc::new(plan);
                let r = self.download(&plan, &events, &cancel).await;
                if r == Err(SessionError::Cancelled) {
                    blocking(move || plan.discard_parts()).await;
                }
                r
            }
        };
        let why = match result {
            Ok(()) => End::Done,
            Err(SessionError::Cancelled) => End::Cancelled,
            Err(_) => End::Failed,
        };
        self.finish(why).await;
        result
    }

    /// Downloads with one `plan` over as many connections as it takes.
    async fn download(
        &mut self,
        plan: &Plan,
        events: &EventTx,
        cancel: &CancellationToken,
    ) -> Result<(), SessionError> {
        loop {
            let net = &self.net;
            let link = self.link.as_mut().expect("linked until the connection is lost");
            let work = async {
                receive::send_accept(&mut link.ctl).await?;
                // Stops through `cancel`: dropping it could leave a write in flight.
                receive::download(&link.conn.0, &mut link.ctl, plan, events, cancel).await
            };
            let r = tokio::select! {
                r = work => r,
                never = watch_path(net, self.sender.addr.id, events) => match never {},
            };
            match r {
                Err(TransferError::Disconnected) => {}
                r => return r.map_err(Into::into),
            }
            if let Some(link) = self.link.take() {
                if let Some(e) = ended_by_sender(&link.conn.0) {
                    return Err(e);
                }
                net::end(&link.conn.0, End::Lost);
            }
            let _ = events.send(Event::Reconnecting);
            self.link = Some(self.reconnect(cancel).await?);
        }
    }

    async fn reconnect(&self, cancel: &CancellationToken) -> Result<Link, SessionError> {
        let deadline = Instant::now() + RECONNECT_WINDOW;
        let last = BACKOFF_SECS[BACKOFF_SECS.len() - 1];
        for secs in BACKOFF_SECS.into_iter().chain(std::iter::repeat(last)) {
            let attempt = async {
                sleep(Duration::from_secs(secs)).await;
                self.redial(deadline).await
            };
            match cancel.run_until_cancelled(attempt).await {
                None => return Err(SessionError::Cancelled),
                Some(Ok(Some(link))) => return Ok(link),
                Some(Ok(None)) if Instant::now() < deadline => {}
                Some(Ok(None)) => break,
                Some(Err(e)) => return Err(e),
            }
        }
        Err(network("the other device did not come back"))
    }

    /// One attempt at a new connection. `Ok(None)`: no luck, try again.
    async fn redial(&self, deadline: Instant) -> Result<Option<Link>, SessionError> {
        let Ok(conn) = connect(&self.net, &self.sender.addr).await else { return Ok(None) };
        let conn = Live(conn);
        match fetch_offer(&conn.0, Some(deadline)).await {
            Some(Ok((ctl, offer))) => {
                let link = Link { conn, ctl };
                if offer != self.offer {
                    net::end(&link.conn.0, End::Failed);
                    return Err(network("the sender now offers different files"));
                }
                Ok(Some(link))
            }
            None | Some(Err(TransferError::Disconnected)) => match ended_by_sender(&conn.0) {
                Some(e) => Err(e),
                None => {
                    net::end(&conn.0, End::Lost);
                    Ok(None)
                }
            },
            Some(Err(e)) => {
                net::end(&conn.0, End::Failed);
                Err(e.into())
            }
        }
    }

    /// Tells the sender no. If the connection died while the user was making up
    /// their mind, tries once to get a new one: the sender is still waiting.
    async fn refuse(&mut self) {
        if let Some(link) = self.link.as_mut() {
            let said = receive::send_decline(&mut link.ctl).await.is_ok();
            if said || net::peer_end(&link.conn.0).is_some() {
                return;
            }
            net::end(&link.conn.0, End::Lost);
        }
        let deadline = Instant::now() + CONNECT_TIMEOUT;
        self.link = self.redial(deadline).await.ok().flatten();
        if let Some(link) = self.link.as_mut() {
            let _ = receive::send_decline(&mut link.ctl).await;
        }
    }

    async fn finish(self, why: End) {
        if let Some(link) = &self.link {
            net::end(&link.conn.0, why);
        }
        close(&self.net).await;
    }
}

/// The error if the sender closed `conn` for good, `None` if redialling may help.
fn ended_by_sender(conn: &Connection) -> Option<SessionError> {
    match net::peer_end(conn)? {
        End::Lost => None,
        End::Cancelled => Some(SessionError::Cancelled),
        End::Done | End::Declined | End::Failed => {
            Some(network("the other device ended the transfer"))
        }
    }
}

/// Reads the sender's offer however long it takes, as long as it keeps coming.
/// `None`: nothing arrived for [`OFFER_STALL`], or nothing at all by `start_by`.
async fn fetch_offer(
    conn: &Connection,
    start_by: Option<Instant>,
) -> Option<Result<(Ctl, Offer), TransferError>> {
    let arrived = Notify::new();
    let stalled = async {
        let limit = Instant::now() + OFFER_STALL;
        let mut limit = start_by.map_or(limit, |t| t.min(limit));
        while timeout_at(limit, arrived.notified()).await.is_ok() {
            limit = Instant::now() + OFFER_STALL;
        }
    };
    tokio::select! {
        biased;
        r = receive::fetch_offer_with(conn, || arrived.notify_one()) => Some(r),
        _ = stalled => None,
    }
}

async fn connect(net: &Net, addr: &PeerAddr) -> Result<Connection, SessionError> {
    match timeout(CONNECT_TIMEOUT, net.connect(addr.clone())).await {
        Ok(r) => r.map_err(Into::into),
        Err(_) => Err(network("could not connect to the other device")),
    }
}

// ----------------------------------------------------------------- shared ---

/// Runs the PAKE and checks that both sides used the same code.
///
/// One guess per code: callers free the slot whatever this returns. Our confirm
/// always goes out before we check theirs, so a wrong code fails on both sides.
async fn handshake(rv: &mut Rendezvous, code: &Code, side: Side) -> Result<Channel, SessionError> {
    let (hs, msg) = Handshake::start(code, side);
    let theirs = exchange(rv, &msg).await?;
    let Ok(pending) = hs.finish(&theirs) else {
        // We have no confirm to send. An empty one fails their check, so they
        // report a wrong code too instead of waiting for us.
        let _ = step(rv.send(&[])).await;
        return Err(SessionError::WrongCode);
    };
    let confirm = exchange(rv, &pending.my_confirm()).await?;
    pending.verify(&confirm).map_err(|_| SessionError::WrongCode)
}

/// Sends `msg` and returns the other side's next message, within one step.
///
/// Reads even if the send failed: the other side may have sent its message and
/// freed the slot before ours was acknowledged, and what it sent (say, a
/// confirm that doesn't match) tells more than "the other device left".
async fn exchange(rv: &mut Rendezvous, msg: &[u8]) -> Result<Vec<u8>, SessionError> {
    step(async {
        let sent = rv.send(msg).await;
        match (rv.recv().await, sent) {
            (Ok(reply), _) => Ok(reply),
            (Err(_), Err(e)) | (Err(e), Ok(())) => Err(e),
        }
    })
    .await
}

/// Bounds a handshake step: the server can accept a message and still lose it
/// on the other side's half-open socket.
async fn step<T>(f: impl Future<Output = Result<T, RvError>>) -> Result<T, SessionError> {
    match timeout(STEP_TIMEOUT, f).await {
        Ok(r) => r.map_err(Into::into),
        Err(_) => Err(network("the other device did not answer")),
    }
}

fn hello_bytes<T: serde::Serialize>(hello: &T, version: u32) -> Vec<u8> {
    let mut b = encode_hello(hello);
    b[..4].copy_from_slice(&version.to_be_bytes());
    b
}

fn read_hello<T: for<'a> serde::Deserialize<'a>>(
    channel: &mut Channel,
    sealed: &[u8],
) -> Result<T, SessionError> {
    let plain = channel
        .open(sealed)
        .map_err(|_| network("the other device's message was damaged"))?;
    decode_hello(&plain).map_err(|e| match e {
        WireError::Version(_) => SessionError::VersionMismatch,
        _ => network("the other device's message made no sense"),
    })
}

/// Frees the slot. If the server can't be reached, letting go of the seat makes
/// it free the slot by itself soon after.
async fn release(rv: Rendezvous) {
    let _ = timeout(RELEASE_TIMEOUT, rv.release()).await;
}

async fn close(net: &Net) {
    let _ = timeout(CLOSE_TIMEOUT, net.close()).await;
}

/// Reports the path of the connection to `peer`: once now, then on every change.
async fn watch_path(net: &Net, peer: PeerId, events: &EventTx) -> Infallible {
    let mut last = None;
    loop {
        let now = net.path_kind(peer);
        if last != Some(now) {
            last = Some(now);
            let _ = events.send(Event::Path(now));
        }
        sleep(PATH_POLL).await;
    }
}

/// Runs disk work off the async threads.
pub(crate) async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(f).await {
        Ok(v) => v,
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

#[cfg(not(feature = "testing"))]
fn hello_version() -> u32 {
    crate::wire::PROTOCOL_VERSION
}

#[cfg(feature = "testing")]
fn hello_version() -> u32 {
    hooks::HELLO_VERSION.get().unwrap_or(crate::wire::PROTOCOL_VERSION)
}

/// Makes every session started on this thread send hellos with version `v`,
/// until the returned guard is dropped. Per thread, and read once when a
/// session starts, so tests running in parallel don't see it. `receive` must be
/// awaited directly by the test, not spawned.
#[cfg(feature = "testing")]
#[must_use = "the version goes back to normal when the guard is dropped"]
pub fn test_force_hello_version(v: u32) -> HelloVersionGuard {
    hooks::HELLO_VERSION.set(Some(v));
    HelloVersionGuard(std::marker::PhantomData)
}

/// See [`test_force_hello_version`]. Not `Send`: it resets its own thread.
#[cfg(feature = "testing")]
pub struct HelloVersionGuard(std::marker::PhantomData<*const ()>);

#[cfg(feature = "testing")]
impl Drop for HelloVersionGuard {
    fn drop(&mut self) {
        hooks::HELLO_VERSION.set(None);
    }
}

#[cfg(feature = "testing")]
mod hooks {
    thread_local! {
        pub(super) static HELLO_VERSION: std::cell::Cell<Option<u32>> =
            const { std::cell::Cell::new(None) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lets `secs` seconds pass in a moment; keep-alives still get through.
    async fn fast_forward(secs: u64) {
        for _ in 0..secs {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::time::resume();
            sleep(Duration::from_millis(20)).await;
        }
    }

    /// On a redial, an offer must start before the reconnect window ends, but
    /// once it's coming in it may finish after that.
    #[tokio::test]
    async fn reconnect_deadline_caps_only_the_start_of_an_offer() {
        let snd = Net::bind(&RelayChoice::Disabled).await.unwrap();
        let rcv = Net::bind(&RelayChoice::Disabled).await.unwrap();
        let addr = snd.addr().await;
        let dial = || async {
            let (there, here) = tokio::join!(snd.accept_from(rcv.id()), rcv.connect(addr.clone()));
            (there.unwrap(), here.unwrap())
        };

        let (there, here) = dial().await;
        let offer = Offer { skipped: vec!["n".repeat(100)], ..Default::default() };
        let body = postcard::to_stdvec(&crate::wire::Control::Offer(offer.clone())).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let send = async {
            let (mut send, recv) = there.accept_bi().await.unwrap();
            send.write_all(&(body.len() as u32).to_be_bytes()).await.unwrap();
            fast_forward(20).await;
            send.write_all(&body[..50]).await.unwrap();
            fast_forward(20).await;
            send.write_all(&body[50..]).await.unwrap();
            (send, recv)
        };
        let (got, _streams) = tokio::join!(fetch_offer(&here, Some(deadline)), send);
        assert_eq!(got.expect("not cut off").map(|(_, offer)| offer), Ok(offer));

        let (_there, here) = dial().await;
        let deadline = Instant::now() + Duration::from_secs(5);
        let silent = async {
            tokio::join!(fetch_offer(&here, Some(deadline)), fast_forward(7)).0.is_none()
        };
        let started = Instant::now();
        assert!(timeout(Duration::from_secs(20), silent).await.expect("gives up at the deadline"));
        assert!(started.elapsed() < Duration::from_secs(15));
        snd.close().await;
        rcv.close().await;
    }

    #[test]
    fn exact_texts() {
        let wrong = SessionError::WrongCode;
        assert_eq!(wrong.to_string(), "Wrong code. Ask the sender for a new one.");
        assert_eq!(wrong.message(Side::Receiver), "Wrong code. Ask the sender for a new one.");
        assert_eq!(wrong.message(Side::Sender), "Someone entered a wrong code. Code cancelled.");
        assert_eq!(
            SessionError::VersionMismatch.to_string(),
            "Ask the other person to update CodeDrop."
        );
        assert_eq!(
            SessionError::NoSpace { need: 5 << 30, have: 1536 }.to_string(),
            "Not enough space. The files need 5.0 GB, but only 1.5 KB is free."
        );
    }

    #[test]
    fn matching_server_errors_map() {
        for (from, to) in [
            (RvError::NotFound, SessionError::CodeNotFound),
            (RvError::Taken, SessionError::CodeInUse),
            (RvError::Expired, SessionError::Expired),
            (RvError::RateLimited, SessionError::RateLimited),
        ] {
            assert_eq!(SessionError::from(from), to);
        }
        let rest = [RvError::PeerLeft, RvError::TooBig, RvError::BadToken, RvError::Network("x".into())];
        for e in rest {
            assert!(matches!(SessionError::from(e), SessionError::Network(_)));
        }
    }

    #[test]
    fn codes_stay_out_of_debug_and_errors() {
        let code = Code::new("482", "91357").unwrap();
        let event = Event::Code { display: code.display(), link: code.link("https://x/r") };
        let frame = RvError::Protocol("unexpected frame: {\"slot\":\"482\"}".into());
        for s in [format!("{code:?}"), format!("{event:?}"), SessionError::from(frame).to_string()] {
            assert!(!s.contains("482") && !s.contains("91357"), "{s}");
        }
    }
}

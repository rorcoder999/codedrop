//! Nearby mode: the LocalSend v2 protocol, so the official LocalSend app can
//! send to us and receive from us.

use std::io;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::events::{Event, EventTx};
use crate::scan::scan;
use crate::send::Meter;
use crate::session::blocking;

pub mod cert;
pub mod client;
pub mod discovery;
pub mod model;
pub mod server;
mod session;

use client::NearbyError;
use discovery::{Discovery, Network};
use model::{DeviceInfo, DeviceType, LsFile};
use server::ServerHandle;

/// LocalSend's TCP and UDP port.
pub const DEFAULT_PORT: u16 = 53317;
/// The protocol version we announce.
const VERSION: &str = "2.1";
const API: &str = "/api/localsend/v2";
/// A transfer on which nothing arrives for this long is over.
const STALL: Duration = Duration::from_secs(60);
/// `FileFailed` reason for an empty folder, a link or a special file.
const SKIPPED: &str = "Skipped: only files can be sent";

#[derive(Debug, Clone)]
pub struct NearbyConfig {
    /// Our name as others see it.
    pub alias: String,
    /// `CodeDrop · Windows` or `CodeDrop · <phone model>`.
    pub device_model: String,
    pub device_type: DeviceType,
    /// TCP port to serve on; 0 picks a free one, and that one is advertised.
    pub port: u16,
    pub multicast_port: u16,
    /// Where the TLS identity is kept.
    pub data_dir: PathBuf,
}

impl NearbyConfig {
    /// What we tell others about ourselves. `port` is the one really bound.
    fn device_info(&self, fingerprint: &str, port: u16) -> DeviceInfo {
        DeviceInfo {
            alias: self.alias.clone(),
            version: VERSION.into(),
            device_model: Some(self.device_model.clone()),
            device_type: Some(self.device_type),
            fingerprint: fingerprint.into(),
            port: Some(port),
            protocol: Some("https".into()),
            download: Some(false),
        }
    }
}

#[derive(Debug)]
pub enum NearbyEvent {
    /// Sent every time a device is heard, not just the first time.
    DeviceFound(Peer),
    Incoming(IncomingRequest),
}

pub type NearbyTx = mpsc::UnboundedSender<NearbyEvent>;

/// Another device on the local network.
#[derive(Debug, Clone)]
pub struct Peer {
    pub info: DeviceInfo,
    pub ip: IpAddr,
    pub port: u16,
    pub last_seen: Instant,
}

impl Peer {
    /// A device that just contacted us from `ip`.
    fn seen(info: DeviceInfo, ip: IpAddr) -> Self {
        let port = info.port.unwrap_or(DEFAULT_PORT);
        Peer { info, ip, port, last_seen: Instant::now() }
    }
}

/// Nearby mode, running: others on the local network see us and can send to
/// us, and we look for them. Dropping it ends it without waiting.
pub struct Nearby {
    server: ServerHandle,
    identity: cert::Identity,
    discovery: Arc<Discovery>,
    /// Runs `discovery`, until dropped.
    task: JoinSet<()>,
}

impl Nearby {
    /// Starts receiving and looking for devices. Must be called inside a tokio
    /// runtime. Requests and found devices go to `tx`.
    ///
    /// Fails only if we can't receive, usually because the port is in use; the
    /// error's text is for the user. Without a network it runs all the same
    /// and goes on trying.
    pub fn start(cfg: NearbyConfig, tx: NearbyTx) -> io::Result<Nearby> {
        let network = Network::real(&cfg);
        Self::start_on(cfg, tx, network)
    }

    fn start_on(cfg: NearbyConfig, tx: NearbyTx, network: Network) -> io::Result<Nearby> {
        let identity = cert::load_or_create(&cfg.data_dir)?;
        let server = server::serve(&cfg, &identity, tx).map_err(|e| match e.kind() {
            io::ErrorKind::AddrInUse => io::Error::new(
                e.kind(),
                format!(
                    "Port {} is in use. If LocalSend is open, close it and try again.",
                    cfg.port
                ),
            ),
            _ => e,
        })?;
        let http = client::http_with_identity(Some(&identity))
            .build()
            .map_err(io::Error::other)?;
        let (me, devices) = (server.info().clone(), server.devices().clone());
        let discovery = Arc::new(Discovery::new(network, me, devices, http));
        let mut task = JoinSet::new();
        let running = discovery.clone();
        task.spawn(async move { running.run().await });
        Ok(Nearby { server, identity, discovery, task })
    }

    /// The devices heard from in the last 60 s, always in the same order.
    pub fn devices(&self) -> Vec<Peer> {
        self.server.devices().list()
    }

    /// Announces us again. If no device is known 3 s later, asks every address
    /// in the local network. Returns at once; what it finds comes as
    /// `DeviceFound`. Does not search twice at the same time.
    pub fn refresh(&self) {
        self.discovery.refresh();
    }

    /// Sends the selected files and folders to `to`, like `client::send_to`.
    /// What LocalSend can't carry (empty folders, links) is reported first, as
    /// `FileFailed`.
    pub async fn send(
        &self,
        to: &Peer,
        selection: &[PathBuf],
        events: &EventTx,
        cancel: &CancellationToken,
    ) -> Result<(), NearbyError> {
        let selection = selection.to_vec();
        let scanned = cancel.run_until_cancelled(blocking(move || scan(&selection))).await;
        let mut out = scanned
            .ok_or(NearbyError::Cancelled)?
            .map_err(|e| NearbyError::Files(e.to_string()))?;
        client::skip_empty_dirs(&mut out);
        for path in &out.offer.skipped {
            let (path, reason) = (path.clone(), SKIPPED.into());
            let _ = events.send(Event::FileFailed { path, reason });
        }
        if out.offer.files.is_empty() {
            return Err(NearbyError::NothingToSend);
        }
        client::send_to_with_identity(
            to,
            self.server.info(),
            Some(&self.identity),
            &out,
            events,
            cancel,
        )
        .await
    }

    /// Ends everything: discovery, a running scan, and the server with its
    /// transfer. The port is free when this returns.
    pub async fn stop(mut self) {
        self.task.shutdown().await;
        self.server.stop().await;
    }
}

/// Someone nearby wants to send files. Dropping it unanswered declines it.
#[derive(Debug)]
pub struct IncomingRequest {
    pub from: DeviceInfo,
    pub ip: IpAddr,
    pub files: Vec<LsFile>,
    answer: oneshot::Sender<Accepted>,
}

impl IncomingRequest {
    /// Receives the files into `dest`. Cancelling `cancel` ends the transfer
    /// and deletes its unfinished files. Works outside an async context.
    ///
    /// `events` gets `Nearby`, `Progress`, one `FileFinished` or `FileFailed`
    /// per file, and at the very end `Finished`, however the transfer ended.
    /// A transfer that can't even start gives one `FileFailed` with an empty
    /// path, then `Finished`.
    pub fn accept(self, dest: PathBuf, events: EventTx, cancel: CancellationToken) {
        let problem = Some("The sender is no longer waiting.".into());
        // If nobody takes it, dropping it reports the problem.
        let _ = self.answer.send(Accepted { dest, events, cancel, problem });
    }

    pub fn decline(self) {}

    /// Whether the sender is CodeDrop rather than another LocalSend app.
    pub fn is_codedrop(&self) -> bool {
        self.from.device_model.as_deref().is_some_and(|m| m.starts_with("CodeDrop"))
    }
}

/// The user's yes. Dropped before the transfer started, it tells the user why.
#[derive(Debug)]
struct Accepted {
    dest: PathBuf,
    events: EventTx,
    cancel: CancellationToken,
    /// Why it didn't start; `None` once it has.
    problem: Option<String>,
}

impl Drop for Accepted {
    fn drop(&mut self) {
        if let Some(reason) = self.problem.take() {
            let _ = self.events.send(Event::FileFailed { path: String::new(), reason });
            let _ = self.events.send(Event::Finished);
        }
    }
}

/// Counts a transfer's bytes and reports them, at most every `PROGRESS_EVERY`.
struct Progress {
    events: EventTx,
    total: u64,
    done: AtomicU64,
    meter: Mutex<Meter>,
}

impl Progress {
    fn new(events: EventTx, total: u64) -> Self {
        Progress { events, total, done: AtomicU64::new(0), meter: Mutex::new(Meter::new()) }
    }

    fn add(&self, n: u64) {
        self.done.fetch_add(n, Ordering::Relaxed);
        self.emit(false);
    }

    /// Takes back `n` bytes of a file that failed.
    fn undo(&self, n: u64) {
        self.done.fetch_sub(n, Ordering::Relaxed);
    }

    /// `last`: the final state, sent whenever the previous event was.
    fn emit(&self, last: bool) {
        let mut meter = lock(&self.meter);
        let done = self.done.load(Ordering::Relaxed);
        if let Some(e) = meter.event(done, self.total, last) {
            let _ = self.events.send(e);
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The TLS algorithms for both sides. Passed explicitly: which provider is the
/// process's default is not ours to decide.
#[allow(deprecated)] // no post-quantum key exchange: LocalSend has none either
fn tls_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::TempDir;
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
    use tokio::time::timeout;

    use super::*;

    const LIMIT: Duration = Duration::from_secs(60);

    struct Node {
        nearby: Nearby,
        rx: UnboundedReceiver<NearbyEvent>,
        dir: TempDir,
    }

    fn config(port: u16, data_dir: PathBuf) -> NearbyConfig {
        NearbyConfig {
            alias: "Node".into(),
            device_model: "CodeDrop · Windows".into(),
            device_type: DeviceType::Desktop,
            port,
            multicast_port: 0,
            data_dir,
        }
    }

    fn node() -> Node {
        let dir = tempfile::tempdir().unwrap();
        let (tx, rx) = unbounded_channel();
        let cfg = config(0, dir.path().join("data"));
        Node { nearby: Nearby::start_on(cfg, tx, Network::nowhere()).unwrap(), rx, dir }
    }

    impl Node {
        fn peer(&self) -> Peer {
            Peer::seen(self.nearby.server.info().clone(), [127, 0, 0, 1].into())
        }

        /// Sends `selection` to `to` and returns the outcome and the events.
        async fn send(
            &self,
            to: &Peer,
            selection: &[PathBuf],
        ) -> (Result<(), NearbyError>, Vec<Event>) {
            let (tx, mut rx) = unbounded_channel();
            let cancel = CancellationToken::new();
            let sent = timeout(LIMIT, self.nearby.send(to, selection, &tx, &cancel)).await;
            (sent.expect("send hangs"), std::iter::from_fn(|| rx.try_recv().ok()).collect())
        }
    }

    fn skipped(path: &str) -> Event {
        Event::FileFailed { path: path.into(), reason: SKIPPED.into() }
    }

    #[tokio::test]
    async fn sends_what_can_be_sent_and_names_the_rest() {
        let (a, mut b) = (node(), node());
        let src = a.dir.path().join("pics");
        fs::create_dir_all(src.join("empty")).unwrap();
        fs::write(src.join("x.jpg"), b"xx").unwrap();
        let (to, selection, dest) = (b.peer(), [src], b.dir.path().join("got"));
        let accept = async {
            let Some(NearbyEvent::Incoming(r)) = b.rx.recv().await else { panic!("no request") };
            assert_eq!(r.from, *a.nearby.server.info());
            assert!(r.is_codedrop());
            r.accept(dest.clone(), unbounded_channel().0, CancellationToken::new());
        };
        let ((sent, events), ()) = tokio::join!(a.send(&to, &selection), accept);
        sent.unwrap();
        assert_eq!(events[..2], [skipped("pics/empty"), Event::Nearby]);
        assert!(events.contains(&Event::FileFinished { path: "pics/x.jpg".into() }));
        assert_eq!(events.last(), Some(&Event::Finished));
        assert_eq!(fs::read(dest.join("pics/x.jpg")).unwrap(), b"xx");
    }

    #[tokio::test]
    async fn nothing_to_send_is_an_error() {
        let (a, mut b) = (node(), node());
        let empty = a.dir.path().join("empty");
        fs::create_dir(&empty).unwrap();
        let (sent, events) = a.send(&b.peer(), &[empty]).await;
        assert_eq!(sent, Err(NearbyError::NothingToSend));
        assert_eq!(events, [skipped("empty")]);
        assert_eq!(a.send(&b.peer(), &[]).await, (Err(NearbyError::NothingToSend), vec![]));
        assert_eq!(NearbyError::NothingToSend.to_string(), "There are no files to send.");
        assert!(b.rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn an_unreadable_selection_is_an_error() {
        let (a, b) = (node(), node());
        let (sent, events) = a.send(&b.peer(), &[a.dir.path().join("gone")]).await;
        let Err(NearbyError::Files(why)) = &sent else { panic!("{sent:?}") };
        assert!(!why.is_empty());
        assert!(sent.unwrap_err().to_string().starts_with("File problem: "));
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn a_send_cancelled_beforehand_does_nothing() {
        let (a, mut b) = (node(), node());
        let file = a.dir.path().join("a");
        fs::write(&file, b"x").unwrap();
        let (tx, _rx) = unbounded_channel();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let sent = a.nearby.send(&b.peer(), &[file], &tx, &cancel).await;
        assert_eq!(sent, Err(NearbyError::Cancelled));
        assert!(b.rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_device_that_registers_is_listed() {
        let mut a = node();
        let them = DeviceInfo { alias: "Them".into(), ..DeviceInfo::clone(&a.peer().info) };
        let them = DeviceInfo { fingerprint: "them".into(), port: Some(1234), ..them };
        let http = client::http().build().unwrap();
        let addr = ([127, 0, 0, 1], a.nearby.server.port()).into();
        let register = |me| client::register(&http, addr, None, me, LIMIT);
        let answer = register(&them).await.unwrap();
        assert_eq!(answer.info, *a.nearby.server.info());
        let list = a.nearby.devices();
        assert_eq!((list.len(), &list[0].info, list[0].port), (1, &them, 1234));
        let Ok(NearbyEvent::DeviceFound(p)) = a.rx.try_recv() else { panic!("not told") };
        assert_eq!(p.info, them);

        let ourselves = a.nearby.server.info();
        register(ourselves).await.unwrap();
        assert_eq!(a.nearby.devices().len(), 1);
        assert!(a.rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_taken_port_is_an_error_that_says_so() {
        let a = node();
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(a.nearby.server.port(), dir.path().into());
        let start = || Nearby::start_on(cfg.clone(), unbounded_channel().0, Network::nowhere());
        let e = start().err().expect("two on one port");
        assert_eq!(e.kind(), io::ErrorKind::AddrInUse);
        let port = cfg.port;
        assert_eq!(
            e.to_string(),
            format!("Port {port} is in use. If LocalSend is open, close it and try again.")
        );
        // Stopping gives the port back.
        timeout(LIMIT, a.nearby.stop()).await.unwrap();
        start().unwrap();
    }
}

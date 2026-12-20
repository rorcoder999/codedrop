//! Finding other devices: by UDP multicast, and by asking every address of the
//! local network when that finds nobody.
//!
//! Anyone on the network can send us datagrams, so what they make us do and
//! remember is limited.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::stream::{self, FuturesUnordered, StreamExt};
use socket2::{Domain, Protocol, SockRef, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::Notify;
use tokio::time::sleep;

use super::client::register;
use super::model::{Announcement, DeviceInfo};
use super::{lock, NearbyConfig, NearbyEvent, NearbyTx, Peer, DEFAULT_PORT};

/// LocalSend's multicast group.
const GROUP: Ipv4Addr = Ipv4Addr::new(224, 0, 0, 167);
/// LocalSend announces itself only when it starts. Its answers to our
/// announcements are what keeps it on our list, so this is well under `STAYS`.
const ANNOUNCE_EVERY: Duration = Duration::from_secs(25);
/// How long a device stays on the list without being heard.
const STAYS: Duration = Duration::from_secs(60);
/// Most devices remembered; beyond that the longest unheard one goes.
const MAX_DEVICES: usize = 256;
/// Larger datagrams are ignored; announcements have a few hundred bytes.
const MAX_DATAGRAM: usize = 4096;
/// No datagram is larger than this.
const ANY_DATAGRAM: usize = 64 * 1024;
/// Announcements being answered at the same time.
const MAX_REPLIES: usize = 16;
const REPLY_WAIT: Duration = Duration::from_secs(2);
/// How long a refresh waits for devices before it scans.
const SCAN_AFTER: Duration = Duration::from_secs(3);
const SCAN_WAIT: Duration = Duration::from_millis(500);
const SCANS_AT_ONCE: usize = 64;
/// Pause before trying again to open the socket.
const REOPEN_AFTER: Duration = Duration::from_secs(5);
/// Pause after a receive error, so a lasting one can't keep the CPU busy.
const RECOVER: Duration = Duration::from_millis(100);

/// The devices we have heard from. Whoever hears one adds it here.
pub(super) struct Devices {
    /// Our own fingerprint, which is never listed.
    own: String,
    tx: NearbyTx,
    /// By fingerprint.
    seen: Mutex<BTreeMap<String, Peer>>,
}

impl Devices {
    pub(super) fn new(own: String, tx: NearbyTx) -> Self {
        Devices { own, tx, seen: Mutex::default() }
    }

    /// Lists `peer` and tells the app, unless it is us.
    pub(super) fn found(&self, peer: Peer) {
        let id = &peer.info.fingerprint;
        if *id == self.own {
            return;
        }
        let mut seen = lock(&self.seen);
        if seen.len() >= MAX_DEVICES && !seen.contains_key(id) {
            let oldest = seen.iter().min_by_key(|(_, p)| p.last_seen).map(|(id, _)| id.clone());
            seen.remove(&oldest.expect("the list is full"));
        }
        seen.insert(id.clone(), peer.clone());
        drop(seen);
        let _ = self.tx.send(NearbyEvent::DeviceFound(peer));
    }

    pub(super) fn list(&self) -> Vec<Peer> {
        self.list_at(Instant::now())
    }

    fn list_at(&self, now: Instant) -> Vec<Peer> {
        let here = |p: &&Peer| now.saturating_duration_since(p.last_seen) <= STAYS;
        lock(&self.seen).values().filter(here).cloned().collect()
    }
}

/// What discovery works on: the real network, or in tests this machine alone.
pub(super) struct Network {
    /// Our IPv4 address on every usable interface, at this moment. May block.
    local: fn() -> Vec<Ipv4Addr>,
    /// UDP port we listen on.
    listen: u16,
    /// Where announcements go.
    group: SocketAddrV4,
    /// TCP port the scan tries.
    scan_port: u16,
}

impl Network {
    pub(super) fn real(cfg: &NearbyConfig) -> Self {
        Network {
            local: interface_addrs,
            listen: cfg.multicast_port,
            group: SocketAddrV4::new(GROUP, cfg.multicast_port),
            scan_port: if cfg.port == 0 { DEFAULT_PORT } else { cfg.port },
        }
    }

    /// No interface at all: nothing is sent.
    #[cfg(test)]
    pub(super) fn nowhere() -> Self {
        let group = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0);
        Network { local: Vec::new, listen: 0, group, scan_port: 0 }
    }
}

/// The IPv4 addresses of every interface that is up, except loopback.
/// Falls back to a UDP route probe (works on Android 11+ where Netlink is blocked).
fn interface_addrs() -> Vec<Ipv4Addr> {
    let mut addrs: Vec<Ipv4Addr> = netdev::get_interfaces()
        .iter()
        .filter(|i| i.is_up() && !i.is_loopback())
        .flat_map(|i| i.ipv4_addrs())
        .collect();
    if let Some(ip) = route_probe_ipv4() {
        if !addrs.contains(&ip) {
            addrs.push(ip);
        }
    }
    addrs
}

/// Finds the active outbound IPv4 address without Netlink (reliable on Android).
fn route_probe_ipv4() -> Option<Ipv4Addr> {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    sock.connect("8.8.8.8:80").ok()?;
    match sock.local_addr().ok()?.ip() {
        IpAddr::V4(ip) if !ip.is_loopback() && !ip.is_unspecified() => Some(ip),
        _ => None,
    }
}

/// Reads an announcement that came from `from`. `None` if it is our own or
/// makes no sense. The flag says whether the device wants to hear from us.
pub fn handle_datagram(bytes: &[u8], from: IpAddr, my_fingerprint: &str) -> Option<(Peer, bool)> {
    let Announcement { info, announce } = serde_json::from_slice(bytes).ok()?;
    (info.fingerprint != my_fingerprint).then(|| (Peer::seen(info, from), announce == Some(true)))
}

/// The other hosts of the /24 that `local` is in.
pub fn scan_targets(local: Ipv4Addr) -> Vec<Ipv4Addr> {
    let [a, b, c, own] = local.octets();
    (1..=254).filter(|d| *d != own).map(|d| Ipv4Addr::new(a, b, c, d)).collect()
}

/// The `scan_targets` of all our addresses, without repeats and without us.
fn all_targets(local: &[Ipv4Addr]) -> BTreeSet<Ipv4Addr> {
    let hosts = local.iter().flat_map(|ip| scan_targets(*ip));
    hosts.filter(|ip| !local.contains(ip)).collect()
}

/// Makes us known and keeps `devices` up to date while `run` is polled.
pub(super) struct Discovery {
    network: Network,
    me: DeviceInfo,
    devices: Arc<Devices>,
    http: reqwest::Client,
    /// Our addresses when we last announced ourselves.
    local: Mutex<Vec<Ipv4Addr>>,
    announce_now: Notify,
    search: Notify,
}

impl Discovery {
    pub(super) fn new(
        network: Network,
        me: DeviceInfo,
        devices: Arc<Devices>,
        http: reqwest::Client,
    ) -> Self {
        Discovery {
            network,
            me,
            devices,
            http,
            local: Mutex::default(),
            announce_now: Notify::new(),
            search: Notify::new(),
        }
    }

    pub(super) fn refresh(&self) {
        self.announce_now.notify_one();
        self.search.notify_one();
    }

    /// Never returns. Everything happens inside this future, so dropping it
    /// ends everything.
    pub(super) async fn run(&self) {
        let multicast = async {
            let socket = loop {
                match open(self.network.listen) {
                    Ok(socket) => break socket,
                    Err(_) => sleep(REOPEN_AFTER).await,
                }
            };
            tokio::join!(self.announce(&socket), self.listen(&socket))
        };
        // Trigger an initial fallback /24 scan if multicast finds nobody within 3 s.
        self.search.notify_one();
        // Works without multicast too: that is what the scan is for.
        tokio::join!(multicast, self.search());
    }

    /// Announces us now, regularly, and whenever asked.
    async fn announce(&self, socket: &UdpSocket) {
        loop {
            let local = self.local_addrs().await;
            let _ = socket.join_multicast_v4(*self.network.group.ip(), Ipv4Addr::UNSPECIFIED);
            for ip in &local {
                // Fails if joined already, or if the interface can't multicast.
                let _ = socket.join_multicast_v4(*self.network.group.ip(), *ip);
            }
            *lock(&self.local) = local;
            self.multicast(socket, true);
            tokio::select! {
                _ = sleep(ANNOUNCE_EVERY) => {}
                _ = self.announce_now.notified() => {}
            }
        }
    }

    async fn local_addrs(&self) -> Vec<Ipv4Addr> {
        tokio::task::spawn_blocking(self.network.local).await.unwrap_or_default()
    }

    /// Sends who we are out of every interface. `announce`: ask for answers.
    fn multicast(&self, socket: &UdpSocket, announce: bool) {
        let message = Announcement { info: self.me.clone(), announce: Some(announce) };
        let message = serde_json::to_vec(&message).expect("our JSON types serialise");
        let socket = SockRef::from(socket);
        let addrs = lock(&self.local).clone();
        if addrs.is_empty() {
            let _ = socket.send_to(&message, &self.network.group.into());
        } else {
            for ip in &addrs {
                // One that doesn't work must not keep the others from working.
                let _ = socket
                    .set_multicast_if_v4(ip)
                    .and_then(|()| socket.send_to(&message, &self.network.group.into()));
            }
        }
    }

    /// Takes in other devices' announcements and answers them.
    async fn listen(&self, socket: &UdpSocket) {
        let mut buf = vec![0; ANY_DATAGRAM];
        let mut replies = FuturesUnordered::new();
        let mut replying_to = HashSet::new();
        loop {
            tokio::select! {
                received = socket.recv_from(&mut buf) => {
                    let (n, from) = match received {
                        Ok((n, from)) if n <= MAX_DATAGRAM => (n, from.ip()),
                        Ok(_) => continue,
                        Err(_) => {
                            sleep(RECOVER).await;
                            continue;
                        }
                    };
                    let peer = handle_datagram(&buf[..n], from, &self.me.fingerprint);
                    let Some((peer, wants_reply)) = peer else { continue };
                    if wants_reply && replying_to.len() < MAX_REPLIES && replying_to.insert(from) {
                        let peer = peer.clone();
                        replies.push(async move {
                            self.reply(socket, &peer).await;
                            from
                        });
                    }
                    self.devices.found(peer);
                }
                Some(answered) = replies.next() => {
                    replying_to.remove(&answered);
                }
            }
        }
    }

    /// Tells `peer` about us: directly, or by multicast if that fails.
    async fn reply(&self, socket: &UdpSocket, peer: &Peer) {
        let addr = SocketAddr::new(peer.ip, peer.port);
        let protocol = peer.info.protocol.as_deref();
        match register(&self.http, addr, protocol, &self.me, REPLY_WAIT).await {
            Ok(peer) => self.devices.found(peer),
            Err(_) => self.multicast(socket, false),
        }
    }

    /// After each `refresh`: scans if nobody turns up.
    async fn search(&self) {
        loop {
            self.search.notified().await;
            sleep(SCAN_AFTER).await;
            if self.devices.list().is_empty() {
                self.scan().await;
            }
            // A refresh during the search was part of it.
            tokio::select! {
                biased;
                _ = self.search.notified() => {}
                _ = std::future::ready(()) => {}
            }
        }
    }

    /// Introduces us to every host of the /24s we are in.
    async fn scan(&self) {
        stream::iter(all_targets(&self.local_addrs().await))
            .for_each_concurrent(SCANS_AT_ONCE, |ip| async move {
                let addr = SocketAddr::from((ip, self.network.scan_port));
                if let Ok(peer) = register(&self.http, addr, None, &self.me, SCAN_WAIT).await {
                    self.devices.found(peer);
                }
            })
            .await;
    }
}

/// Opens the socket for announcements. Others, like the LocalSend app, may
/// have the same port open.
fn open(port: u16) -> io::Result<UdpSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port).into())?;
    UdpSocket::from_std(socket.into())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::http::StatusCode;
    use axum::Router;
    use tempfile::TempDir;
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
    use tokio::time::timeout;

    use super::*;
    use crate::localsend::model::DeviceType;
    use crate::localsend::{Nearby, NearbyConfig};

    /// Generous: only a hang gets this far.
    const LIMIT: Duration = Duration::from_secs(60);
    const LOCALHOST: Ipv4Addr = Ipv4Addr::LOCALHOST;

    // -------------------------------------------------------------- helpers

    fn info(fingerprint: &str) -> DeviceInfo {
        DeviceInfo {
            alias: "Pixel".into(),
            version: "2.0".into(),
            device_model: None,
            device_type: None,
            fingerprint: fingerprint.into(),
            port: None,
            protocol: None,
            download: None,
        }
    }

    fn datagram(fingerprint: &str, port: u16, announce: bool) -> Vec<u8> {
        let (port, protocol) = (Some(port), Some("http".into()));
        let info = DeviceInfo { port, protocol, ..info(fingerprint) };
        serde_json::to_vec(&Announcement { info, announce: Some(announce) }).unwrap()
    }

    /// A running `Nearby` whose network is this machine alone: its one
    /// interface is loopback, and what it multicasts goes to `air`.
    struct Rig {
        nearby: Nearby,
        rx: UnboundedReceiver<NearbyEvent>,
        air: UdpSocket,
        /// Where it listens for announcements.
        ear: SocketAddr,
        _data: TempDir,
    }

    async fn rig(scan_port: u16) -> Rig {
        let free = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).unwrap();
        let listen = free.local_addr().unwrap().port();
        drop(free);
        rig_on(listen, scan_port).await
    }

    async fn rig_on(listen: u16, scan_port: u16) -> Rig {
        let air = UdpSocket::bind((LOCALHOST, 0)).await.unwrap();
        let SocketAddr::V4(group) = air.local_addr().unwrap() else { unreachable!() };
        let data = tempfile::tempdir().unwrap();
        let cfg = NearbyConfig {
            alias: "Rig".into(),
            device_model: "CodeDrop · Windows".into(),
            device_type: DeviceType::Desktop,
            port: 0,
            multicast_port: 0,
            data_dir: data.path().into(),
        };
        let network = Network { local: || vec![LOCALHOST], listen, group, scan_port };
        let (tx, rx) = unbounded_channel();
        let nearby = Nearby::start_on(cfg, tx, network).unwrap();
        Rig { nearby, rx, air, ear: (LOCALHOST, listen).into(), _data: data }
    }

    impl Rig {
        /// The next thing it multicasts.
        async fn heard(&self) -> Announcement {
            let mut buf = [0; 2048];
            let n = timeout(LIMIT, self.air.recv(&mut buf)).await.expect("silence").unwrap();
            serde_json::from_slice(&buf[..n]).unwrap()
        }

        async fn found(&mut self) -> Peer {
            match timeout(LIMIT, self.rx.recv()).await.expect("nobody found").unwrap() {
                NearbyEvent::DeviceFound(p) => p,
                other => panic!("unexpected {other:?}"),
            }
        }

        /// Sends it a datagram, as `from`.
        async fn tell(&self, from: Ipv4Addr, bytes: &[u8]) {
            let socket = UdpSocket::bind((from, 0)).await.unwrap();
            socket.send_to(bytes, self.ear).await.unwrap();
        }
    }

    /// Lets `time` pass at once for everything that is already waiting.
    async fn skip(time: Duration) {
        for _ in 0..10 {
            tokio::task::yield_now().await; // lets started work begin to wait
        }
        tokio::time::pause();
        tokio::time::advance(time + Duration::from_millis(5)).await;
        tokio::time::resume();
    }

    /// A moment in which something that shouldn't happen would.
    async fn moment() {
        sleep(Duration::from_millis(100)).await;
    }

    async fn until(what: impl Fn() -> bool) {
        let wait = async {
            while !what() {
                sleep(Duration::from_millis(5)).await;
            }
        };
        timeout(LIMIT, wait).await.expect("never happened");
    }

    /// Plain-http device on every loopback address that answers `register` with
    /// `answer`. Returns its port and the bodies it got.
    async fn device<F, R>(answer: F) -> (u16, UnboundedReceiver<DeviceInfo>)
    where
        F: Fn() -> R + Clone + Send + Sync + 'static,
        R: std::future::Future<Output = (StatusCode, String)> + Send + 'static,
    {
        let (tx, calls) = unbounded_channel();
        let register = move |body: axum::body::Bytes| {
            let _ = tx.send(serde_json::from_slice(&body).unwrap());
            answer()
        };
        let app =
            Router::new().route("/api/localsend/v2/register", axum::routing::post(register));
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { axum::serve(listener, app).await });
        (port, calls)
    }

    fn says(info: &DeviceInfo) -> String {
        serde_json::to_string(info).unwrap()
    }

    /// Counts the connections to a port, on every loopback address, and closes
    /// them.
    async fn turnstile() -> (u16, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let count = Arc::new(AtomicUsize::new(0));
        let counter = count.clone();
        tokio::spawn(async move {
            while listener.accept().await.is_ok() {
                counter.fetch_add(1, Ordering::SeqCst);
            }
        });
        (port, count)
    }

    // ------------------------------------------------------------ datagrams

    #[test]
    fn ignores_self_and_junk() {
        let me = "f".repeat(64);
        let own = format!(
            r#"{{"alias":"me","version":"2.1","fingerprint":"{me}","port":53317,"protocol":"https","announce":true}}"#
        );
        assert!(handle_datagram(own.as_bytes(), "10.0.0.5".parse().unwrap(), &me).is_none());
        assert!(handle_datagram(b"not json", "10.0.0.5".parse().unwrap(), &me).is_none());
    }

    #[test]
    fn announcement_needs_reply_response_does_not() {
        let other = r#"{"alias":"Pixel","version":"2.0","fingerprint":"o","port":53317,"protocol":"https","announce":true}"#;
        let (p, reply) =
            handle_datagram(other.as_bytes(), "10.0.0.7".parse().unwrap(), "me").unwrap();
        assert!(reply);
        assert_eq!(p.info.alias, "Pixel");
        assert_eq!(p.port, 53317);
        assert_eq!(p.ip, IpAddr::from([10, 0, 0, 7]));
        let resp = other.replace("\"announce\":true", "\"announce\":false");
        assert!(!handle_datagram(resp.as_bytes(), "10.0.0.7".parse().unwrap(), "me").unwrap().1);
    }

    #[test]
    fn scan_targets_skip_self_and_edges() {
        let t = scan_targets("192.168.1.10".parse().unwrap());
        assert_eq!(t.len(), 253);
        assert!(!t.contains(&"192.168.1.10".parse().unwrap()));
        assert!(
            !t.contains(&"192.168.1.0".parse().unwrap())
                && !t.contains(&"192.168.1.255".parse().unwrap())
        );
    }

    #[test]
    fn several_interfaces_are_scanned_without_repeats() {
        let local = ["10.0.0.1", "10.0.0.2", "10.0.7.1"].map(|ip| ip.parse().unwrap());
        let t = all_targets(&local);
        assert_eq!(t.len(), 252 + 253);
        assert!(!local.iter().any(|ip| t.contains(ip)));
    }

    #[test]
    fn loopback_is_not_a_network() {
        assert!(!interface_addrs().iter().any(|ip| ip.is_loopback()));
    }

    // ---------------------------------------------------------- device list

    fn peer(fingerprint: &str, last_octet: u8, last_seen: Instant) -> Peer {
        let ip = IpAddr::from([10, 0, 0, last_octet]);
        Peer { info: info(fingerprint), ip, port: 53317, last_seen }
    }

    fn devices() -> (Devices, UnboundedReceiver<NearbyEvent>) {
        let (tx, rx) = unbounded_channel();
        (Devices::new("me".into(), tx), rx)
    }

    #[test]
    fn devices_expire_after_a_minute() {
        let (devices, _rx) = devices();
        let start = Instant::now();
        let secs = |s| start + Duration::from_secs(s);
        devices.found(peer("a", 1, start));
        devices.found(peer("b", 2, secs(30)));
        let at = |now| -> Vec<String> {
            devices.list_at(now).into_iter().map(|p| p.info.fingerprint).collect()
        };
        assert_eq!(at(secs(60)), ["a", "b"]);
        assert_eq!(at(secs(61)), ["b"]);
        // Heard again: back on the list.
        devices.found(peer("a", 1, secs(61)));
        assert_eq!(at(secs(61)), ["a", "b"]);
    }

    #[test]
    fn a_device_is_listed_once_and_never_is_us() {
        let (devices, mut rx) = devices();
        let now = Instant::now();
        devices.found(peer("a", 1, now));
        devices.found(peer("a", 2, now));
        devices.found(peer("me", 3, now));
        let list = devices.list();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].ip, IpAddr::from([10, 0, 0, 2])); // where it was last
        let told: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(told.len(), 2, "{told:?}");
    }

    #[test]
    fn only_so_many_devices_are_remembered() {
        let (devices, _rx) = devices();
        let start = Instant::now();
        for i in 0..MAX_DEVICES {
            // `5` is the oldest.
            let age = if i == 5 { 0 } else { 1 + i as u64 };
            devices.found(peer(&i.to_string(), 1, start + Duration::from_millis(age)));
        }
        let later = start + Duration::from_secs(1);
        devices.found(peer("7", 1, later)); // known already: nobody has to go
        assert_eq!(devices.list().len(), MAX_DEVICES);
        devices.found(peer("new", 1, later));
        let list = devices.list();
        assert_eq!(list.len(), MAX_DEVICES);
        assert!(list.iter().any(|p| p.info.fingerprint == "new"));
        assert!(!list.iter().any(|p| p.info.fingerprint == "5"));
    }

    // ------------------------------------------------- announcing, replying

    #[tokio::test]
    async fn announces_at_start_then_every_25_s_and_on_refresh() {
        let rig = rig(0).await;
        let first = rig.heard().await;
        assert_eq!(first.announce, Some(true));
        assert_eq!(first.info, *rig.nearby.server.info());
        assert_eq!(first.info.port, Some(rig.nearby.server.port()));

        skip(Duration::from_secs(24)).await;
        moment().await;
        assert!(rig.air.try_recv(&mut [0; 2048]).is_err());
        skip(Duration::from_secs(1)).await;
        let now = Duration::from_secs(10);
        assert_eq!(timeout(now, rig.heard()).await.expect("not at 25 s"), first);

        rig.nearby.refresh();
        assert_eq!(rig.heard().await, first);
    }

    #[tokio::test]
    async fn announcement_is_answered_with_register() {
        // Like LocalSend, the answer has neither port nor protocol.
        let (port, mut calls) = device(|| async { (StatusCode::OK, says(&info("phone"))) }).await;
        let mut rig = rig(0).await;
        rig.heard().await;

        rig.tell(LOCALHOST, &datagram("phone", port, false)).await;
        assert_eq!(rig.found().await.info.fingerprint, "phone");
        rig.tell(LOCALHOST, &datagram("phone", port, true)).await;
        let got = timeout(LIMIT, calls.recv()).await.unwrap().unwrap();
        assert_eq!(got, *rig.nearby.server.info());
        rig.found().await; // heard again
        let answered = rig.found().await;
        assert_eq!((answered.port, answered.ip), (port, LOCALHOST.into()));
        assert_eq!(answered.info.protocol.as_deref(), Some("http"));
        assert!(calls.try_recv().is_err(), "a reply isn't answered");
        assert_eq!(rig.nearby.devices().len(), 1);
    }

    #[tokio::test]
    async fn failed_register_is_answered_by_multicast() {
        let mut rig = rig(0).await;
        let announced = rig.heard().await;
        let endless = " ".repeat(65 * 1024) + &serde_json::to_string(&info("phone")).unwrap();
        for (status, body) in
            [(500, says(&info("phone"))), (200, "not json".into()), (200, endless)]
        {
            let answer = (StatusCode::from_u16(status).unwrap(), body);
            let (port, _calls) = device(move || std::future::ready(answer.clone())).await;
            rig.tell(LOCALHOST, &datagram("phone", port, true)).await;
            let reply = rig.heard().await;
            assert_eq!(reply.announce, Some(false));
            assert_eq!(reply.info, announced.info);
            rig.found().await;
            assert!(rig.rx.try_recv().is_err(), "a bad answer isn't a device");
        }
    }

    #[tokio::test]
    async fn starts_without_multicast_and_keeps_trying() {
        let taken = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).unwrap();
        let rig = rig_on(taken.local_addr().unwrap().port(), 0).await;
        moment().await;
        assert!(rig.air.try_recv(&mut [0; 2048]).is_err());
        drop(taken);
        skip(REOPEN_AFTER).await;
        assert_eq!(rig.heard().await.announce, Some(true));
    }

    #[tokio::test]
    async fn replies_are_limited() {
        let (port, mut calls) = device(std::future::pending).await;
        let mut rig = rig(0).await;
        rig.heard().await;
        // One at a time to the same address.
        for i in 0..3 {
            rig.tell(LOCALHOST, &datagram(&format!("same {i}"), port, true)).await;
            rig.found().await;
        }
        // 16 in all.
        for i in 2..22 {
            let from = Ipv4Addr::new(127, 0, 0, i);
            rig.tell(from, &datagram(&format!("other {i}"), port, true)).await;
            assert_eq!(rig.found().await.ip, from);
        }
        for _ in 0..16 {
            timeout(LIMIT, calls.recv()).await.unwrap().unwrap();
        }
        moment().await;
        assert!(calls.try_recv().is_err());
        assert_eq!(rig.nearby.devices().len(), 23);

        // After 2 s they are given up, and there is room again.
        skip(REPLY_WAIT).await;
        for _ in 0..16 {
            assert_eq!(rig.heard().await.announce, Some(false));
        }
        rig.tell(LOCALHOST, &datagram("late", port, true)).await;
        timeout(LIMIT, calls.recv()).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn junk_and_oversized_datagrams_change_nothing() {
        let mut rig = rig(0).await;
        rig.heard().await;
        let mut big = datagram("big", 1, false);
        big.resize(MAX_DATAGRAM + 1, b' '); // still valid JSON
        let huge = vec![b' '; 60_000];
        for bytes in [&b"junk"[..], b"", &big, &huge, &datagram("ok", 1, false)] {
            rig.tell(LOCALHOST, bytes).await;
        }
        assert_eq!(rig.found().await.info.fingerprint, "ok");
    }

    // ------------------------------------------------------------- scanning

    #[tokio::test]
    async fn refresh_scans_every_host_once_even_when_asked_twice() {
        let (port, count) = turnstile().await;
        let seen = || count.load(Ordering::SeqCst);
        let rig = rig(port).await;
        rig.heard().await;
        rig.nearby.refresh();
        skip(Duration::from_secs(2)).await;
        rig.nearby.refresh();
        moment().await;
        assert_eq!(seen(), 0);
        skip(Duration::from_secs(1)).await;
        until(|| seen() > 0).await;
        rig.nearby.refresh();
        until(|| seen() == 253).await;

        moment().await; // the scan is over
        skip(SCAN_AFTER).await;
        moment().await;
        assert_eq!(seen(), 253);

        rig.nearby.refresh();
        skip(SCAN_AFTER).await;
        until(|| seen() == 2 * 253).await;
    }

    #[tokio::test]
    async fn no_scan_when_someone_is_there() {
        let (port, count) = turnstile().await;
        let mut rig = rig(port).await;
        rig.heard().await;
        rig.nearby.refresh();
        rig.tell(LOCALHOST, &datagram("phone", 1, false)).await;
        rig.found().await;
        skip(SCAN_AFTER).await;
        moment().await;
        assert_eq!(count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn the_scan_finds_a_device_over_https() {
        let mut other = rig(0).await;
        let port = other.nearby.server.port();
        let mut rig = rig(port).await;
        rig.heard().await;
        rig.nearby.refresh();
        skip(SCAN_AFTER).await;
        let found = rig.found().await;
        assert_eq!(found.info, *other.nearby.server.info());
        assert_eq!(found.port, port);
        // That told it about us too, with the port we really have.
        let us = other.found().await;
        assert_eq!(us.info, *rig.nearby.server.info());
        assert_eq!(us.port, rig.nearby.server.port());
        assert_eq!(other.nearby.devices().len(), 1);
    }

    #[tokio::test]
    async fn stopping_or_dropping_ends_a_running_scan() {
        for stop in [true, false] {
            // Never answers: the scan takes 253 / 64 × 500 ms.
            let silent = tokio::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0)).await.unwrap();
            let rig = rig(silent.local_addr().unwrap().port()).await;
            rig.heard().await;
            let weak = Arc::downgrade(&rig.nearby.discovery);
            rig.nearby.refresh();
            skip(SCAN_AFTER).await;
            let (_held, _) = timeout(LIMIT, silent.accept()).await.unwrap().unwrap();
            let ear = rig.ear;
            if stop {
                timeout(LIMIT, rig.nearby.stop()).await.unwrap();
                assert!(weak.upgrade().is_none(), "still running");
            } else {
                drop(rig.nearby);
                until(|| weak.upgrade().is_none()).await;
            }
            std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, ear.port())).unwrap();
        }
    }
}

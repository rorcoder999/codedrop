//! Nearby mode (LocalSend v2) over loopback: our client against our server,
//! raw HTTP against our server, and our client against fake peers.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Router;
use codedrop_core::events::{Event, EventTx};
use codedrop_core::localsend::cert::load_or_create;
use codedrop_core::localsend::client::{self, send_to, NearbyError};
use codedrop_core::localsend::model::{
    DeviceInfo, DeviceType, LsFile, PrepareUploadRequest, PrepareUploadResponse,
};
use codedrop_core::localsend::server::{serve, ServerHandle};
use codedrop_core::localsend::{IncomingRequest, Nearby, NearbyConfig, NearbyEvent, Peer};
use codedrop_core::scan::scan;
use codedrop_core::wire::Outgoing;
use rand::RngCore;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::sync::mpsc::{self, unbounded_channel, UnboundedReceiver};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

/// Generous: only a hang gets this far.
const LIMIT: Duration = Duration::from_secs(60);
const MIB: usize = 1024 * 1024;
const API: &str = "/api/localsend/v2";

// ---------------------------------------------------------------- helpers

struct Node {
    server: ServerHandle,
    rx: UnboundedReceiver<NearbyEvent>,
    dest: TempDir,
    _data: TempDir,
}

fn config(alias: &str, data: &TempDir) -> NearbyConfig {
    NearbyConfig {
        alias: alias.into(),
        device_model: "CodeDrop · Windows".into(),
        device_type: DeviceType::Desktop,
        port: 0,
        multicast_port: 0,
        data_dir: data.path().into(),
    }
}

fn node(alias: &str) -> Node {
    let data = tempfile::tempdir().unwrap();
    let cfg = config(alias, &data);
    let identity = load_or_create(&cfg.data_dir).unwrap();
    let (tx, rx) = unbounded_channel();
    Node {
        server: serve(&cfg, &identity, tx).unwrap(),
        rx,
        dest: tempfile::tempdir().unwrap(),
        _data: data,
    }
}

impl Node {
    fn peer(&self) -> Peer {
        peer(self.server.info().clone(), self.server.port())
    }

    async fn incoming(&mut self) -> IncomingRequest {
        match timeout(LIMIT, self.rx.recv()).await.expect("no request came").unwrap() {
            NearbyEvent::Incoming(r) => r,
            NearbyEvent::DeviceFound(p) => panic!("unexpected {p:?}"),
        }
    }

    /// Nothing was reported to the app.
    fn quiet(&mut self) -> bool {
        self.rx.try_recv().is_err()
    }

    /// Waits for a request and accepts it into `self.dest`.
    async fn accept(&mut self) -> Receiving {
        let request = self.incoming().await;
        let (tx, events) = unbounded_channel();
        let cancel = CancellationToken::new();
        request.accept(self.dest.path().into(), tx, cancel.clone());
        Receiving { events, cancel }
    }

    fn url(&self, route: &str) -> String {
        format!("https://127.0.0.1:{}{API}/{route}", self.server.port())
    }

    /// Sends a raw `prepare-upload` and accepts it.
    async fn start(&mut self, files: &[LsFile]) -> (PrepareUploadResponse, Receiving) {
        let request = prepare(&http(), self, files);
        let (answer, receiving) = tokio::join!(request, self.accept());
        assert_eq!(answer.status(), 200);
        (serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap(), receiving)
    }

    fn upload(
        &self,
        http: &reqwest::Client,
        session: &PrepareUploadResponse,
        id: &str,
    ) -> reqwest::RequestBuilder {
        self.upload_with(http, &session.session_id, id, &session.files[id])
    }

    fn upload_with(
        &self,
        http: &reqwest::Client,
        session: &str,
        id: &str,
        token: &str,
    ) -> reqwest::RequestBuilder {
        http.post(self.url("upload")).query(&[
            ("sessionId", session),
            ("fileId", id),
            ("token", token),
        ])
    }

    /// Whether a new sender could ask now.
    async fn is_free(&self) -> bool {
        status(http().post(self.url("prepare-upload")).body(offer(&[]))).await == 204
    }
}

struct Receiving {
    events: UnboundedReceiver<Event>,
    cancel: CancellationToken,
}

impl Receiving {
    async fn next(&mut self) -> Event {
        timeout(LIMIT, self.events.recv()).await.expect("no event came").expect("events ended")
    }

    /// Waits until some file bytes are in.
    async fn progress(&mut self) {
        while !matches!(self.next().await, Event::Progress { done, .. } if done > 0) {}
    }

    /// Every remaining event; the channel must close after the last one.
    async fn rest(&mut self) -> Vec<Event> {
        timeout(LIMIT, async {
            let mut all = Vec::new();
            while let Some(e) = self.events.recv().await {
                all.push(e);
            }
            all
        })
        .await
        .expect("the transfer never ended")
    }
}

fn peer(info: DeviceInfo, port: u16) -> Peer {
    Peer { info, ip: Ipv4Addr::LOCALHOST.into(), port, last_seen: Instant::now() }
}

fn me() -> DeviceInfo {
    DeviceInfo {
        alias: "Tester".into(),
        version: "2.1".into(),
        device_model: Some("Pixel 8".into()),
        device_type: Some(DeviceType::Mobile),
        fingerprint: "tester".into(),
        port: None,
        protocol: Some("https".into()),
        download: Some(false),
    }
}

fn http() -> reqwest::Client {
    client::test_http().build().unwrap()
}

fn ls_file(name: &str, size: u64) -> LsFile {
    LsFile {
        id: "ignored".into(),
        file_name: name.into(),
        size,
        file_type: "application/octet-stream".into(),
        sha256: None,
        preview: None,
        metadata: None,
    }
}

/// A `prepare-upload` body. Files get the ids `f0`, `f1`, ...
fn offer(files: &[LsFile]) -> Vec<u8> {
    let files: BTreeMap<String, LsFile> =
        files.iter().enumerate().map(|(i, f)| (format!("f{i}"), f.clone())).collect();
    serde_json::to_vec(&PrepareUploadRequest { info: me(), files }).unwrap()
}

fn prepare(
    http: &reqwest::Client,
    to: &Node,
    files: &[LsFile],
) -> impl std::future::Future<Output = reqwest::Response> + Send + 'static {
    let request = http.post(to.url("prepare-upload")).body(offer(files)).send();
    async move { request.await.unwrap() }
}

/// A request body fed by hand; it ends when the feeder is dropped.
fn fed_body() -> (mpsc::Sender<Vec<u8>>, reqwest::Body) {
    let (tx, rx) = mpsc::channel::<Vec<u8>>(1);
    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|b| (Ok::<_, std::io::Error>(b), rx))
    });
    (tx, reqwest::Body::wrap_stream(stream))
}

type Upload = tokio::task::JoinHandle<reqwest::Result<u16>>;

/// Starts uploading file `id`, announcing `size` bytes, fed by hand.
fn begin_upload(
    to: &Node,
    session: &PrepareUploadResponse,
    id: &str,
    size: usize,
) -> (mpsc::Sender<Vec<u8>>, Upload) {
    let (feed, body) = fed_body();
    let request = to.upload(&http(), session, id).header("content-length", size).body(body).send();
    (feed, tokio::spawn(async move { request.await.map(|r| r.status().as_u16()) }))
}

async fn joined<T>(task: tokio::task::JoinHandle<T>) -> T {
    timeout(LIMIT, task).await.expect("task hangs").unwrap()
}

async fn status(r: reqwest::RequestBuilder) -> u16 {
    timeout(LIMIT, r.send()).await.expect("no answer").unwrap().status().as_u16()
}

fn random(n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n];
    rand::thread_rng().fill_bytes(&mut v);
    v
}

/// Every file under `dir`, relative and `/`-separated, sorted.
fn files_in(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                found.push(p.strip_prefix(dir).unwrap().to_string_lossy().replace('\\', "/"));
            }
        }
    }
    found.sort();
    found
}

/// Writes `files` under a fresh directory and scans `select` (relative to it).
fn outgoing(files: &[(&str, &[u8])], select: &[&str]) -> (TempDir, Outgoing) {
    let src = tempfile::tempdir().unwrap();
    for (rel, data) in files {
        let p = src.path().join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, data).unwrap();
    }
    let select: Vec<PathBuf> = select.iter().map(|s| src.path().join(s)).collect();
    let out = scan(&select).unwrap();
    (src, out)
}

fn events() -> (EventTx, UnboundedReceiver<Event>) {
    unbounded_channel()
}

fn drain(rx: &mut UnboundedReceiver<Event>) -> Vec<Event> {
    std::iter::from_fn(|| rx.try_recv().ok()).collect()
}

async fn send(to: &Peer, out: &Outgoing) -> (Result<(), NearbyError>, Vec<Event>) {
    let (tx, mut rx) = events();
    let r = timeout(LIMIT, send_to(to, &me(), out, &tx, &CancellationToken::new())).await;
    (r.expect("send_to hangs"), drain(&mut rx))
}

fn finished(events: &[Event]) -> Vec<String> {
    let mut paths: Vec<String> = events
        .iter()
        .filter_map(|e| match e {
            Event::FileFinished { path } => Some(path.clone()),
            _ => None,
        })
        .collect();
    paths.sort();
    paths
}

fn failed(events: &[Event]) -> Vec<(String, String)> {
    events
        .iter()
        .filter_map(|e| match e {
            Event::FileFailed { path, reason } => Some((path.clone(), reason.clone())),
            _ => None,
        })
        .collect()
}

fn count(events: &[Event], e: Event) -> usize {
    events.iter().filter(|x| **x == e).count()
}

/// Lets `secs` seconds pass in a moment; network traffic still gets through.
async fn fast_forward(secs: u64) {
    for _ in 0..secs.div_ceil(5) {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::time::resume();
        sleep(Duration::from_millis(20)).await;
    }
}

/// A peer that isn't ours, over plain http. `answer` gets the route
/// (`upload`, ...) and the request.
async fn fake_peer<F, R>(answer: F) -> Peer
where
    F: Fn(String, Request) -> R + Clone + Send + Sync + 'static,
    R: std::future::Future<Output = axum::response::Response> + Send + 'static,
{
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = Router::new().fallback(move |r: Request| {
        let route = r.uri().path().strip_prefix(API).unwrap().trim_start_matches('/').to_string();
        answer(route, r)
    });
    tokio::spawn(async move { axum::serve(listener, app).await });
    peer(DeviceInfo { protocol: Some("http".into()), ..me() }, port)
}

/// A `prepare-upload` answer accepting `ids`.
fn accepting(ids: &[&str]) -> axum::response::Response {
    let files = ids.iter().map(|i| (i.to_string(), format!("token {i}"))).collect();
    let r = PrepareUploadResponse { session_id: "the session".into(), files };
    serde_json::to_string(&r).unwrap().into_response()
}

/// Accepts file `0`, never reads its upload (`started` fires when it comes)
/// and records every call.
async fn peer_that_never_reads() -> (Peer, UnboundedReceiver<()>, Arc<Mutex<Vec<String>>>) {
    let (started_tx, started) = unbounded_channel();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = calls.clone();
    let peer = fake_peer(move |route, r| {
        log.lock().unwrap().push(format!("{route}?{}", r.uri().query().unwrap_or_default()));
        let started = started_tx.clone();
        async move {
            match route.as_str() {
                "prepare-upload" => accepting(&["0"]),
                "upload" => {
                    let _ = started.send(());
                    let _unread = r;
                    std::future::pending().await
                }
                _ => StatusCode::OK.into_response(),
            }
        }
    })
    .await;
    (peer, started, calls)
}

// ---------------------------------------------------- our client, our server

#[tokio::test]
async fn nearby_send_receive_bit_exact() {
    let mut b = node("B");
    let big = random(5 * MIB + 17);
    let files: &[(&str, &[u8])] =
        &[("Photos/😀.jpg", &big), ("Photos/फ़ोटो/empty.bin", b""), ("note.txt", b"hi")];
    let (_src, out) = outgoing(files, &["Photos", "note.txt"]);

    let to = b.peer();
    let ((sent, sender), mut receiving) = tokio::join!(send(&to, &out), b.accept());
    sent.unwrap();
    // The next sender can ask as soon as this one is done.
    assert!(b.is_free().await);

    let names = ["Photos/फ़ोटो/empty.bin", "Photos/😀.jpg", "note.txt"];
    assert_eq!(files_in(b.dest.path()), names);
    for (rel, data) in files {
        assert_eq!(std::fs::read(b.dest.path().join(rel)).unwrap(), *data, "{rel}");
    }
    let all = out.offer.total_size();
    for events in [sender, receiving.rest().await] {
        assert_eq!(events[0], Event::Nearby);
        assert_eq!(count(&events, Event::Nearby), 1);
        assert_eq!(finished(&events), names);
        assert!(failed(&events).is_empty());
        assert_eq!(events.last(), Some(&Event::Finished));
        assert_eq!(count(&events, Event::Finished), 1);
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::Progress { done, total, .. } if (*done, *total) == (all, all))));
    }
}

#[tokio::test]
async fn request_shows_who_and_what() {
    let mut b = node("B");
    let request = tokio::spawn(prepare(&http(), &b, &[ls_file("a/b.txt", 7)]));
    let r = b.incoming().await;
    assert_eq!((r.from.alias.as_str(), r.ip), ("Tester", IpAddr::from(Ipv4Addr::LOCALHOST)));
    // The id is the key in the offer's map, whatever the file itself says.
    assert_eq!((r.files[0].id.as_str(), r.files[0].file_name.as_str()), ("f0", "a/b.txt"));
    assert!(!r.is_codedrop());
    r.decline();
    assert_eq!(joined(request).await.status(), 403);

    let a = node("A");
    let (_src, out) = outgoing(&[("x", b"x")], &["x"]);
    let to = b.peer();
    let (tx, _rx) = events();
    let cancel = CancellationToken::new();
    let (r, ()) = tokio::join!(send_to(&to, a.server.info(), &out, &tx, &cancel), async {
        let r = b.incoming().await;
        assert!(r.is_codedrop());
        assert_eq!(r.from.port, Some(a.server.port()));
        // Dropping it unanswered declines it.
    });
    assert_eq!(r, Err(NearbyError::Declined));
}

#[tokio::test]
async fn same_name_files_both_arrive_nearby() {
    let mut b = node("B");
    let files: &[(&str, &[u8])] = &[("one/a.txt", b"first"), ("two/a.txt", b"second")];
    let (_src, out) = outgoing(files, &["one/a.txt", "two/a.txt"]);
    let to = b.peer();
    let (sent, mut receiving) = tokio::join!(send(&to, &out), b.accept());
    sent.0.unwrap();
    assert_eq!(files_in(b.dest.path()), ["a (1).txt", "a.txt"]);
    assert_eq!(std::fs::read(b.dest.path().join("a.txt")).unwrap(), b"first");
    assert_eq!(std::fs::read(b.dest.path().join("a (1).txt")).unwrap(), b"second");
    assert_eq!(finished(&receiving.rest().await), ["a (1).txt", "a.txt"]);
}

#[tokio::test]
async fn existing_files_are_kept_and_old_parts_start_over() {
    let mut b = node("B");
    let dest = b.dest.path().to_path_buf();
    std::fs::write(dest.join("a.txt"), b"mine").unwrap();
    std::fs::write(dest.join("b.txt.codedrop-part"), b"left over").unwrap();
    let files: &[(&str, &[u8])] = &[("a.txt", b"theirs"), ("b.txt", b"complete file")];
    let (_src, out) = outgoing(files, &["a.txt", "b.txt"]);
    let to = b.peer();
    let (sent, _receiving) = tokio::join!(send(&to, &out), b.accept());
    sent.0.unwrap();
    assert_eq!(files_in(&dest), ["a (1).txt", "a.txt", "b.txt"]);
    assert_eq!(std::fs::read(dest.join("a.txt")).unwrap(), b"mine");
    assert_eq!(std::fs::read(dest.join("a (1).txt")).unwrap(), b"theirs");
    assert_eq!(std::fs::read(dest.join("b.txt")).unwrap(), b"complete file");
}

#[tokio::test]
async fn part_held_by_another_transfer_gets_a_new_name() {
    let mut b = node("B");
    let held = std::fs::File::create(b.dest.path().join("a.txt.codedrop-part")).unwrap();
    fs4::FileExt::lock(&held).unwrap();
    let (_src, out) = outgoing(&[("a.txt", b"data")], &["a.txt"]);
    let to = b.peer();
    let (sent, mut receiving) = tokio::join!(send(&to, &out), b.accept());
    sent.0.unwrap();
    assert_eq!(files_in(b.dest.path()), ["a (1).txt", "a.txt.codedrop-part"]);
    assert_eq!(std::fs::read(b.dest.path().join("a (1).txt")).unwrap(), b"data");
    assert_eq!(held.metadata().unwrap().len(), 0);
    assert_eq!(finished(&receiving.rest().await), ["a (1).txt"]);
}

#[tokio::test]
async fn decline_is_403_and_maps_to_declined() {
    let mut b = node("B");
    let (_src, out) = outgoing(&[("a.txt", b"x")], &["a.txt"]);
    let to = b.peer();
    let ((sent, events), ()) =
        tokio::join!(send(&to, &out), async { b.incoming().await.decline() });
    assert_eq!(sent, Err(NearbyError::Declined));
    assert_eq!(events, [Event::Nearby]);
    assert!(b.is_free().await);
}

#[tokio::test]
async fn answering_needs_no_async_context() {
    let mut b = node("B");
    let asking = tokio::spawn(prepare(&http(), &b, &[ls_file("a", 1)]));
    let request = b.incoming().await;
    std::thread::spawn(move || request.decline()).join().unwrap();
    assert_eq!(joined(asking).await.status(), 403);

    let asking = tokio::spawn(prepare(&http(), &b, &[ls_file("a", 1)]));
    let request = b.incoming().await;
    let dest = b.dest.path().to_path_buf();
    let (tx, _rx) = events();
    std::thread::spawn(move || request.accept(dest, tx, CancellationToken::new())).join().unwrap();
    assert_eq!(joined(asking).await.status(), 200);
}

#[tokio::test]
async fn files_that_changed_fail_alone() {
    let mut b = node("B");
    let files: &[(&str, &[u8])] = &[("gone", b"123"), ("grown", b"123"), ("ok", b"123")];
    let (src, out) = outgoing(files, &["gone", "grown", "ok"]);
    std::fs::remove_file(src.path().join("gone")).unwrap();
    std::fs::write(src.path().join("grown"), b"12345").unwrap();
    let to = b.peer();
    let ((sent, sender), mut receiving) = tokio::join!(send(&to, &out), b.accept());
    sent.unwrap();
    assert_eq!(finished(&sender), ["ok"]);
    let mut lost: Vec<String> = failed(&sender).into_iter().map(|(p, _)| p).collect();
    lost.sort();
    assert_eq!(lost, ["gone", "grown"]);
    assert_eq!(sender.last(), Some(&Event::Finished));
    // The receiver learns at once that nothing more is coming.
    let receiver = receiving.rest().await;
    assert_eq!(finished(&receiver), ["ok"]);
    assert_eq!(failed(&receiver).len(), 2);
    assert_eq!(receiver.last(), Some(&Event::Finished));
    assert_eq!(files_in(b.dest.path()), ["ok"]);
}

#[tokio::test]
async fn empty_folders_are_skipped() {
    let d = tempfile::tempdir().unwrap();
    std::fs::create_dir(d.path().join("empty")).unwrap();
    let mut out = scan(&[d.path().join("empty")]).unwrap();
    client::skip_empty_dirs(&mut out);
    assert_eq!(out.offer.skipped, ["empty"]);
    assert!(out.offer.empty_dirs.is_empty());
    let mut b = node("B");
    send(&b.peer(), &out).await.0.unwrap();
    assert!(b.quiet());
}

// ----------------------------------------------------------- one at a time

#[tokio::test]
async fn second_sender_gets_409_first_unaffected() {
    let mut b = node("B");
    let data = random(3 * MIB);
    let (session, mut receiving) = b.start(&[ls_file("big.bin", data.len() as u64)]).await;
    let (feed, upload) = begin_upload(&b, &session, "f0", data.len());
    feed.send(data[..MIB].to_vec()).await.unwrap();
    receiving.progress().await;

    let (_src, out) = outgoing(&[("late.txt", b"x")], &["late.txt"]);
    let (sent, _) = send(&b.peer(), &out).await;
    assert_eq!(sent, Err(NearbyError::Busy));
    assert!(b.quiet());

    feed.send(data[MIB..].to_vec()).await.unwrap();
    assert_eq!(joined(upload).await.unwrap(), 200);
    assert_eq!(finished(&receiving.rest().await), ["big.bin"]);
    assert_eq!(files_in(b.dest.path()), ["big.bin"]);
    assert_eq!(std::fs::read(b.dest.path().join("big.bin")).unwrap(), data);
}

#[tokio::test]
async fn only_one_of_many_simultaneous_requests_gets_through() {
    let mut b = node("B");
    let mut asking = tokio::task::JoinSet::new();
    for _ in 0..8 {
        asking.spawn(prepare(&http(), &b, &[ls_file("a", 1)]));
    }
    let request = b.incoming().await;
    for _ in 0..7 {
        let answer = timeout(LIMIT, asking.join_next()).await.unwrap().unwrap().unwrap();
        assert_eq!(answer.status(), 409);
    }
    assert!(b.quiet());
    request.decline();
    assert_eq!(asking.join_next().await.unwrap().unwrap().status(), 403);
}

#[tokio::test]
async fn request_still_arriving_when_another_got_the_seat_gets_409() {
    let mut b = node("B");
    let (first, body) = fed_body();
    let first_answer = tokio::spawn(http().post(b.url("prepare-upload")).body(body).send());
    let (second, body) = fed_body();
    let second_answer = tokio::spawn(http().post(b.url("prepare-upload")).body(body).send());
    let list = offer(&[ls_file("a", 1)]);
    let (head, tail) = list.split_at(10);
    first.send(head.to_vec()).await.unwrap();
    second.send(head.to_vec()).await.unwrap();
    // Both are past the early check now (if not, this test just proves less).
    sleep(Duration::from_millis(100)).await;

    first.send(tail.to_vec()).await.unwrap();
    drop(first);
    let request = b.incoming().await;
    second.send(tail.to_vec()).await.unwrap();
    drop(second);
    assert_eq!(joined(second_answer).await.unwrap().status(), 409);
    assert!(b.quiet());
    request.decline();
    assert_eq!(joined(first_answer).await.unwrap().status(), 403);
}

#[tokio::test]
async fn sender_leaving_before_the_answer_frees_the_server() {
    let mut b = node("B");
    let asking = tokio::spawn(prepare(&http(), &b, &[ls_file("a", 1)]));
    let abandoned = b.incoming().await;
    asking.abort();
    timeout(LIMIT, async {
        while !b.is_free().await {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Accepting the abandoned request says so instead of waiting forever.
    let (tx, events) = events();
    abandoned.accept(b.dest.path().into(), tx, CancellationToken::new());
    let events = Receiving { events, cancel: CancellationToken::new() }.rest().await;
    let reason = "The sender is no longer waiting.".into();
    assert_eq!(events, [Event::FileFailed { path: String::new(), reason }, Event::Finished]);
}

#[tokio::test]
async fn unanswered_request_times_out_as_declined() {
    let mut b = node("B");
    let asking = tokio::spawn(prepare(&http(), &b, &[ls_file("a", 1)]));
    let _request = b.incoming().await;
    fast_forward(280).await;
    assert!(!asking.is_finished());
    fast_forward(30).await;
    assert_eq!(joined(asking).await.status(), 403);
    assert!(b.is_free().await);
}

#[tokio::test]
async fn stalled_upload_frees_the_server() {
    let mut b = node("B");
    let (session, mut receiving) =
        b.start(&[ls_file("a.bin", 2 * MIB as u64), ls_file("b.bin", 5)]).await;
    let (feed, upload) = begin_upload(&b, &session, "f0", 2 * MIB);
    feed.send(random(MIB)).await.unwrap();
    receiving.progress().await;
    fast_forward(40).await;
    assert!(!b.is_free().await);
    fast_forward(30).await;
    let events = receiving.rest().await;
    let why = "the sender stopped responding".to_string();
    assert_eq!(failed(&events), [("a.bin".into(), why.clone()), ("b.bin".into(), why)]);
    assert_eq!(events.last(), Some(&Event::Finished));
    assert!(files_in(b.dest.path()).is_empty());
    assert!(b.is_free().await);
    assert_ne!(joined(upload).await.ok(), Some(200));
}

#[tokio::test]
async fn silence_between_uploads_ends_the_session() {
    let mut b = node("B");
    let (session, mut receiving) = b.start(&[ls_file("a", 1), ls_file("b", 1)]).await;
    fast_forward(40).await;
    assert_eq!(status(b.upload(&http(), &session, "f0").body("x")).await, 200);
    // The minute starts again after every upload.
    fast_forward(40).await;
    assert!(!b.is_free().await);
    fast_forward(30).await;
    let events = receiving.rest().await;
    assert_eq!(finished(&events), ["a"]);
    assert_eq!(failed(&events), [("b".into(), "the sender stopped responding".into())]);
    assert_eq!(events.last(), Some(&Event::Finished));
    assert_eq!(files_in(b.dest.path()), ["a"]);
    assert_eq!(status(b.upload(&http(), &session, "f1").body("x")).await, 403);
}

// ------------------------------------------------------------- cancelling

#[tokio::test]
async fn cancel_deletes_parts() {
    let mut b = node("B");
    let (session, mut receiving) = b.start(&[ls_file("dir/a.bin", 2 * MIB as u64)]).await;
    let (feed, upload) = begin_upload(&b, &session, "f0", 2 * MIB);
    feed.send(random(MIB)).await.unwrap();
    receiving.progress().await;
    assert_eq!(files_in(b.dest.path()), ["dir/a.bin.codedrop-part"]);

    let cancel = |id: &str| http().post(b.url("cancel")).query(&[("sessionId", id)]);
    assert_eq!(status(cancel("wrong")).await, 403);
    assert_eq!(files_in(b.dest.path()).len(), 1);
    assert_eq!(status(cancel(&session.session_id)).await, 200);
    assert!(files_in(b.dest.path()).is_empty());
    let events = receiving.rest().await;
    assert_eq!(failed(&events), [("dir/a.bin".into(), "the sender cancelled".into())]);
    assert_eq!(events.last(), Some(&Event::Finished));
    assert_eq!(joined(upload).await.unwrap(), 403);
    assert_eq!(status(cancel(&session.session_id)).await, 403);
}

#[tokio::test]
async fn receiver_cancel_stops_everything() {
    let mut b = node("B");
    let (session, mut receiving) =
        b.start(&[ls_file("a.bin", 8 * MIB as u64), ls_file("b.bin", 1)]).await;
    let (feed, upload) = begin_upload(&b, &session, "f0", 8 * MIB);
    feed.send(random(MIB)).await.unwrap();
    receiving.progress().await;
    receiving.cancel.cancel();
    // The sender gets its answer even though it is still sending.
    for _ in 0..6 {
        if feed.send(random(MIB)).await.is_err() {
            break;
        }
    }
    assert_eq!(joined(upload).await.unwrap(), 403);
    let events = receiving.rest().await;
    let why = "cancelled".to_string();
    assert_eq!(failed(&events), [("a.bin".into(), why.clone()), ("b.bin".into(), why)]);
    assert_eq!(events.last(), Some(&Event::Finished));
    assert!(files_in(b.dest.path()).is_empty());
    assert_eq!(status(b.upload(&http(), &session, "f1").body("x")).await, 403);
    assert!(b.is_free().await);
}

#[tokio::test]
async fn our_sender_hears_that_the_receiver_cancelled() {
    let mut b = node("B");
    let (src, _) = outgoing(&[("big", b"")], &[]);
    // Takes no time to make, but far too long to send before the cancel.
    let big = src.path().join("big");
    std::fs::OpenOptions::new().write(true).open(&big).unwrap().set_len(1 << 30).unwrap();
    let out = scan(&[big]).unwrap();
    let to = b.peer();
    let ((sent, _), mut receiving) = tokio::join!(send(&to, &out), async {
        let mut receiving = b.accept().await;
        receiving.progress().await;
        receiving.cancel.cancel();
        receiving
    });
    assert_eq!(sent, Err(NearbyError::Stopped));
    assert_eq!(NearbyError::Stopped.to_string(), "They stopped the transfer.");
    assert_eq!(failed(&receiving.rest().await), [("big".into(), "cancelled".into())]);
    assert!(files_in(b.dest.path()).is_empty());
}

#[tokio::test]
async fn cancelling_a_send_tells_the_receiver() {
    let (to, mut started, calls) = peer_that_never_reads().await;
    let (_src, out) = outgoing(&[("a", &random(MIB))], &["a"]);
    let (tx, mut rx) = events();
    let cancel = CancellationToken::new();
    let me = me();
    let (sent, ()) =
        tokio::join!(timeout(LIMIT, send_to(&to, &me, &out, &tx, &cancel)), async {
            started.recv().await.unwrap();
            cancel.cancel();
        });
    assert_eq!(sent.unwrap(), Err(NearbyError::Cancelled));
    assert_eq!(calls.lock().unwrap().last().unwrap(), "cancel?sessionId=the+session");
    let events = drain(&mut rx);
    assert!(finished(&events).is_empty());
    assert_eq!(count(&events, Event::Finished), 0);
}

#[tokio::test]
async fn cancel_interrupts_waiting_for_the_answer() {
    let mut b = node("B");
    let (_src, out) = outgoing(&[("a", b"x")], &["a"]);
    let (tx, _rx) = events();
    let cancel = CancellationToken::new();
    let (to, me) = (b.peer(), me());
    let (sent, _request) =
        tokio::join!(timeout(LIMIT, send_to(&to, &me, &out, &tx, &cancel)), async {
            let request = b.incoming().await;
            cancel.cancel();
            request
        });
    assert_eq!(sent.unwrap(), Err(NearbyError::Cancelled));
}

// ------------------------------------------------------- hostile requests

#[tokio::test]
async fn bad_token_403() {
    let mut b = node("B");
    let (session, mut receiving) = b.start(&[ls_file("a", 1), ls_file("b", 1)]).await;
    let (id, token) = (session.session_id.as_str(), session.files["f0"].as_str());
    assert!([id, token].iter().all(|s| s.len() == 32 && s.bytes().all(|c| c.is_ascii_hexdigit())));
    let http = http();
    for (id, file, token) in [
        (id, "f0", "x"),
        (id, "f0", session.files["f1"].as_str()),
        (id, "nope", token),
        ("wrong", "f0", token),
    ] {
        let upload = b.upload_with(&http, id, file, token).body("x");
        assert_eq!(status(upload).await, 403, "{id} {file} {token}");
    }
    assert_eq!(status(http.post(b.url("upload")).body("x")).await, 400);
    assert!(files_in(b.dest.path()).is_empty());
    // None of that hurt the real uploads.
    assert_eq!(status(b.upload(&http, &session, "f0").body("x")).await, 200);
    assert_eq!(status(b.upload(&http, &session, "f1").body("y")).await, 200);
    assert_eq!(finished(&receiving.rest().await), ["a", "b"]);
}

#[tokio::test]
async fn other_devices_cannot_touch_a_session() {
    let mut b = node("B");
    let (session, mut receiving) = b.start(&[ls_file("a", 1)]).await;
    let other = client::test_http().local_address(IpAddr::from([127, 0, 0, 2])).build().unwrap();
    assert_eq!(status(b.upload(&other, &session, "f0").body("x")).await, 403);
    let cancel = other.post(b.url("cancel")).query(&[("sessionId", &session.session_id)]);
    assert_eq!(status(cancel).await, 403);
    assert_eq!(status(b.upload(&http(), &session, "f0").body("x")).await, 200);
    assert_eq!(finished(&receiving.rest().await), ["a"]);
}

#[tokio::test]
async fn traversal_filename_403() {
    let mut b = node("B");
    for bad in ["../evil", "/evil", "C:/evil", "a\\evil", "a/../../evil", ""] {
        let files = [ls_file("fine.txt", 1), ls_file(bad, 1)];
        let answer = timeout(LIMIT, prepare(&http(), &b, &files)).await.expect("asked the user");
        assert_eq!(answer.status(), 403, "{bad}");
        assert!(b.quiet(), "{bad}");
    }
    assert!(files_in(b.dest.path()).is_empty());
    assert!(!b.dest.path().parent().unwrap().join("evil").exists());
}

#[tokio::test]
async fn malformed_and_oversized_requests() {
    let mut b = node("B");
    let http = http();
    let post = |route: &str, body: Vec<u8>| status(http.post(b.url(route)).body(body));
    assert_eq!(post("prepare-upload", b"{".to_vec()).await, 400);
    assert_eq!(post("register", b"[]".to_vec()).await, 400);
    assert_eq!(post("prepare-upload", offer(&[])).await, 204);
    // Sizes that overflow when added up.
    let huge = offer(&[ls_file("a", u64::MAX), ls_file("b", 2)]);
    assert_eq!(post("prepare-upload", huge).await, 400);
    assert_eq!(post("prepare-upload", vec![b' '; 17 * MIB]).await, 413);
    assert_eq!(post("register", vec![b' '; MIB]).await, 413);
    assert!(b.quiet());

    // A long list is fine.
    let many: Vec<LsFile> = (0..30_000)
        .map(|i| ls_file(&format!("some folder/a rather long file name {i}"), 1))
        .collect();
    assert!(offer(&many).len() > 3 * MIB);
    let asking = tokio::spawn(prepare(&http, &b, &many));
    let request = b.incoming().await;
    assert_eq!(request.files.len(), 30_000);
    request.decline();
    assert_eq!(joined(asking).await.status(), 403);
}

#[tokio::test]
async fn wrong_length_is_refused_and_can_be_retried() {
    let mut b = node("B");
    let (session, mut receiving) = b.start(&[ls_file("a.bin", 4), ls_file("b.bin", 1)]).await;
    let http = http();
    // Too long.
    assert_eq!(status(b.upload(&http, &session, "f0").body("12345")).await, 400);
    assert!(files_in(b.dest.path()).is_empty());
    // Too long, without saying so.
    let (feed, body) = fed_body();
    let upload = tokio::spawn(b.upload(&http, &session, "f0").body(body).send());
    for _ in 0..8 {
        if feed.send(vec![0; MIB]).await.is_err() {
            break;
        }
    }
    drop(feed);
    assert_eq!(joined(upload).await.unwrap().status(), 400);
    assert!(files_in(b.dest.path()).is_empty());
    // Too short.
    assert_eq!(status(b.upload(&http, &session, "f0").body("123")).await, 400);
    assert!(files_in(b.dest.path()).is_empty());
    // Broken off.
    let (feed, upload) = begin_upload(&b, &session, "f0", 4);
    feed.send(b"12".to_vec()).await.unwrap();
    drop(feed);
    assert!(joined(upload).await.is_err());
    // Trying again works as soon as the server has noticed.
    timeout(LIMIT, async {
        while status(b.upload(&http, &session, "f0").body("1234")).await != 200 {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // But not once it has arrived.
    assert_eq!(status(b.upload(&http, &session, "f0").body("9999")).await, 403);
    assert_eq!(std::fs::read(b.dest.path().join("a.bin")).unwrap(), b"1234");
    assert_eq!(status(b.upload(&http, &session, "f1").body("x")).await, 200);
    let events = receiving.rest().await;
    assert_eq!(finished(&events), ["a.bin", "b.bin"]);
    assert!(failed(&events).is_empty());
}

#[tokio::test]
async fn a_file_cannot_be_uploaded_twice_at_once() {
    let mut b = node("B");
    let (session, mut receiving) = b.start(&[ls_file("a.bin", 2 * MIB as u64)]).await;
    let data = random(2 * MIB);
    let (feed, upload) = begin_upload(&b, &session, "f0", 2 * MIB);
    feed.send(data[..MIB].to_vec()).await.unwrap();
    receiving.progress().await;
    assert_eq!(status(b.upload(&http(), &session, "f0").body("x")).await, 403);
    feed.send(data[MIB..].to_vec()).await.unwrap();
    assert_eq!(joined(upload).await.unwrap(), 200);
    assert_eq!(finished(&receiving.rest().await), ["a.bin"]);
    assert_eq!(std::fs::read(b.dest.path().join("a.bin")).unwrap(), data);
}

#[tokio::test]
async fn sha256_mismatch_422() {
    let mut b = node("B");
    let sum: String = Sha256::digest(b"right").iter().map(|b| format!("{b:02X}")).collect();
    let file = LsFile { sha256: Some(sum), ..ls_file("a.txt", 5) };
    let (session, mut receiving) = b.start(&[file]).await;
    let http = http();
    assert_eq!(status(b.upload(&http, &session, "f0").body("wrong")).await, 422);
    assert!(files_in(b.dest.path()).is_empty());
    // The digest's case doesn't matter.
    assert_eq!(status(b.upload(&http, &session, "f0").body("right")).await, 200);
    assert_eq!(files_in(b.dest.path()), ["a.txt"]);
    assert_eq!(finished(&receiving.rest().await), ["a.txt"]);
}

#[tokio::test]
async fn no_space_is_403_with_a_reason() {
    let mut b = node("B");
    let request = prepare(&http(), &b, &[ls_file("a", 1 << 60)]);
    let (answer, mut receiving) = tokio::join!(request, b.accept());
    assert_eq!(answer.status(), 403);
    let events = receiving.rest().await;
    let [Event::FileFailed { path, reason }, Event::Finished] = &events[..] else {
        panic!("{events:?}")
    };
    assert_eq!(path, "");
    assert!(reason.starts_with("Not enough space: need 1.0 EB, have "), "{reason}");
    assert!(files_in(b.dest.path()).is_empty());
    assert!(b.is_free().await);
}

// --------------------------------------------------- being found, stopping

#[tokio::test]
async fn info_and_register_shape() {
    let mut b = node("B");
    let http = http();
    let info = http.get(b.url("info")).send().await.unwrap();
    let body = serde_json::to_vec(&me()).unwrap();
    let register = http.post(b.url("register")).body(body).send().await.unwrap();
    for r in [info, register] {
        assert_eq!(r.status(), 200);
        assert_eq!(r.headers()["content-type"], "application/json");
        let v: serde_json::Value = serde_json::from_slice(&r.bytes().await.unwrap()).unwrap();
        for key in ["alias", "version", "deviceModel", "deviceType", "fingerprint", "download"] {
            assert!(v.get(key).is_some(), "{key}");
        }
        assert_eq!(v["version"], "2.1");
        assert_eq!(v["download"], false);
        assert_eq!(v["protocol"], "https");
        assert_eq!(v["port"], b.server.port());
        assert_eq!(v["fingerprint"], b.server.info().fingerprint);
    }
    let Ok(NearbyEvent::DeviceFound(p)) = b.rx.try_recv() else { panic!("no device") };
    assert_eq!((p.info, p.port, p.ip), (me(), 53317, Ipv4Addr::LOCALHOST.into()));

    // We don't find ourselves.
    let own = serde_json::to_vec(b.server.info()).unwrap();
    assert_eq!(status(http.post(b.url("register")).body(own)).await, 200);
    assert!(b.quiet());
}

#[tokio::test]
async fn stopping_ends_the_session_and_frees_the_port() {
    let mut b = node("B");
    let addr = SocketAddr::from((Ipv4Addr::UNSPECIFIED, b.server.port()));
    let (session, mut receiving) = b.start(&[ls_file("a", 2 * MIB as u64)]).await;
    let (feed, _upload) = begin_upload(&b, &session, "f0", 2 * MIB);
    feed.send(random(MIB)).await.unwrap();
    receiving.progress().await;
    timeout(LIMIT, b.server.stop()).await.unwrap();
    assert!(files_in(b.dest.path()).is_empty());
    assert_eq!(receiving.rest().await.last(), Some(&Event::Finished));
    std::net::TcpListener::bind(addr).unwrap();

    // Dropping the handle does the same, a moment later.
    let c = node("C");
    let addr = SocketAddr::from((Ipv4Addr::UNSPECIFIED, c.server.port()));
    drop(c);
    timeout(LIMIT, async {
        while std::net::TcpListener::bind(addr).is_err() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

/// Announces on the real network, if on a port nobody else uses, so it is run
/// by hand: `-- --ignored two_nearby`.
#[tokio::test]
#[ignore]
async fn two_nearby_instances_find_each_other() {
    let multicast_port = {
        let free = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).unwrap();
        free.local_addr().unwrap().port()
    };
    let start = |alias: &str| {
        let data = tempfile::tempdir().unwrap();
        let cfg = NearbyConfig { multicast_port, ..config(alias, &data) };
        let (tx, rx) = unbounded_channel();
        (Nearby::start(cfg, tx).unwrap(), rx, data)
    };
    let started = Instant::now();
    let ((a, ..), (b, ..)) = (&start("A"), &start("B"));
    let sees = |n: &Nearby, alias: &str| n.devices().iter().any(|p| p.info.alias == alias);
    while !(sees(a, "B") && sees(b, "A")) {
        assert!(started.elapsed() < Duration::from_secs(5), "{:?} {:?}", a.devices(), b.devices());
        sleep(Duration::from_millis(10)).await;
    }
    println!("after {:?}: {:?} {:?}", started.elapsed(), a.devices(), b.devices());
}

// ------------------------------------------------- our client, other peers

#[tokio::test]
async fn http_peer_taking_only_some_files() {
    let got: Arc<Mutex<Vec<(String, Bytes)>>> = Default::default();
    let log = got.clone();
    let to = fake_peer(move |route, r| {
        let log = log.clone();
        async move {
            let call = format!("{route}?{}", r.uri().query().unwrap_or_default());
            let body = axum::body::to_bytes(r.into_body(), usize::MAX).await.unwrap();
            log.lock().unwrap().push((call, body));
            match route.as_str() {
                "prepare-upload" => accepting(&["1", "unknown"]),
                _ => StatusCode::OK.into_response(),
            }
        }
    })
    .await;
    let files: &[(&str, &[u8])] = &[("a.txt", b"no"), ("b.png", b"yes")];
    let (_src, out) = outgoing(files, &["a.txt", "b.png"]);
    let (sent, events) = send(&to, &out).await;
    sent.unwrap();
    assert_eq!(finished(&events), ["b.png"]);
    assert!(failed(&events).is_empty());
    assert!(!events.iter().any(|e| matches!(e, Event::Progress { total, .. } if *total != 3)));

    let got = got.lock().unwrap();
    assert_eq!(got.len(), 2);
    let asked: serde_json::Value = serde_json::from_slice(&got[0].1).unwrap();
    assert_eq!(asked["info"]["alias"], "Tester");
    let file = &asked["files"]["1"];
    assert_eq!(file["id"], "1");
    assert_eq!(file["fileName"], "b.png");
    assert_eq!(file["size"], 3);
    assert_eq!(file["fileType"], "image/png");
    assert!(file.get("sha256").is_none());
    let modified = file["metadata"]["modified"].as_str().unwrap();
    assert!(modified.starts_with("20") && modified.ends_with('Z'), "{modified}");
    assert_eq!(got[1].0, "upload?sessionId=the+session&fileId=1&token=token+1");
    assert_eq!(&got[1].1[..], b"yes");
}

#[tokio::test]
async fn peer_answers_map_to_errors() {
    let (_src, out) = outgoing(&[("a", b"x")], &["a"]);
    let pin = "Their LocalSend asks for a PIN. Turn it off there and try again.";
    let many = "Their device is getting too many requests. Wait a minute and try again.";
    for (code, want, text) in [
        (401, NearbyError::PinRequired, pin),
        (403, NearbyError::Declined, "They declined."),
        (409, NearbyError::Busy, "They're busy with another transfer."),
        (429, NearbyError::TooManyRequests, many),
        (500, NearbyError::Rejected(500), "Their device refused the files (error 500)."),
    ] {
        let code = StatusCode::from_u16(code).unwrap();
        let to = fake_peer(move |_, _| async move { code.into_response() }).await;
        let e = send(&to, &out).await.0.unwrap_err();
        assert_eq!(e, want);
        assert_eq!(e.to_string(), text);
    }
    let to = fake_peer(|_, _| async { StatusCode::NO_CONTENT.into_response() }).await;
    assert_eq!(send(&to, &out).await.0, Ok(()));
    let to = fake_peer(|_, _| async { "not json".into_response() }).await;
    assert!(matches!(send(&to, &out).await.0, Err(NearbyError::Network(_))));
}

#[tokio::test]
async fn a_file_the_peer_cannot_save_fails_alone() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let log = calls.clone();
    let to = fake_peer(move |route, r| {
        log.lock().unwrap().push(route.clone());
        async move {
            if route == "prepare-upload" {
                return accepting(&["0", "1"]);
            }
            let first = r.uri().query().is_some_and(|q| q.contains("fileId=0"));
            let _ = axum::body::to_bytes(r.into_body(), usize::MAX).await;
            if first { StatusCode::INTERNAL_SERVER_ERROR } else { StatusCode::OK }.into_response()
        }
    })
    .await;
    let (_src, out) = outgoing(&[("a", b"x"), ("b", b"y")], &["a", "b"]);
    let (sent, events) = send(&to, &out).await;
    sent.unwrap();
    assert_eq!(failed(&events), [("a".into(), "their device couldn't save it (error 500)".into())]);
    assert_eq!(finished(&events), ["b"]);
    // Nothing more is coming, so the peer needn't wait for `a`.
    assert_eq!(calls.lock().unwrap().last().unwrap(), "cancel");
}

#[tokio::test]
async fn peer_that_stops_reading_is_a_lost_connection() {
    let (to, mut started, calls) = peer_that_never_reads().await;
    let (_src, out) = outgoing(&[("a", &random(MIB))], &["a"]);
    let sending = tokio::spawn(async move {
        let (tx, _rx) = events();
        send_to(&to, &me(), &out, &tx, &CancellationToken::new()).await
    });
    started.recv().await.unwrap();
    fast_forward(40).await;
    assert!(!sending.is_finished());
    fast_forward(30).await;
    assert!(matches!(joined(sending).await, Err(NearbyError::Network(_))));
    assert!(calls.lock().unwrap().last().unwrap().starts_with("cancel"));
}

#[tokio::test]
async fn unreachable_peer_is_a_network_error() {
    let port = {
        let l = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        l.local_addr().unwrap().port()
    };
    let (_src, out) = outgoing(&[("a", b"x")], &["a"]);
    let (sent, _) = send(&peer(me(), port), &out).await;
    let Err(NearbyError::Network(e)) = sent else { panic!("{sent:?}") };
    assert!(!e.contains("http"), "{e}");
}

/// Not a check but a measurement: run with `--release -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn loopback_throughput() {
    let mut b = node("B");
    let (_src, out) = outgoing(&[("big", &random(1024 * MIB))], &["big"]);
    let to = b.peer();
    let started = Instant::now();
    let (sent, _receiving) = tokio::join!(send(&to, &out), b.accept());
    sent.0.unwrap();
    println!("{:.0} MiB/s", 1024.0 / started.elapsed().as_secs_f64());
}

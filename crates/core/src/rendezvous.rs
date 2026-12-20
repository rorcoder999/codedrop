//! Client for the CodeDrop matching server.
//!
//! Each [`Rendezvous`] owns a background task (an "actor") that holds the
//! WebSocket, reads continuously, queues incoming message bodies, and rejoins
//! eagerly when the socket drops. The handle talks to it over channels, so the
//! peer is never starved of its `peer_back` just because a caller is busy.

use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::fmt;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{sleep_until, Instant};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const MAX_FRAME: usize = 4096;
const BACKOFF_SECS: [u64; 5] = [1, 2, 4, 8, 15];
const PEER_WAIT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Total time spent trying to rejoin after a drop is noticed.
const RECONNECT_WINDOW: Duration = Duration::from_secs(30);
/// A relayed message must be acknowledged (`kept`) within this long.
const ACK_TIMEOUT: Duration = Duration::from_secs(10);
/// WebSocket ping cadence; any frame counts as a sign of life.
const PING_EVERY: Duration = Duration::from_secs(15);
const PONG_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a released socket stays open for the server to close its side.
const CLOSE_WAIT: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq)]
pub enum RvError {
    NotFound,
    Taken,
    Busy,
    RateLimited,
    TooBig,
    BadToken,
    PeerLeft,
    Expired,
    Network(String),
    Protocol(String),
}

impl fmt::Display for RvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RvError::NotFound => write!(f, "code not found"),
            RvError::Taken => write!(f, "code already used"),
            RvError::Busy => write!(f, "code busy with another pairing"),
            RvError::RateLimited => write!(f, "too many attempts, try again later"),
            RvError::TooBig => write!(f, "message too big"),
            RvError::BadToken => write!(f, "bad token"),
            RvError::PeerLeft => write!(f, "the other device left"),
            RvError::Expired => write!(f, "code expired"),
            RvError::Network(e) => write!(f, "network error: {e}"),
            RvError::Protocol(e) => write!(f, "protocol error: {e}"),
        }
    }
}

impl std::error::Error for RvError {}

fn map_code(code: &str) -> RvError {
    match code {
        "not_found" => RvError::NotFound,
        "taken" => RvError::Taken,
        "busy" => RvError::Busy,
        "rate_limited" => RvError::RateLimited,
        "too_big" => RvError::TooBig,
        "bad_token" => RvError::BadToken,
        other => RvError::Protocol(other.to_string()),
    }
}

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Reply<T> = oneshot::Sender<Result<T, RvError>>;

enum Cmd {
    Send(Vec<u8>, Reply<()>),
    Recv(Reply<Vec<u8>>),
    WaitPeer(Reply<()>),
    NextPeer(Reply<()>),
    Keep(Reply<()>),
    Release(Reply<()>),
}

/// Handle to one seat in a matching-server slot.
pub struct Rendezvous {
    tx: mpsc::UnboundedSender<Cmd>,
    _alive: oneshot::Sender<()>,
}

/// rustls needs one process-wide crypto provider when more than one is compiled in.
#[allow(deprecated)] // ring provider lacks PQ kx; fine for our WebSocket control channel
fn install_tls_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

async fn connect(url: &str) -> Result<Ws, RvError> {
    install_tls_provider();
    let fut = tokio_tungstenite::connect_async(url);
    match tokio::time::timeout(CONNECT_TIMEOUT, fut).await {
        Ok(Ok((ws, _))) => Ok(ws),
        Ok(Err(e)) => Err(RvError::Network(e.to_string())),
        Err(_) => Err(RvError::Network("connect timed out".into())),
    }
}

async fn write(ws: &mut Ws, v: &Value) -> Result<(), RvError> {
    ws.send(Message::text(v.to_string())).await.map_err(|e| RvError::Network(e.to_string()))
}

/// Read one websocket event. `Ok(None)` = a sign of life that carries no JSON
/// (pong, ping, unparseable text); the caller just ignores it.
async fn read_event(ws: &mut Ws) -> Result<Option<Value>, RvError> {
    match ws.next().await {
        Some(Ok(Message::Text(t))) => Ok(serde_json::from_str(t.as_str()).ok()),
        Some(Ok(Message::Close(_))) | None => Err(RvError::Network("socket closed".into())),
        Some(Err(e)) => Err(RvError::Network(e.to_string())),
        Some(Ok(_)) => Ok(None),
    }
}

/// Read the next JSON text frame (skipping control and garbled frames).
async fn read_frame(ws: &mut Ws) -> Result<Value, RvError> {
    loop {
        if let Some(v) = read_event(ws).await? {
            return Ok(v);
        }
    }
}

fn code_of(v: &Value) -> RvError {
    map_code(v["code"].as_str().unwrap_or("unknown"))
}

async fn request(url: &str, req: Value, expect: &str) -> Result<(Ws, Value), RvError> {
    let mut ws = connect(url).await?;
    write(&mut ws, &req).await?;
    let v = tokio::time::timeout(CONNECT_TIMEOUT, read_frame(&mut ws))
        .await
        .map_err(|_| RvError::Network("server did not answer".into()))??;
    match v["t"].as_str() {
        Some(t) if t == expect => Ok((ws, v)),
        Some("error") => Err(code_of(&v)),
        _ => Err(RvError::Protocol(format!("unexpected frame: {v}"))),
    }
}

impl Rendezvous {
    /// Allocate a single-use slot. Returns the handle and the slot digits.
    pub async fn allocate(url: &str) -> Result<(Rendezvous, String), RvError> {
        let (ws, v) = request(url, json!({"t":"allocate"}), "allocated").await?;
        let slot = v["slot"].as_str().ok_or_else(|| RvError::Protocol("no slot".into()))?.to_string();
        let token = v["token"].as_str().ok_or_else(|| RvError::Protocol("no token".into()))?.to_string();
        Ok((Self::start(url, slot.clone(), token, ws, false, false), slot))
    }

    /// Allocate a multi-receiver slot that stays open until the sender releases it.
    pub async fn allocate_multi(url: &str) -> Result<(Rendezvous, String), RvError> {
        let (ws, v) = request(url, json!({"t":"allocate","multi":true}), "allocated").await?;
        let slot = v["slot"].as_str().ok_or_else(|| RvError::Protocol("no slot".into()))?.to_string();
        let token = v["token"].as_str().ok_or_else(|| RvError::Protocol("no token".into()))?.to_string();
        Ok((Self::start(url, slot.clone(), token, ws, false, true), slot))
    }

    /// Claim an allocated slot. If a multi-receiver slot is briefly mid-handshake
    /// with another receiver (`Busy`), retries automatically for a few seconds.
    pub async fn claim(url: &str, slot: &str) -> Result<Rendezvous, RvError> {
        for attempt in 0..15 {
            match request(url, json!({"t":"claim","slot":slot}), "claimed").await {
                Ok((ws, v)) => {
                    let token = v["token"]
                        .as_str()
                        .ok_or_else(|| RvError::Protocol("no token".into()))?
                        .to_string();
                    return Ok(Self::start(url, slot.to_string(), token, ws, true, false));
                }
                Err(RvError::Busy) if attempt < 14 => {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(RvError::Taken)
    }

    fn start(
        url: &str,
        slot: String,
        token: String,
        ws: Ws,
        peer_joined: bool,
        multi: bool,
    ) -> Rendezvous {
        let (tx, rx) = mpsc::unbounded_channel();
        let (alive_tx, alive_rx) = oneshot::channel();
        let actor = Actor {
            url: url.to_string(),
            slot,
            token,
            ws: Some(ws),
            rx,
            dead: alive_rx,
            queue: VecDeque::new(),
            peer_joined,
            peer_left: false,
            multi,
            terminal: None,
            recv_w: None,
            peer_w: None,
            send: None,
            next_tid: 0,
            ping_due: Instant::now() + PING_EVERY,
            ping_out: None,
            next_seq: 0,
            last_seq: None,
            expect_kept: VecDeque::new(),
        };
        tokio::spawn(actor.run());
        Rendezvous { tx, _alive: alive_tx }
    }

    async fn call<T>(&self, make: impl FnOnce(Reply<T>) -> Cmd) -> Result<T, RvError> {
        let (r_tx, r_rx) = oneshot::channel();
        self.tx.send(make(r_tx)).map_err(|_| RvError::Network("client stopped".into()))?;
        r_rx.await.map_err(|_| RvError::Network("client stopped".into()))?
    }

    /// Wait until the other side has joined (returns at once if it already has).
    pub async fn wait_peer(&mut self) -> Result<(), RvError> {
        self.call(Cmd::WaitPeer).await
    }

    /// Relay a message. On `no_peer` waits (≤ 30 s) for the other side to come
    /// back and resends once. Returns once the server has accepted the message.
    pub async fn send(&mut self, body: &[u8]) -> Result<(), RvError> {
        let b = body.to_vec();
        self.call(|r| Cmd::Send(b, r)).await
    }

    /// Next message from the other side. Queued messages come before
    /// `PeerLeft` / `Expired`.
    pub async fn recv(&mut self) -> Result<Vec<u8>, RvError> {
        self.call(Cmd::Recv).await
    }

    /// Reset the slot's expiry to 10 minutes from now.
    pub async fn keep(&mut self) -> Result<(), RvError> {
        self.call(Cmd::Keep).await
    }

    /// In multi-receiver mode, release the current claimer and prepare for the next one.
    pub async fn next_peer(&mut self) -> Result<(), RvError> {
        self.call(Cmd::NextPeer).await
    }

    /// Free the slot; the other side gets `PeerLeft`.
    pub async fn release(self) -> Result<(), RvError> {
        self.call(Cmd::Release).await
    }
}

/// An in-flight `send`.
struct PendingSend {
    /// Id of the latest transmit; only its `kept` may acknowledge us.
    tid: u64,
    seq: u64,
    body: Vec<u8>,
    reply: Reply<()>,
    /// Some(deadline) while waiting for the peer to return after `no_peer`.
    waiting_until: Option<Instant>,
    /// Deadline for the `kept` of the latest transmit.
    ack_by: Option<Instant>,
    retried: bool,
}

enum Expect {
    /// `kept` that closes out the transmit with this id (our ack barrier).
    Barrier(u64),
    /// `kept` answering a user `keep`.
    Keep(Reply<()>),
}

struct Actor {
    url: String,
    slot: String,
    token: String,
    ws: Option<Ws>,
    rx: mpsc::UnboundedReceiver<Cmd>,
    dead: oneshot::Receiver<()>,
    queue: VecDeque<Vec<u8>>,
    peer_joined: bool,
    peer_left: bool,
    multi: bool,
    terminal: Option<RvError>,
    recv_w: Option<Reply<Vec<u8>>>,
    peer_w: Option<Reply<()>>,
    send: Option<PendingSend>,
    /// Counter of transmits; each `keep` barrier is matched to one.
    next_tid: u64,
    ping_due: Instant,
    ping_out: Option<Instant>,
    /// Sequence number of the next logical send (u64 BE prefix on every body).
    next_seq: u64,
    /// Highest sequence number delivered to `recv` so far.
    last_seq: Option<u64>,
    expect_kept: VecDeque<Expect>,
}

impl Actor {
    async fn run(mut self) {
        loop {
            let send_deadline = self.send.as_ref().and_then(|p| match (p.waiting_until, p.ack_by) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            });
            let ping_at = self.ping_out.unwrap_or(self.ping_due);
            let has_ws = self.ws.is_some();
            tokio::select! {
                cmd = self.rx.recv() => match cmd {
                    None => break,
                    Some(Cmd::Release(reply)) => {
                        if let Some(ws) = self.ws.as_mut() {
                            let _ = write(ws, &json!({"t":"release"})).await;
                            let _ = ws.close(None).await;
                        }
                        let _ = reply.send(Ok(()));
                        // Dropping a socket that still receives data resets the
                        // connection, and the server may lose our `release`.
                        // The caller has its answer and doesn't wait for this.
                        if let Some(ws) = self.ws.as_mut() {
                            let closed = async { while let Some(Ok(_)) = ws.next().await {} };
                            let _ = tokio::time::timeout(CLOSE_WAIT, closed).await;
                        }
                        break;
                    }
                    Some(cmd) => self.on_cmd(cmd).await,
                },
                ev = async {
                    match self.ws.as_mut() {
                        Some(ws) => read_event(ws).await,
                        None => std::future::pending().await,
                    }
                } => {
                    match ev {
                        Ok(v) => {
                            self.ping_out = None;
                            self.ping_due = Instant::now() + PING_EVERY;
                            if let Some(v) = v {
                                self.on_frame(v).await;
                            }
                        }
                        Err(_) => self.reconnect().await,
                    }
                }
                _ = async {
                    match send_deadline {
                        Some(d) => sleep_until(d).await,
                        None => std::future::pending().await,
                    }
                } => self.on_send_deadline().await,
                _ = async {
                    if has_ws { sleep_until(ping_at).await } else { std::future::pending().await }
                } => self.on_ping_timer().await,
            }
        }
    }

    async fn on_send_deadline(&mut self) {
        let now = Instant::now();
        let Some(p) = self.send.as_mut() else { return };
        if p.waiting_until.is_some_and(|d| d <= now) {
            let p = self.send.take().unwrap();
            let _ = p.reply.send(Err(RvError::Network("peer did not come back".into())));
        } else if p.ack_by.is_some_and(|d| d <= now) {
            // No `kept`: the socket is probably half-open. Rejoin and resend.
            p.ack_by = None;
            self.reconnect().await;
        }
    }

    async fn on_ping_timer(&mut self) {
        if self.ping_out.is_some() {
            // Nothing heard since our ping: treat the socket as dead.
            self.reconnect().await;
            return;
        }
        let ok = match self.ws.as_mut() {
            Some(ws) => ws.send(Message::Ping(Vec::new().into())).await.is_ok(),
            None => return,
        };
        if ok {
            self.ping_out = Some(Instant::now() + PONG_TIMEOUT);
        } else {
            self.reconnect().await;
        }
    }

    fn fail_all(&mut self, e: RvError) {
        self.terminal = Some(e.clone());
        self.ws = None;
        if let Some(p) = self.send.take() {
            let _ = p.reply.send(Err(e.clone()));
        }
        for x in self.expect_kept.drain(..) {
            if let Expect::Keep(r) = x {
                let _ = r.send(Err(e.clone()));
            }
        }
        self.flush_waiters();
    }

    fn flush_waiters(&mut self) {
        // A caller that gave up (timeout / select!) leaves a closed reply behind.
        if self.recv_w.as_ref().is_some_and(|w| w.is_closed()) {
            self.recv_w = None;
        }
        if self.peer_w.as_ref().is_some_and(|w| w.is_closed()) {
            self.peer_w = None;
        }
        if let Some(w) = self.recv_w.take() {
            if let Some(b) = self.queue.pop_front() {
                if let Err(Ok(b)) = w.send(Ok(b)) {
                    self.queue.push_front(b); // never lose a message
                }
            } else if let Some(e) = self.terminal.clone() {
                let _ = w.send(Err(e));
            } else if self.peer_left {
                let _ = w.send(Err(RvError::PeerLeft));
            } else {
                self.recv_w = Some(w);
            }
        }
        if let Some(w) = self.peer_w.take() {
            if self.peer_joined {
                let _ = w.send(Ok(()));
            } else if let Some(e) = self.terminal.clone() {
                let _ = w.send(Err(e));
            } else {
                self.peer_w = Some(w);
            }
        }
    }

    async fn on_cmd(&mut self, cmd: Cmd) {
        match cmd {
            Cmd::Recv(reply) => {
                self.recv_w = Some(reply);
                self.flush_waiters();
            }
            Cmd::WaitPeer(reply) => {
                self.peer_w = Some(reply);
                self.flush_waiters();
            }
            Cmd::NextPeer(reply) => {
                self.peer_joined = false;
                self.peer_left = false;
                self.last_seq = None;
                self.next_seq = 0;
                self.queue.clear();
                self.send = None;
                self.recv_w = None;
                self.peer_w = None;
                if let Some(e) = self.terminal.clone() {
                    let _ = reply.send(Err(e));
                } else {
                    let _ = self.write_frame(&json!({"t":"next"})).await;
                    let _ = reply.send(Ok(()));
                }
            }
            Cmd::Keep(reply) => {
                if let Some(e) = self.terminal.clone() {
                    let _ = reply.send(Err(e));
                } else if self.write_frame(&json!({"t":"keep"})).await {
                    self.expect_kept.push_back(Expect::Keep(reply));
                } else {
                    let _ = reply.send(Err(RvError::Network("socket closed".into())));
                    self.reconnect().await;
                }
            }
            Cmd::Send(body, reply) => {
                if let Some(e) = self.terminal.clone() {
                    let _ = reply.send(Err(e));
                    return;
                }
                if frame_for(0, &body).len() > MAX_FRAME {
                    let _ = reply.send(Err(RvError::TooBig));
                    return;
                }
                let seq = self.next_seq;
                self.next_seq += 1;
                self.send = Some(PendingSend {
                    tid: 0,
                    seq,
                    body,
                    reply,
                    waiting_until: None,
                    ack_by: None,
                    retried: false,
                });
                if !self.transmit().await {
                    self.reconnect().await;
                }
            }
            Cmd::Release(_) => unreachable!(),
        }
    }

    async fn write_frame(&mut self, v: &Value) -> bool {
        match self.ws.as_mut() {
            Some(ws) => write(ws, v).await.is_ok(),
            None => false,
        }
    }

    /// Write the pending message followed by a `keep` that acts as an ack
    /// barrier: the server answers frames in order, so `kept` arriving without
    /// a preceding `no_peer` means the message was relayed.
    async fn transmit(&mut self) -> bool {
        self.next_tid += 1;
        let tid = self.next_tid;
        let Some(p) = self.send.as_mut() else { return true };
        p.tid = tid;
        let frame = frame_for(p.seq, &p.body);
        let ok = match self.ws.as_mut() {
            Some(ws) => ws.send(Message::text(frame)).await.is_ok(),
            None => false,
        } && self.write_frame(&json!({"t":"keep"})).await;
        if ok {
            if let Some(p) = self.send.as_mut() {
                p.waiting_until = None;
                p.ack_by = Some(Instant::now() + ACK_TIMEOUT);
            }
            self.expect_kept.push_back(Expect::Barrier(tid));
        }
        ok
    }

    async fn on_frame(&mut self, v: Value) {
        match v["t"].as_str().unwrap_or("") {
            "msg" => {
                if let Some(b) = v["body"].as_str().and_then(|b| STANDARD.decode(b).ok()) {
                    if b.len() < 8 {
                        self.fail_all(RvError::Protocol("message shorter than sequence prefix".into()));
                        return;
                    }
                    let seq = u64::from_be_bytes(b[..8].try_into().unwrap());
                    // Resends after a rejoin reuse the number: drop anything already delivered.
                    if self.last_seq.is_some_and(|l| seq <= l) {
                        return;
                    }
                    self.last_seq = Some(seq);
                    self.queue.push_back(b[8..].to_vec());
                    self.flush_waiters();
                }
            }
            "peer_joined" => {
                self.peer_joined = true;
                self.peer_left = false;
                self.flush_waiters();
                self.peer_returned().await;
            }
            "peer_back" => self.peer_returned().await,
            "peer_left" => {
                if self.multi {
                    self.peer_left = true;
                    if let Some(p) = self.send.take() {
                        let _ = p.reply.send(Err(RvError::PeerLeft));
                    }
                    self.flush_waiters();
                } else {
                    self.fail_all(RvError::PeerLeft);
                }
            }
            "expired" => self.fail_all(RvError::Expired),
            "kept" => match self.expect_kept.pop_front() {
                Some(Expect::Keep(r)) => {
                    let _ = r.send(Ok(()));
                }
                Some(Expect::Barrier(tid)) => {
                    if self.send.as_ref().is_some_and(|p| p.tid == tid && p.waiting_until.is_none()) {
                        let _ = self.send.take().unwrap().reply.send(Ok(()));
                    }
                }
                None => {}
            },
            "error" => {
                let code = v["code"].as_str().unwrap_or("unknown");
                if code == "no_peer" {
                    self.on_no_peer().await;
                } else if matches!(self.expect_kept.front(), Some(Expect::Keep(_))) {
                    if let Some(Expect::Keep(r)) = self.expect_kept.pop_front() {
                        let _ = r.send(Err(map_code(code)));
                    }
                } else {
                    self.fail_all(map_code(code));
                }
            }
            _ => {}
        }
    }

    async fn on_no_peer(&mut self) {
        let Some(p) = self.send.as_mut() else { return };
        if p.retried {
            let p = self.send.take().unwrap();
            let _ = p.reply.send(Err(RvError::PeerLeft));
        } else {
            p.waiting_until = Some(Instant::now() + PEER_WAIT);
            p.ack_by = None;
        }
    }

    /// The other side is (back) on the socket: resend a message that was refused.
    async fn peer_returned(&mut self) {
        let waiting = self.send.as_ref().is_some_and(|p| p.waiting_until.is_some());
        if waiting {
            if let Some(p) = self.send.as_mut() {
                p.retried = true;
            }
            if !self.transmit().await {
                self.reconnect().await;
            }
        }
    }

    /// Socket dropped: rejoin with the token (immediately, then after 1, 2, 4,
    /// 8, 15 s), all within one 30 s window measured from now.
    async fn reconnect(&mut self) {
        if self.terminal.is_some() {
            return;
        }
        self.ws = None;
        // Any unanswered `keep` is lost with the socket; stale barriers too.
        for x in std::mem::take(&mut self.expect_kept) {
            if let Expect::Keep(r) = x {
                let _ = r.send(Err(RvError::Network("socket dropped".into())));
            }
        }
        if let Some(p) = self.send.as_mut() {
            p.ack_by = None;
        }
        let deadline = Instant::now() + RECONNECT_WINDOW;
        let mut last = RvError::Network("reconnect failed".into());
        for attempt in 0..=BACKOFF_SECS.len() {
            if attempt > 0 {
                let wake = (Instant::now() + Duration::from_secs(BACKOFF_SECS[attempt - 1])).min(deadline);
                tokio::select! {
                    _ = sleep_until(wake) => {}
                    _ = &mut self.dead => return,
                }
                if Instant::now() >= deadline {
                    break;
                }
            }
            let attempt_res = tokio::select! {
                r = tokio::time::timeout_at(deadline, rejoin(&self.url, &self.slot, &self.token)) => r,
                _ = &mut self.dead => return,
            };
            match attempt_res {
                Ok(Ok(ws)) => {
                    self.ws = Some(ws);
                    self.ping_out = None;
                    self.ping_due = Instant::now() + PING_EVERY;
                    // Resend an unacknowledged message on the new socket.
                    if let Some(p) = self.send.as_mut() {
                        p.retried = false;
                    }
                    if self.send.is_some() && !self.transmit().await {
                        return Box::pin(self.reconnect()).await;
                    }
                    return;
                }
                Ok(Err(e @ (RvError::BadToken | RvError::NotFound))) => {
                    self.fail_all(e);
                    return;
                }
                Ok(Err(e)) => last = e,
                Err(_) => {
                    last = RvError::Network("reconnect timed out".into());
                    break;
                }
            }
        }
        self.fail_all(last);
    }
}

async fn rejoin(url: &str, slot: &str, token: &str) -> Result<Ws, RvError> {
    let (ws, _) = request(url, json!({"t":"rejoin","slot":slot,"token":token}), "rejoined").await?;
    Ok(ws)
}

fn frame_for(seq: u64, body: &[u8]) -> String {
    let mut buf = Vec::with_capacity(8 + body.len());
    buf.extend_from_slice(&seq.to_be_bytes());
    buf.extend_from_slice(body);
    json!({"t":"msg","body":STANDARD.encode(buf)}).to_string()
}

//! Sender side of a code-mode transfer: offers the files, then answers the
//! receiver's per-file requests, each on its own unidirectional stream.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::AsyncReadExt;
use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::events::{Event, EventTx};
use crate::net::{self, Connection, End, RecvStream, SendStream};
use crate::paths::PathError;
use crate::wire::{read_msg_opt, write_msg, Control, DataHeader, Outgoing, WireError};

/// Reads from disk and from the network happen in pieces of this size.
pub(crate) const CHUNK: usize = 1 << 20;
/// Progress events are sent at most this often (plus one final event).
pub(crate) const PROGRESS_EVERY: Duration = Duration::from_millis(250);
/// How long a side waits for its last control message to reach the peer.
pub(crate) const LINGER: Duration = Duration::from_secs(3);
/// `FileFailed` reason when a source file no longer matches the offer.
pub const CHANGED: &str = "changed while sending";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransferError {
    /// The connection was lost. Part files are kept, so the transfer can resume.
    Disconnected,
    /// Cancelled by either side.
    Cancelled,
    /// The receiver said no.
    Declined,
    NoSpace { need: u64, have: u64 },
    Path(PathError),
    /// A local disk error.
    Io(String),
    Wire(WireError),
    Protocol(String),
}

impl std::fmt::Display for TransferError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransferError::Disconnected => f.write_str("connection lost"),
            TransferError::Cancelled => f.write_str("cancelled"),
            TransferError::Declined => f.write_str("they declined"),
            TransferError::NoSpace { need, have } => {
                write!(f, "Not enough space: need {need}, have {have}")
            }
            TransferError::Path(e) => write!(f, "bad path: {e}"),
            TransferError::Io(e) => write!(f, "disk error: {e}"),
            TransferError::Wire(e) => write!(f, "{e}"),
            TransferError::Protocol(e) => write!(f, "protocol error: {e}"),
        }
    }
}

impl std::error::Error for TransferError {}

impl From<WireError> for TransferError {
    /// Stream I/O failures mean the connection is gone; anything else is a bad peer.
    fn from(e: WireError) -> Self {
        match e {
            WireError::Io(_) => TransferError::Disconnected,
            other => TransferError::Wire(other),
        }
    }
}

impl From<PathError> for TransferError {
    fn from(e: PathError) -> Self {
        TransferError::Path(e)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendOutcome {
    /// The receiver ended the session after taking what it wanted.
    Completed,
    Declined,
    Cancelled,
}

type Inbox = mpsc::UnboundedReceiver<Result<Option<Control>, WireError>>;

/// Serves one receiver over `conn` until it finishes, declines or either side cancels.
///
/// Waits for the receiver's control stream and its `Ready`, sends the `Offer`,
/// then streams every requested file. A lost connection gives
/// `Err(TransferError::Disconnected)`; the caller may reconnect and call `serve` again.
pub async fn serve(
    conn: Connection,
    out: Arc<Outgoing>,
    events: EventTx,
    cancel: CancellationToken,
) -> Result<SendOutcome, TransferError> {
    let (send, mut recv) = {
        let mut opening = std::pin::pin!(send_offer(&conn, &out));
        tokio::select! {
            r = &mut opening => r?,
            _ = cancel.cancelled() => {
                // Before `opening` drops its stream: that would end the stream
                // normally, as if a cut-off offer were all there is.
                net::end(&conn, End::Cancelled);
                return Ok(SendOutcome::Cancelled);
            }
        }
    };
    let ctl = Arc::new(Mutex::new(send));

    // read_msg isn't cancel-safe, so one reader owns the stream and forwards messages.
    let (tx, mut inbox) = mpsc::unbounded_channel();
    let reader = async move {
        loop {
            let m = read_msg_opt::<Control>(&mut recv).await;
            let more = matches!(m, Ok(Some(_)));
            if tx.send(m).is_err() || !more {
                break;
            }
        }
        std::future::pending::<()>().await
    };
    let progress: Arc<[AtomicU64]> = out.offer.files.iter().map(|_| AtomicU64::new(0)).collect();
    let mut server = Server {
        conn,
        out,
        events,
        ctl,
        tasks: JoinSet::new(),
        progress,
        meter: Meter::new(),
    };
    tokio::select! {
        r = server.run(&mut inbox, &cancel) => r,
        _ = reader => unreachable!("the reader never finishes"),
    }
    // Dropping `server` aborts any file tasks still running.
}

/// Takes the receiver's control stream, waits for its `Ready` and sends the
/// offer. Every step can wait forever for a receiver that does nothing: a big
/// offer doesn't even fit the stream's window unless the receiver reads it.
async fn send_offer(
    conn: &Connection,
    out: &Outgoing,
) -> Result<(SendStream, RecvStream), TransferError> {
    let (mut send, mut recv) = conn.accept_bi().await.map_err(|_| TransferError::Disconnected)?;
    let first = read_msg_opt::<Control>(&mut recv).await?;
    if first != Some(Control::Ready) {
        return Err(TransferError::Protocol(format!("expected Ready, got {first:?}")));
    }
    write_msg(&mut send, &Control::Offer(out.offer.clone())).await?;
    Ok((send, recv))
}

struct Server {
    conn: Connection,
    out: Arc<Outgoing>,
    events: EventTx,
    ctl: Arc<Mutex<SendStream>>,
    tasks: JoinSet<Result<(), TransferError>>,
    /// Per file: how far into the file we have read and sent.
    progress: Arc<[AtomicU64]>,
    meter: Meter,
}

impl Server {
    async fn run(
        &mut self,
        inbox: &mut Inbox,
        cancel: &CancellationToken,
    ) -> Result<SendOutcome, TransferError> {
        let mut accepted = false;
        let mut tick = tokio::time::interval(PROGRESS_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(self.stop().await),
                m = inbox.recv() => match m {
                    Some(Ok(Some(Control::Accept))) => accepted = true,
                    Some(Ok(Some(Control::Decline))) if !accepted => {
                        linger(&mut *self.ctl.lock().await).await;
                        return Ok(SendOutcome::Declined);
                    }
                    Some(Ok(Some(Control::Request { file, offset }))) if accepted => {
                        self.tasks.spawn(send_file(
                            self.conn.clone(),
                            self.ctl.clone(),
                            self.out.clone(),
                            file,
                            offset,
                            self.progress.clone(),
                            self.events.clone(),
                        ));
                    }
                    Some(Ok(Some(Control::Cancel))) => {
                        self.tasks.abort_all();
                        return Ok(SendOutcome::Cancelled);
                    }
                    Some(Ok(None)) if accepted => {
                        // The receiver has resolved every file and closed its side.
                        // Files it asked for but doesn't read can block forever.
                        loop {
                            tokio::select! {
                                biased;
                                _ = cancel.cancelled() => return Ok(self.stop().await),
                                r = self.tasks.join_next() => match r {
                                    Some(r) => task_result(r)?,
                                    None => break,
                                },
                            }
                        }
                        self.emit_progress(true);
                        linger(&mut *self.ctl.lock().await).await;
                        return Ok(SendOutcome::Completed);
                    }
                    Some(Ok(other)) => {
                        return Err(TransferError::Protocol(format!("unexpected {other:?}")));
                    }
                    Some(Err(e)) => return Err(e.into()),
                    None => return Err(TransferError::Disconnected),
                },
                Some(r) = self.tasks.join_next(), if !self.tasks.is_empty() => task_result(r)?,
                _ = tick.tick() => self.emit_progress(false),
            }
        }
    }

    /// Stops sending and tells the receiver, within a few seconds.
    async fn stop(&mut self) -> SendOutcome {
        self.tasks.abort_all();
        let mut ctl = self.ctl.lock().await; // an aborted task lets go of it
        let _ = tokio::time::timeout(LINGER, write_msg(&mut *ctl, &Control::Cancel)).await;
        linger(&mut ctl).await;
        SendOutcome::Cancelled
    }

    fn emit_progress(&mut self, force: bool) {
        let done = self.progress.iter().map(|p| p.load(Ordering::Relaxed)).sum();
        if let Some(e) = self.meter.event(done, self.out.offer.total_size(), force) {
            let _ = self.events.send(e);
        }
    }
}

fn task_result(r: Result<Result<(), TransferError>, tokio::task::JoinError>) -> Result<(), TransferError> {
    match r {
        Ok(r) => r,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(_) => Ok(()),
    }
}

/// Finish our side of the control stream and give the peer a moment to receive it.
pub(crate) async fn linger(ctl: &mut SendStream) {
    let _ = ctl.finish();
    let _ = tokio::time::timeout(LINGER, ctl.stopped()).await;
}

/// Rate-limits progress events and measures throughput.
pub(crate) struct Meter {
    last_at: Option<Instant>,
    last_done: u64,
}

impl Meter {
    pub(crate) fn new() -> Self {
        Meter { last_at: None, last_done: 0 }
    }

    /// A progress event if `force`d, or if something changed and the last
    /// event is at least `PROGRESS_EVERY` old.
    pub(crate) fn event(&mut self, done: u64, total: u64, force: bool) -> Option<Event> {
        let now = Instant::now();
        let due = self.last_at.is_none_or(|t| now - t >= PROGRESS_EVERY);
        if !force && (!due || done == self.last_done) {
            return None;
        }
        let bytes_per_sec = match self.last_at {
            Some(t) if now > t => {
                let secs = (now - t).as_secs_f64();
                (done.saturating_sub(self.last_done) as f64 / secs) as u64
            }
            _ => 0,
        };
        self.last_at = Some(now);
        self.last_done = done;
        Some(Event::Progress { done, total, bytes_per_sec })
    }
}

enum Fail {
    /// The file on disk no longer matches the offer.
    Changed,
    /// The receiver asked for an offset past the end.
    BadOffset,
    /// The receiver stopped this file's stream.
    Stopped,
    /// The connection is gone.
    Lost,
}

async fn send_file(
    conn: Connection,
    ctl: Arc<Mutex<SendStream>>,
    out: Arc<Outgoing>,
    file: u32,
    offset: u64,
    progress: Arc<[AtomicU64]>,
    events: EventTx,
) -> Result<(), TransferError> {
    let i = file as usize;
    let (Some(entry), Some(src)) = (out.offer.files.get(i), out.sources.get(i)) else {
        let reason = "no such file".to_string();
        return reply(&ctl, &Control::FileFailed { file, reason }).await;
    };
    let path = entry.path.clone();
    let failed = |reason: &str| Event::FileFailed { path: path.clone(), reason: reason.to_string() };
    match stream_file(&conn, src, entry.size, file, offset, &progress[i]).await {
        Ok(hash) => {
            reply(&ctl, &Control::FileDone { file, hash }).await?;
            let _ = events.send(Event::FileFinished { path: path.clone() });
            Ok(())
        }
        Err(Fail::Changed) => {
            progress[i].store(0, Ordering::Relaxed);
            let reason = CHANGED.to_string();
            reply(&ctl, &Control::FileFailed { file, reason }).await?;
            let _ = events.send(failed(CHANGED));
            Ok(())
        }
        Err(Fail::BadOffset) => {
            let reason = "bad offset".to_string();
            reply(&ctl, &Control::FileFailed { file, reason }).await
        }
        Err(Fail::Stopped) => {
            let _ = events.send(failed("the receiver couldn't save this file"));
            Ok(())
        }
        Err(Fail::Lost) => Err(TransferError::Disconnected),
    }
}

async fn reply(ctl: &Mutex<SendStream>, msg: &Control) -> Result<(), TransferError> {
    write_msg(&mut *ctl.lock().await, msg).await.map_err(Into::into)
}

/// Hashes `[0, offset)` without sending it, then streams `[offset, size)` on a
/// new uni stream while hashing. Returns the BLAKE3 hash of the whole file.
async fn stream_file(
    conn: &Connection,
    src: &Path,
    size: u64,
    file: u32,
    offset: u64,
    progress: &AtomicU64,
) -> Result<[u8; 32], Fail> {
    let mut f = tokio::fs::File::open(src).await.map_err(|_| Fail::Changed)?;
    let len = f.metadata().await.map_err(|_| Fail::Changed)?.len();
    if len != size {
        return Err(Fail::Changed);
    }
    if offset > size {
        return Err(Fail::BadOffset);
    }
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; CHUNK];
    let mut pos = 0u64;
    while pos < offset {
        let want = (offset - pos).min(CHUNK as u64) as usize;
        match f.read(&mut buf[..want]).await {
            Ok(0) | Err(_) => return Err(Fail::Changed),
            Ok(n) => {
                hasher.update(&buf[..n]);
                pos += n as u64;
            }
        }
    }
    progress.store(offset, Ordering::Relaxed);

    let lost_or_stopped = || if conn.close_reason().is_some() { Fail::Lost } else { Fail::Stopped };
    let mut s = conn.open_uni().await.map_err(|_| Fail::Lost)?;
    s.write_all(&DataHeader { file, offset }.to_bytes())
        .await
        .map_err(|_| lost_or_stopped())?;
    while pos < size {
        let want = (size - pos).min(CHUNK as u64) as usize;
        let n = match f.read(&mut buf[..want]).await {
            Ok(0) | Err(_) => {
                let _ = s.reset(1u32.into());
                return Err(Fail::Changed);
            }
            Ok(n) => n,
        };
        hasher.update(&buf[..n]);
        s.write_all(&buf[..n]).await.map_err(|_| lost_or_stopped())?;
        pos += n as u64;
        progress.store(pos, Ordering::Relaxed);
        note_streamed(conn, n as u64);
    }
    // Grown or shrunk meanwhile: what we sent is no longer the file.
    if f.metadata().await.map(|m| m.len()).ok() != Some(size) {
        let _ = s.reset(1u32.into());
        return Err(Fail::Changed);
    }
    s.finish().map_err(|_| Fail::Lost)?;
    Ok(*hasher.finalize().as_bytes())
}

#[cfg(not(feature = "testing"))]
fn note_streamed(_conn: &Connection, _n: u64) {}

#[cfg(feature = "testing")]
fn note_streamed(conn: &Connection, n: u64) {
    hooks::note(conn, n);
}

/// Closes the next connection(s) once `bytes` file bytes in total have been
/// streamed by `serve` (counted across all connections from now on); fires once.
#[cfg(feature = "testing")]
pub fn test_drop_after(bytes: u64) {
    *hooks::DROP.lock().unwrap() = Some((bytes, 0));
}

/// File bytes streamed so far (all `serve` calls in this process) to `peer`.
#[cfg(feature = "testing")]
pub fn test_bytes_streamed(peer: crate::net::PeerId) -> u64 {
    hooks::STREAMED.lock().unwrap().get(&peer).copied().unwrap_or(0)
}

#[cfg(feature = "testing")]
mod hooks {
    use std::collections::HashMap;
    use std::sync::{LazyLock, Mutex};

    use crate::net::{Connection, PeerId};

    /// `(drop after, streamed since armed)`.
    pub(super) static DROP: Mutex<Option<(u64, u64)>> = Mutex::new(None);
    pub(super) static STREAMED: LazyLock<Mutex<HashMap<PeerId, u64>>> =
        LazyLock::new(Default::default);

    pub(super) fn note(conn: &Connection, n: u64) {
        *STREAMED.lock().unwrap().entry(conn.remote_id()).or_default() += n;
        let mut drop = DROP.lock().unwrap();
        if let Some((after, seen)) = drop.as_mut() {
            *seen += n;
            if *seen >= *after {
                *drop = None;
                conn.close(0u32.into(), b"test drop");
            }
        }
    }
}

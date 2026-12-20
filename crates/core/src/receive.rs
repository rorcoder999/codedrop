//! Receiver side of a code-mode transfer: fetches the offer, plans where every
//! file goes, then downloads up to 4 files at a time into `.codedrop-part`
//! files, verifying each against the sender's BLAKE3 hash.
//!
//! Routing: the control stream is read by one forwarding future (reads aren't
//! cancel-safe). Each incoming uni stream starts with a `DataHeader`; a small
//! task reads it, then the main loop hands that file's open part writer to a
//! drain task that copies the stream into it. A file completes only when both
//! its data stream reached EOF and its `FileDone` arrived, in either order.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::events::{Event, EventTx};
use crate::net::{Connection, RecvStream, SendStream};
use crate::paths::{part_path, sanitize_rel, unique_path, PathError};
use crate::send::{linger, Meter, CHUNK, LINGER, PROGRESS_EVERY};
use crate::wire::{read_msg_opt, read_msg_with, write_msg, Control, DataHeader, Offer, WireError};

pub use crate::send::TransferError;

/// Files downloaded at the same time.
pub const MAX_IN_FLIGHT: usize = 4;

/// New names tried for one file whose part is taken before giving up on it.
const MAX_RENAMES: u32 = 100;

/// Our end of the control stream.
pub struct Ctl {
    send: SendStream,
    recv: RecvStream,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Planned {
    /// Index into the offer's file list (the wire `file` id).
    pub index: u32,
    /// Where it lands, relative to the destination, `/`-separated.
    pub rel: String,
    pub final_path: PathBuf,
    pub part_path: PathBuf,
    pub size: u64,
}

/// Where every offered file goes. Reuse the same `Plan` for every `download`
/// of one transfer: it remembers which files are already done.
#[derive(Debug)]
pub struct Plan {
    pub files: Vec<Planned>,
    /// Empty directories to create.
    pub dirs: Vec<PathBuf>,
    state: std::sync::Mutex<PlanState>,
}

#[derive(Debug, Default)]
struct PlanState {
    /// Offer indices that finished or failed.
    resolved: HashSet<u32>,
    /// Bytes of the files that finished.
    finished_bytes: u64,
    /// Final and part path for files renamed at download time (a part file
    /// appeared under the planned name).
    moved: HashMap<u32, (PathBuf, PathBuf)>,
    /// Keys of every final and part path this plan uses or reserved.
    used: HashSet<String>,
}

impl Plan {
    pub fn total_size(&self) -> u64 {
        self.files.iter().map(|f| f.size).sum()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, PlanState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Reserves a new `stem (n).ext` next to `taken` that is free on disk and
    /// in this plan. Returns it and its part path.
    fn pick_new(&self, taken: &Path) -> (PathBuf, PathBuf) {
        let mut st = self.state();
        let fin = numbered_free(taken, &st.used);
        let part = part_path(&fin);
        st.used.insert(key(&fin));
        st.used.insert(key(&part));
        (fin, part)
    }

    /// Final and part path of file `i`, after any rename at download time.
    fn paths(&self, i: usize) -> (PathBuf, PathBuf) {
        let f = &self.files[i];
        self.state()
            .moved
            .get(&f.index)
            .cloned()
            .unwrap_or_else(|| (f.final_path.clone(), f.part_path.clone()))
    }

    /// Opens and locks file `i`'s part. An existing part is resumed if it has
    /// at most `keep` bytes, else emptied, so `keep` 0 always starts over. If
    /// another transfer holds that part, moves this file to a new name and
    /// starts a fresh part there.
    pub(crate) async fn open(&self, i: usize, keep: u64) -> io::Result<OpenPart> {
        let mut renames = 0;
        loop {
            let (fin, part) = self.paths(i);
            let opened = tokio::task::spawn_blocking(move || open_part(&part, keep))
                .await
                .map_err(io::Error::other)??;
            match opened {
                Some(o) => return Ok(o),
                None if renames == MAX_RENAMES => {
                    return Err(io::Error::other("no free file name"));
                }
                None => {
                    renames += 1;
                    let new = self.pick_new(&fin);
                    self.state().moved.insert(self.files[i].index, new);
                }
            }
        }
    }

    /// Moves file `i`'s complete part into place without ever replacing a
    /// file; deletes the part if that fails. `held` is the open part: it stays
    /// locked until it has its final name, so no other transfer can adopt it
    /// in between. Returns the file's path for events. Blocks on disk.
    pub(crate) fn deliver(&self, i: usize, held: std::fs::File) -> (String, io::Result<()>) {
        let f = &self.files[i];
        let (mut target, part) = self.paths(i);
        let moved = loop {
            match move_no_replace(&part, &target) {
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    target = self.pick_new(&target).0; // never overwrite
                }
                r => break r,
            }
        };
        drop(held);
        if moved.is_ok() {
            let mut st = self.state();
            st.resolved.insert(f.index);
            st.finished_bytes += f.size;
        } else {
            discard_part(&part);
        }
        (rel_for(&f.rel, &target), moved)
    }

    /// Deletes file `i`'s part, if possible while still holding it. `held` is
    /// an error when the handle, and with it the lock, is gone. Blocks on disk.
    pub(crate) fn discard_open(&self, i: usize, held: io::Result<std::fs::File>) {
        let part = self.paths(i).1;
        match held {
            Ok(_held) => {
                let _ = std::fs::remove_file(&part);
            }
            Err(_) => discard_part(&part),
        }
    }

    /// File `i`'s path for events, after any rename at download time.
    pub(crate) fn rel(&self, i: usize) -> String {
        rel_for(&self.files[i].rel, &self.paths(i).0)
    }

    /// Deletes the part files of every file of this plan that isn't done,
    /// except parts another transfer holds. `download` does this itself when
    /// cancelled; call it when giving up between two downloads. Blocks on disk.
    pub fn discard_parts(&self) {
        for (i, f) in self.files.iter().enumerate() {
            let resolved = self.state().resolved.contains(&f.index);
            if !resolved {
                discard_part(&self.paths(i).1);
            }
        }
    }
}

fn io_err(e: io::Error) -> TransferError {
    TransferError::Io(e.to_string())
}

/// Opens the control stream, says `Ready` and reads the sender's `Offer`.
pub async fn fetch_offer(conn: &Connection) -> Result<(Ctl, Offer), TransferError> {
    fetch_offer_with(conn, || {}).await
}

/// Like [`fetch_offer`]; calls `arrived` whenever some bytes have come in.
pub async fn fetch_offer_with(
    conn: &Connection,
    arrived: impl FnMut(),
) -> Result<(Ctl, Offer), TransferError> {
    let (mut send, mut recv) = conn.open_bi().await.map_err(|_| TransferError::Disconnected)?;
    write_msg(&mut send, &Control::Ready).await?;
    match read_msg_with(&mut recv, arrived).await? {
        Some(Control::Offer(offer)) => Ok((Ctl { send, recv }, offer)),
        Some(other) => Err(TransferError::Protocol(format!("expected an offer, got {other:?}"))),
        None => Err(TransferError::Protocol("sender closed before offering".into())),
    }
}

pub async fn send_accept(ctl: &mut Ctl) -> Result<(), TransferError> {
    write_msg(&mut ctl.send, &Control::Accept).await.map_err(Into::into)
}

/// Says no and waits briefly until the sender has the message.
pub async fn send_decline(ctl: &mut Ctl) -> Result<(), TransferError> {
    write_msg(&mut ctl.send, &Control::Decline).await?;
    linger(&mut ctl.send).await;
    Ok(())
}

/// Fails with `NoSpace` if the volume holding `dest` (or its nearest existing
/// ancestor) has less than `need` bytes available.
pub fn check_space(dest: &Path, need: u64) -> Result<(), TransferError> {
    let mut at = dest;
    while !at.exists() {
        match at.parent() {
            Some(p) if !p.as_os_str().is_empty() => at = p,
            _ => {
                at = Path::new(".");
                break;
            }
        }
    }
    let have = fs4::available_space(at).map_err(io_err)?;
    if have < need {
        Err(TransferError::NoSpace { need, have })
    } else {
        Ok(())
    }
}

/// Case-insensitive key: Windows and most Android storage ignore case.
fn key(p: &Path) -> String {
    p.to_string_lossy().to_lowercase()
}

fn split_name(name: &str) -> (&str, &str) {
    match name.rfind('.') {
        Some(i) if i > 0 => (&name[..i], &name[i..]),
        _ => (name, ""),
    }
}

/// A free name for a top-level folder: `Photos`, `Photos (1)`, ...
fn unique_dir(dest: &Path, name: &str, used: &HashSet<String>) -> PathBuf {
    let free = |p: &Path| !used.contains(&key(p)) && p.symlink_metadata().is_err();
    let first = dest.join(name);
    if free(&first) {
        return first;
    }
    (1u32..)
        .map(|n| dest.join(format!("{name} ({n})")))
        .find(|p| free(p))
        .expect("some name is free")
}

/// Neither `p` nor its part path is used by this plan.
fn unused(p: &Path, used: &HashSet<String>) -> bool {
    !used.contains(&key(p)) && !used.contains(&key(&part_path(p)))
}

/// The planned name if nothing is there (or only its part file, which we
/// resume unless another transfer holds its lock), else `stem (n).ext`.
fn unique_file(cand: PathBuf, used: &HashSet<String>) -> PathBuf {
    if unused(&cand, used) && cand.symlink_metadata().is_err() {
        return cand;
    }
    numbered_free(&cand, used)
}

/// `stem (n).ext` with neither file nor part on disk nor in `used`.
fn numbered_free(cand: &Path, used: &HashSet<String>) -> PathBuf {
    let name = cand.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let (stem, ext) = split_name(&name);
    (1u32..)
        .map(|n| cand.with_file_name(format!("{stem} ({n}){ext}")))
        .find(|p| unused(p, used) && unique_path(p) == *p)
        .expect("some name is free")
}

fn rel_string(dest: &Path, p: &Path) -> String {
    let rel = p.strip_prefix(dest).unwrap_or(p);
    rel.components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

/// Decides where each offered file and empty folder goes under `dest`.
///
/// Each top-level folder name is made unique once (`Photos` → `Photos (1)`).
/// Every file is then checked against what is on disk and what this plan
/// already uses, so two selected `pics/` folders can't overwrite each other.
/// A name whose `.codedrop-part` exists while the file itself doesn't is kept,
/// so the download resumes that part.
pub fn plan(offer: &Offer, dest: &Path) -> Result<Plan, PathError> {
    let mut tops: HashMap<String, PathBuf> = HashMap::new();
    let mut used: HashSet<String> = HashSet::new();

    let mut folder_root = |first: &str, used: &mut HashSet<String>| -> PathBuf {
        tops.entry(first.to_lowercase())
            .or_insert_with(|| {
                let d = unique_dir(dest, first, used);
                used.insert(key(&d));
                d
            })
            .clone()
    };
    let split = |p: &Path| -> (String, PathBuf) {
        let mut comps = p.components();
        let first = comps.next().map(|c| c.as_os_str().to_string_lossy().into_owned());
        (first.unwrap_or_default(), comps.as_path().to_path_buf())
    };

    let mut files = Vec::with_capacity(offer.files.len());
    for (i, f) in offer.files.iter().enumerate() {
        let rel = sanitize_rel(&f.path)?;
        let (first, rest) = split(&rel);
        let cand = if rest.as_os_str().is_empty() {
            dest.join(&first)
        } else {
            folder_root(&first, &mut used).join(rest)
        };
        let final_path = unique_file(cand, &used);
        used.insert(key(&final_path));
        used.insert(key(&part_path(&final_path)));
        files.push(Planned {
            index: i as u32,
            rel: rel_string(dest, &final_path),
            part_path: part_path(&final_path),
            final_path,
            size: f.size,
        });
    }
    let mut dirs = Vec::with_capacity(offer.empty_dirs.len());
    for d in &offer.empty_dirs {
        let rel = sanitize_rel(d)?;
        let (first, rest) = split(&rel);
        dirs.push(folder_root(&first, &mut used).join(rest));
    }
    let state = PlanState { used, ..Default::default() };
    Ok(Plan { files, dirs, state: std::sync::Mutex::new(state) })
}

type Inbox = mpsc::UnboundedReceiver<Result<Option<Control>, WireError>>;

/// Downloads every file of `plan` that isn't done yet.
///
/// Returns `Ok(())` once every file finished or failed (each reported by
/// `FileFinished` / `FileFailed`), then sends `Finished`.
/// A lost connection gives `Err(Disconnected)` and keeps the part files: call
/// `fetch_offer`, `send_accept` and `download` again with the same `plan` to
/// resume. Cancelling (ours or the sender's) deletes this plan's part files and
/// gives `Err(Cancelled)`.
pub async fn download(
    conn: &Connection,
    ctl: &mut Ctl,
    plan: &Plan,
    events: &EventTx,
    cancel: &CancellationToken,
) -> Result<(), TransferError> {
    for d in &plan.dirs {
        tokio::fs::create_dir_all(d).await.map_err(io_err)?;
    }
    let Ctl { send, recv } = ctl;
    let (tx, mut inbox) = mpsc::unbounded_channel();
    let reader = async move {
        loop {
            let m = read_msg_opt::<Control>(recv).await;
            let more = matches!(m, Ok(Some(_)));
            if tx.send(m).is_err() || !more {
                break;
            }
        }
        std::future::pending::<()>().await
    };
    let mut down = Down::new(conn, plan, events);
    let work = async {
        let r = down.run(send, &mut inbox, cancel).await;
        down.shutdown().await;
        match r {
            Ok(()) => {
                // Close our side, then wait for the sender to close its side so
                // it has seen ours before anyone closes the connection.
                let _ = send.finish();
                let _ = tokio::time::timeout(LINGER, async {
                    while let Some(Ok(Some(_))) = inbox.recv().await {}
                })
                .await;
                down.emit_progress(true);
                let _ = events.send(Event::Finished);
                Ok(())
            }
            Err(TransferError::Cancelled) => {
                plan.discard_parts();
                linger(send).await;
                Err(TransferError::Cancelled)
            }
            Err(e) => Err(e),
        }
    };
    tokio::select! {
        r = work => r,
        _ = reader => unreachable!("the reader never finishes"),
    }
}

/// An open part file and the hash of everything in it.
struct Writer {
    file: BufWriter<tokio::fs::File>,
    hasher: blake3::Hasher,
    pos: u64,
}

impl Writer {
    fn new(file: std::fs::File, hasher: blake3::Hasher, pos: u64) -> Self {
        Writer {
            file: BufWriter::with_capacity(CHUNK, tokio::fs::File::from_std(file)),
            hasher,
            pos,
        }
    }

    /// Flushes and returns the std handle, still open and still holding the
    /// part's lock.
    async fn into_std(self) -> io::Result<std::fs::File> {
        flush_into_std(self.file).await
    }

    /// Flushes and closes the file handle, releasing its lock.
    async fn close(self) {
        drop(self.into_std().await);
    }
}

/// Flushes and returns the std handle, still open and still holding its lock.
pub(crate) async fn flush_into_std(
    mut file: BufWriter<tokio::fs::File>,
) -> io::Result<std::fs::File> {
    let flushed = file.flush().await;
    let file = file.into_inner().into_std().await;
    flushed.map(|()| file)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Data {
    /// Requested; its stream hasn't arrived.
    Waiting,
    /// A drain task owns the writer.
    Draining,
    /// The stream ended cleanly.
    Eof,
    /// The stream broke (reset, too much data, or we stopped).
    Broken,
}

enum DrainEnd {
    Eof,
    Broken,
    WriteFailed(String),
}

struct Slot {
    plan_i: usize,
    final_path: PathBuf,
    part_path: PathBuf,
    /// `None` while a drain task owns it.
    writer: Option<Writer>,
    data: Data,
    sender_hash: Option<[u8; 32]>,
    failed: Option<String>,
    retried: bool,
}

struct Down<'a> {
    conn: &'a Connection,
    plan: &'a Plan,
    events: &'a EventTx,
    pending: VecDeque<usize>,
    slots: HashMap<u32, Slot>,
    headers: JoinSet<Option<(DataHeader, RecvStream)>>,
    drains: JoinSet<(u32, Writer, DrainEnd)>,
    /// Tells drain tasks to stop at the next chunk.
    stop: CancellationToken,
    /// Bytes on disk for this plan (finished files + verified-so-far parts).
    done: Arc<AtomicU64>,
    meter: Meter,
}

impl<'a> Down<'a> {
    fn new(conn: &'a Connection, plan: &'a Plan, events: &'a EventTx) -> Self {
        let (pending, finished) = {
            let st = plan.state();
            let pending = (0..plan.files.len())
                .filter(|&i| !st.resolved.contains(&plan.files[i].index))
                .collect();
            (pending, st.finished_bytes)
        };
        Down {
            conn,
            plan,
            events,
            pending,
            slots: HashMap::new(),
            headers: JoinSet::new(),
            drains: JoinSet::new(),
            stop: CancellationToken::new(),
            done: Arc::new(AtomicU64::new(finished)),
            meter: Meter::new(),
        }
    }

    async fn run(
        &mut self,
        ctl: &mut SendStream,
        inbox: &mut Inbox,
        cancel: &CancellationToken,
    ) -> Result<(), TransferError> {
        let mut tick = tokio::time::interval(PROGRESS_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            while self.slots.len() < MAX_IN_FLIGHT {
                let Some(i) = self.pending.pop_front() else { break };
                self.start(i, ctl).await?;
            }
            if self.slots.is_empty() {
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    let _ = tokio::time::timeout(LINGER, write_msg(ctl, &Control::Cancel)).await;
                    return Err(TransferError::Cancelled);
                }
                m = inbox.recv() => self.on_control(m, ctl).await?,
                s = self.conn.accept_uni() => {
                    let s = s.map_err(|_| TransferError::Disconnected)?;
                    self.headers.spawn(read_header(s));
                }
                Some(h) = self.headers.join_next(), if !self.headers.is_empty() => {
                    if let Ok(Some((header, stream))) = h {
                        self.on_stream(header, stream)?;
                    }
                }
                Some(d) = self.drains.join_next(), if !self.drains.is_empty() => {
                    let (file, writer, end) = match d {
                        Ok(d) => d,
                        Err(e) => std::panic::resume_unwind(e.into_panic()),
                    };
                    self.on_drained(file, writer, end, ctl).await?;
                }
                _ = tick.tick() => self.emit_progress(false),
            }
        }
    }

    /// Opens (or resumes) file `i`'s part and requests the rest of it.
    async fn start(&mut self, i: usize, ctl: &mut SendStream) -> Result<(), TransferError> {
        let f = &self.plan.files[i];
        let (final_path, part) = self.plan.paths(i);
        let mut slot = Slot {
            plan_i: i,
            final_path,
            part_path: part,
            writer: None,
            data: Data::Waiting,
            sender_hash: None,
            failed: None,
            retried: false,
        };
        match self.open(&mut slot).await {
            Ok(offset) => {
                write_msg(ctl, &Control::Request { file: f.index, offset }).await?;
                self.slots.insert(f.index, slot);
            }
            Err(e) => self.report_failed(i, &slot.final_path, format!("couldn't save: {e}")),
        }
        Ok(())
    }

    /// Opens and locks the slot's part file (resuming what's in it) and
    /// returns its length. If another transfer holds that part, moves this
    /// file to a new name and starts a fresh part there.
    async fn open(&mut self, slot: &mut Slot) -> io::Result<u64> {
        let i = slot.plan_i;
        let opened = self.plan.open(i, self.plan.files[i].size).await;
        (slot.final_path, slot.part_path) = self.plan.paths(i);
        let (file, hasher, pos) = opened?;
        self.done.fetch_add(pos, Ordering::Relaxed);
        slot.writer = Some(Writer::new(file, hasher, pos));
        Ok(pos)
    }

    fn on_stream(&mut self, header: DataHeader, mut stream: RecvStream) -> Result<(), TransferError> {
        let Some(slot) = self.slots.get_mut(&header.file) else {
            // A file we already gave up on.
            let _ = stream.stop(0u32.into());
            return Ok(());
        };
        let at = slot.writer.as_ref().map(|w| w.pos);
        if slot.data != Data::Waiting || at != Some(header.offset) {
            return Err(TransferError::Protocol(format!(
                "unexpected data for file {} at {}",
                header.file, header.offset
            )));
        }
        let writer = slot.writer.take().expect("checked above");
        slot.data = Data::Draining;
        let size = self.plan.files[slot.plan_i].size;
        self.drains.spawn(drain(
            header.file,
            stream,
            writer,
            size,
            self.done.clone(),
            self.stop.clone(),
        ));
        Ok(())
    }

    async fn on_drained(
        &mut self,
        file: u32,
        writer: Writer,
        end: DrainEnd,
        ctl: &mut SendStream,
    ) -> Result<(), TransferError> {
        let slot = self.slots.get_mut(&file).expect("a draining file has a slot");
        slot.writer = Some(writer);
        match end {
            DrainEnd::Eof => slot.data = Data::Eof,
            DrainEnd::Broken => slot.data = Data::Broken,
            DrainEnd::WriteFailed(e) => {
                self.fail(file, format!("couldn't save: {e}")).await;
                return Ok(());
            }
        }
        self.settle(file, ctl).await
    }

    async fn on_control(
        &mut self,
        m: Option<Result<Option<Control>, WireError>>,
        ctl: &mut SendStream,
    ) -> Result<(), TransferError> {
        match m {
            Some(Ok(Some(Control::FileDone { file, hash }))) => {
                if let Some(slot) = self.slots.get_mut(&file) {
                    slot.sender_hash = Some(hash);
                    self.settle(file, ctl).await?;
                }
                Ok(())
            }
            Some(Ok(Some(Control::FileFailed { file, reason }))) => {
                if let Some(slot) = self.slots.get_mut(&file) {
                    slot.failed = Some(reason);
                    self.settle(file, ctl).await?;
                }
                Ok(())
            }
            Some(Ok(Some(Control::Cancel))) => Err(TransferError::Cancelled),
            Some(Ok(Some(other))) => Err(TransferError::Protocol(format!("unexpected {other:?}"))),
            Some(Ok(None)) => Err(TransferError::Protocol("sender ended the session early".into())),
            Some(Err(e)) => Err(e.into()),
            None => Err(TransferError::Disconnected),
        }
    }

    /// Completes, retries or fails a file once we know enough about it.
    async fn settle(&mut self, file: u32, ctl: &mut SendStream) -> Result<(), TransferError> {
        let slot = &self.slots[&file];
        let Some(writer) = &slot.writer else { return Ok(()) }; // still draining
        if let Some(reason) = slot.failed.clone() {
            self.fail(file, reason).await;
            return Ok(());
        }
        let Some(hash) = slot.sender_hash else { return Ok(()) };
        if slot.data == Data::Waiting {
            return Ok(()); // FileDone came first; the data stream is on its way
        }
        let size = self.plan.files[slot.plan_i].size;
        let intact = slot.data == Data::Eof
            && writer.pos == size
            && *writer.hasher.finalize().as_bytes() == hash;
        if intact {
            self.finish(file).await;
            Ok(())
        } else if !slot.retried {
            self.retry(file, ctl).await
        } else {
            self.fail(file, "integrity check failed".into()).await;
            Ok(())
        }
    }

    /// Moves a verified part into place.
    async fn finish(&mut self, file: u32) {
        let mut slot = self.slots.remove(&file).expect("slot");
        let held = match slot.writer.take() {
            Some(w) => w.into_std().await,
            None => Err(io::Error::other("no open part")),
        };
        let held = match held {
            Ok(f) => f,
            Err(e) => {
                discard_part(&slot.part_path);
                self.report_failed(slot.plan_i, &slot.final_path, format!("couldn't save: {e}"));
                return;
            }
        };
        let (path, moved) = self.plan.deliver(slot.plan_i, held);
        let _ = self.events.send(match moved {
            Ok(()) => Event::FileFinished { path },
            Err(e) => {
                self.plan.state().resolved.insert(file);
                Event::FileFailed { path, reason: format!("couldn't save: {e}") }
            }
        });
    }

    /// Empties the part (keeping it locked) and asks for the whole file again.
    async fn retry(&mut self, file: u32, ctl: &mut SendStream) -> Result<(), TransferError> {
        let mut slot = self.slots.remove(&file).expect("slot");
        let w = slot.writer.take().expect("settled files hold their writer");
        self.done.fetch_sub(w.pos, Ordering::Relaxed);
        let truncated = match w.into_std().await {
            Ok(mut f) => tokio::task::spawn_blocking(move || {
                f.set_len(0)?;
                f.seek(SeekFrom::Start(0))?;
                Ok::<_, io::Error>(f)
            })
            .await
            .map_err(io::Error::other)
            .and_then(|r| r),
            Err(e) => Err(e),
        };
        match truncated {
            Ok(f) => {
                slot.writer = Some(Writer::new(f, blake3::Hasher::new(), 0));
                slot.retried = true;
                slot.sender_hash = None;
                slot.data = Data::Waiting;
                write_msg(ctl, &Control::Request { file, offset: 0 }).await?;
                self.slots.insert(file, slot);
            }
            Err(e) => {
                discard_part(&slot.part_path);
                self.report_failed(slot.plan_i, &slot.final_path, format!("couldn't save: {e}"));
            }
        }
        Ok(())
    }

    /// Gives up on a file: deletes its part (while still holding it) and reports why.
    async fn fail(&mut self, file: u32, reason: String) {
        let mut slot = self.slots.remove(&file).expect("slot");
        if let Some(w) = slot.writer.take() {
            self.done.fetch_sub(w.pos, Ordering::Relaxed);
            self.plan.discard_open(slot.plan_i, w.into_std().await);
        }
        self.report_failed(slot.plan_i, &slot.final_path, reason);
    }

    fn report_failed(&self, i: usize, final_path: &Path, reason: String) {
        let f = &self.plan.files[i];
        self.plan.state().resolved.insert(f.index);
        let path = rel_for(&f.rel, final_path);
        let _ = self.events.send(Event::FileFailed { path, reason });
    }

    /// Stops every drain task and closes every open part file.
    async fn shutdown(&mut self) {
        self.stop.cancel();
        self.headers.abort_all();
        while self.headers.join_next().await.is_some() {}
        while let Some(d) = self.drains.join_next().await {
            let Ok((file, writer, _)) = d else { continue };
            match self.slots.get_mut(&file) {
                Some(slot) => slot.writer = Some(writer),
                None => writer.close().await,
            }
        }
        for slot in self.slots.values_mut() {
            if let Some(w) = slot.writer.take() {
                w.close().await;
            }
        }
    }

    fn emit_progress(&mut self, force: bool) {
        let done = self.done.load(Ordering::Relaxed);
        if let Some(e) = self.meter.event(done, self.plan.total_size(), force) {
            let _ = self.events.send(e);
        }
    }
}

/// `rel` with its last component replaced by `target`'s file name.
fn rel_for(rel: &str, target: &Path) -> String {
    let Some(name) = target.file_name() else { return rel.to_string() };
    let name = name.to_string_lossy();
    match rel.rsplit_once('/') {
        Some((dir, _)) => format!("{dir}/{name}"),
        None => name.into_owned(),
    }
}

/// A locked part, positioned at its end; the hash of its bytes; their number.
type OpenPart = (std::fs::File, blake3::Hasher, u64);

/// Opens `part` and takes an exclusive lock on it for the writer's lifetime.
/// An existing part is resumed: truncated if longer than `size`, otherwise
/// hashed and positioned at its end. A missing part is created.
/// `Ok(None)`: another transfer holds this part (or just created it), so the
/// caller must pick another name.
pub(crate) fn open_part(part: &Path, size: u64) -> io::Result<Option<OpenPart>> {
    open_part_hooked(part, size, &mut || {})
}

/// `open_part`; `opened` runs between opening and locking (tests race there).
fn open_part_hooked(
    part: &Path,
    size: u64,
    opened: &mut dyn FnMut(),
) -> io::Result<Option<OpenPart>> {
    if let Some(dir) = part.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let Some(mut file) = open_locked(part, true, opened)? else {
        return Ok(None);
    };
    let mut len = file.metadata()?.len();
    if len > size {
        file.set_len(0)?;
        len = 0;
    }
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; CHUNK];
    let mut read = 0u64;
    while read < len {
        let want = (len - read).min(CHUNK as u64) as usize;
        let n = file.read(&mut buf[..want])?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "part shrank"));
        }
        hasher.update(&buf[..n]);
        read += n as u64;
    }
    file.seek(SeekFrom::Start(len))?;
    Ok(Some((file, hasher, len)))
}

/// How often `open_locked` reopens a part that moved away under it.
const REOPEN_ATTEMPTS: u32 = 8;

/// The only way to get hold of a part file: opens `part` (creating it if
/// `create`), locks it, and then checks that `part` still names the locked
/// file. Without that check, a transfer finishing between our open and our
/// lock would leave us holding its delivered file. Nothing may be read,
/// written or deleted before this returns the file.
///
/// `Ok(None)`: held by another transfer, or missing and `create` is false.
fn open_locked(
    part: &Path,
    create: bool,
    opened: &mut dyn FnMut(),
) -> io::Result<Option<std::fs::File>> {
    let mut rw = std::fs::OpenOptions::new();
    rw.read(true).write(true);
    for _ in 0..REOPEN_ATTEMPTS {
        let file = match rw.open(part) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if !create {
                    return Ok(None);
                }
                match rw.clone().create_new(true).open(part) {
                    Ok(file) => file,
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Ok(None),
                    Err(e) => return Err(e),
                }
            }
            Err(e) => return Err(e),
        };
        opened();
        if !lock(&file)? {
            return Ok(None);
        }
        if still_at(&file, part)? {
            return Ok(Some(file));
        }
        // `part` moved to its final name or was deleted: leave that file alone.
    }
    Ok(None)
}

/// Whether `path` names the very file that `file` has open. Holding the lock,
/// a `true` stays true: parts are only renamed or deleted by the lock holder.
fn still_at(file: &std::fs::File, path: &Path) -> io::Result<bool> {
    let ours = file_id(file)?;
    // If it can't be opened, it can't be confirmed to be ours.
    let Ok(now) = std::fs::File::open(path) else { return Ok(false) };
    Ok(file_id(&now)? == ours)
}

/// Device and inode.
#[cfg(unix)]
fn file_id(file: &std::fs::File) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let m = file.metadata()?;
    Ok((m.dev(), m.ino()))
}

/// Volume serial number and file index.
#[cfg(windows)]
fn file_id(file: &std::fs::File) -> io::Result<(u64, u64)> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
    };
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // SAFETY: the handle is open for as long as `file` is borrowed; `info` is a valid out-pointer.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let index = (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow);
    Ok((u64::from(info.dwVolumeSerialNumber), index))
}

/// Tries to take an exclusive lock: `Ok(false)` when another handle holds one.
/// A filesystem without lock support counts as locked (best effort).
fn lock(file: &std::fs::File) -> io::Result<bool> {
    // Don't shorten this to `file.try_lock()`: that calls std's own method,
    // which is not implemented on Android (always `Unsupported`), so every
    // part would count as ours. fs4 calls flock there.
    match <std::fs::File as fs4::FileExt>::try_lock(file) {
        Ok(()) => Ok(true),
        Err(fs4::TryLockError::WouldBlock) => Ok(false),
        Err(fs4::TryLockError::Error(e)) if no_lock_support(&e) => Ok(true),
        Err(fs4::TryLockError::Error(e)) => Err(e),
    }
}

/// The filesystem has no file locks (some network, USB and FUSE volumes), as
/// opposed to the lock being taken.
fn no_lock_support(e: &io::Error) -> bool {
    #[cfg(windows)]
    let codes = {
        use windows_sys::Win32::Foundation::{ERROR_INVALID_FUNCTION, ERROR_NOT_SUPPORTED};
        [ERROR_INVALID_FUNCTION as i32, ERROR_NOT_SUPPORTED as i32]
    };
    #[cfg(unix)]
    let codes = [libc::ENOLCK, libc::ENOTSUP, libc::EOPNOTSUPP, libc::ENOSYS];
    e.kind() == io::ErrorKind::Unsupported || e.raw_os_error().is_some_and(|c| codes.contains(&c))
}

/// Deletes a part file unless another transfer holds its lock. The delete
/// happens while we hold the lock, so nobody can adopt the part meanwhile.
pub(crate) fn discard_part(part: &Path) {
    discard_part_hooked(part, &mut || {});
}

fn discard_part_hooked(part: &Path, opened: &mut dyn FnMut()) {
    if let Ok(Some(_held)) = open_locked(part, false, opened) {
        // Works on Windows too: std opens files with delete sharing.
        let _ = std::fs::remove_file(part);
    }
}

/// Renames `from` to `to`, failing with `AlreadyExists` instead of replacing `to`.
#[cfg(windows)]
pub(crate) fn move_no_replace(from: &Path, to: &Path) -> io::Result<()> {
    use windows_sys::Win32::Storage::FileSystem::MoveFileExW;
    let (from, to) = (verbatim_wide(from)?, verbatim_wide(to)?);
    // No MOVEFILE_REPLACE_EXISTING: an existing `to` gives ERROR_ALREADY_EXISTS.
    // SAFETY: both are valid NUL-terminated UTF-16 strings that outlive the call.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), 0) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// `\\?\`-prefixed absolute UTF-16 path, so paths past MAX_PATH work.
#[cfg(windows)]
fn verbatim_wide(p: &Path) -> io::Result<Vec<u16>> {
    use std::os::windows::ffi::OsStrExt;
    let abs = std::path::absolute(p)?;
    let s = abs.to_string_lossy();
    // `\\server\share\x` → `\\?\UNC\server\share\x`; `C:\x` → `\\?\C:\x`.
    let (prefix, skip) = if s.starts_with(r"\\?\") {
        ("", 0)
    } else if s.starts_with(r"\\") {
        (r"\\?\UNC", 1)
    } else {
        (r"\\?\", 0)
    };
    let mut out: Vec<u16> = prefix.encode_utf16().collect();
    out.extend(abs.as_os_str().encode_wide().skip(skip));
    out.push(0);
    Ok(out)
}

/// Renames `from` to `to`, failing with `AlreadyExists` instead of replacing `to`:
/// a hard link can't replace, then the old name is removed. Filesystems
/// without hard links fall back to check-then-rename.
#[cfg(not(windows))]
pub(crate) fn move_no_replace(from: &Path, to: &Path) -> io::Result<()> {
    match std::fs::hard_link(from, to) {
        Ok(()) => std::fs::remove_file(from),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Err(e),
        Err(_) => {
            if to.symlink_metadata().is_ok() {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            std::fs::rename(from, to)
        }
    }
}

async fn read_header(mut s: RecvStream) -> Option<(DataHeader, RecvStream)> {
    let mut b = [0u8; 12];
    s.read_exact(&mut b).await.ok()?;
    Some((DataHeader::from_bytes(&b), s))
}

/// Copies one data stream into its part file, hashing as it goes.
async fn drain(
    file: u32,
    mut stream: RecvStream,
    mut w: Writer,
    size: u64,
    done: Arc<AtomicU64>,
    stop: CancellationToken,
) -> (u32, Writer, DrainEnd) {
    let end = loop {
        let chunk = tokio::select! {
            biased;
            _ = stop.cancelled() => break DrainEnd::Broken,
            r = stream.read_chunk(CHUNK) => r,
        };
        match chunk {
            Ok(Some(bytes)) => {
                let n = bytes.len() as u64;
                if w.pos + n > size {
                    let _ = stream.stop(0u32.into());
                    break DrainEnd::Broken;
                }
                if let Err(e) = w.file.write_all(&bytes).await {
                    let _ = stream.stop(0u32.into());
                    break DrainEnd::WriteFailed(e.to_string());
                }
                w.hasher.update(&bytes);
                w.pos += n;
                done.fetch_add(n, Ordering::Relaxed);
            }
            Ok(None) => break DrainEnd::Eof,
            Err(_) => break DrainEnd::Broken,
        }
    };
    let end = match (w.file.flush().await, end) {
        (Err(e), DrainEnd::Eof) => DrainEnd::WriteFailed(e.to_string()),
        (_, end) => end,
    };
    (file, w, end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn move_no_replace_never_replaces() {
        let d = tempfile::tempdir().unwrap();
        let (part, fin) = (d.path().join("a.codedrop-part"), d.path().join("a"));
        std::fs::write(&part, b"new").unwrap();
        std::fs::write(&fin, b"old").unwrap();
        let e = move_no_replace(&part, &fin).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&fin).unwrap(), b"old");
        assert_eq!(std::fs::read(&part).unwrap(), b"new");
        let free = d.path().join("a (1)");
        move_no_replace(&part, &free).unwrap();
        assert_eq!(std::fs::read(&free).unwrap(), b"new");
        assert!(!part.exists());
    }

    #[test]
    fn move_no_replace_works_while_the_part_is_held_open() {
        let d = tempfile::tempdir().unwrap();
        let part = d.path().join("b.codedrop-part");
        let (held, _, _) = open_part(&part, 10).unwrap().expect("free part");
        std::io::Write::write_all(&mut &held, b"data").unwrap();
        move_no_replace(&part, &d.path().join("b")).unwrap();
        drop(held);
        assert_eq!(std::fs::read(d.path().join("b")).unwrap(), b"data");
    }

    #[test]
    fn a_held_part_is_not_opened_twice_or_discarded() {
        let d = tempfile::tempdir().unwrap();
        let part = d.path().join("c.codedrop-part");
        let (held, _, _) = open_part(&part, 10).unwrap().expect("free part");
        assert!(open_part(&part, 10).unwrap().is_none(), "second writer got the part");
        discard_part(&part);
        assert!(part.exists(), "a held part was deleted");
        drop(held);
        let (again, _, len) = open_part(&part, 10).unwrap().expect("released part");
        assert_eq!(len, 0);
        drop(again);
        discard_part(&part);
        assert!(!part.exists());
    }

    /// Runs `race` once, on the first call.
    fn once(mut race: impl FnMut()) -> impl FnMut() {
        let mut ran = false;
        move || {
            if !std::mem::replace(&mut ran, true) {
                race();
            }
        }
    }

    #[test]
    fn still_at_spots_a_moved_or_replaced_file() {
        let d = tempfile::tempdir().unwrap();
        let (part, fin) = (d.path().join("d.codedrop-part"), d.path().join("d"));
        std::fs::write(&part, b"delivered").unwrap();
        let file = std::fs::File::open(&part).unwrap();
        assert!(still_at(&file, &part).unwrap());
        move_no_replace(&part, &fin).unwrap();
        assert!(!still_at(&file, &part).unwrap(), "nothing at the part path");
        std::fs::write(&part, b"delivered").unwrap();
        assert!(!still_at(&file, &part).unwrap(), "another file at the part path");
        assert!(still_at(&file, &fin).unwrap());
    }

    #[test]
    fn part_finished_between_open_and_lock_is_left_alone() {
        let d = tempfile::tempdir().unwrap();
        let (part, fin) = (d.path().join("e.codedrop-part"), d.path().join("e"));
        std::fs::write(&part, b"delivered").unwrap();
        // Offered size 3 < 9 bytes: opening the wrong file would truncate it.
        let mut race = once(|| move_no_replace(&part, &fin).unwrap());
        let (file, _, len) = open_part_hooked(&part, 3, &mut race).unwrap().expect("a fresh part");
        assert_eq!(len, 0);
        assert!(still_at(&file, &part).unwrap());
        std::io::Write::write_all(&mut &file, b"new").unwrap();
        drop(file);
        assert_eq!(std::fs::read(&fin).unwrap(), b"delivered");
        assert_eq!(std::fs::read(&part).unwrap(), b"new");
    }

    #[test]
    fn part_replaced_between_open_and_lock_resumes_the_new_one() {
        let d = tempfile::tempdir().unwrap();
        let (part, fin) = (d.path().join("f.codedrop-part"), d.path().join("f"));
        std::fs::write(&part, b"delivered").unwrap();
        let mut race = once(|| {
            move_no_replace(&part, &fin).unwrap();
            std::fs::write(&part, b"ab").unwrap();
        });
        let (file, hasher, len) = open_part_hooked(&part, 3, &mut race).unwrap().expect("the new part");
        assert_eq!((len, hasher.finalize()), (2, blake3::hash(b"ab")));
        drop(file);
        assert_eq!(std::fs::read(&fin).unwrap(), b"delivered");
        assert_eq!(std::fs::read(&part).unwrap(), b"ab");
    }

    #[test]
    fn part_that_keeps_moving_away_is_given_up() {
        let d = tempfile::tempdir().unwrap();
        let part = d.path().join("g.codedrop-part");
        let mut n = 0;
        let got = open_part_hooked(&part, 3, &mut || {
            n += 1;
            move_no_replace(&part, &d.path().join(format!("g{n}"))).unwrap();
        });
        assert!(got.unwrap().is_none());
        assert_eq!(n, REOPEN_ATTEMPTS);
    }

    #[test]
    fn discard_spares_a_part_replaced_by_a_live_one() {
        let d = tempfile::tempdir().unwrap();
        let (part, fin) = (d.path().join("h.codedrop-part"), d.path().join("h"));
        std::fs::write(&part, b"delivered").unwrap();
        let mut live = None;
        let mut race = once(|| {
            move_no_replace(&part, &fin).unwrap();
            live = open_part(&part, 10).unwrap();
        });
        discard_part_hooked(&part, &mut race);
        drop(race);
        assert!(live.is_some());
        assert!(part.exists(), "deleted a live part");
        assert_eq!(std::fs::read(&fin).unwrap(), b"delivered");
    }

    #[test]
    fn only_missing_lock_support_counts_as_no_locks() {
        #[cfg(windows)]
        let (none, real) = ([1, 50], [33, 5]); // 33: lock violation, 5: access denied
        #[cfg(unix)]
        let (none, real) = ([libc::ENOLCK, libc::ENOSYS], [libc::EWOULDBLOCK, libc::EIO]);
        for c in none {
            assert!(no_lock_support(&io::Error::from_raw_os_error(c)), "{c}");
        }
        for c in real {
            assert!(!no_lock_support(&io::Error::from_raw_os_error(c)), "{c}");
        }
    }
}

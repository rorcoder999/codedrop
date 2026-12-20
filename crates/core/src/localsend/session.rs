//! Who may send to us right now: the server's single seat, and the bookkeeping
//! of the accepted transfer that holds it. No HTTP and no file I/O here.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

use rand::{rngs::OsRng, RngCore};
use subtle::ConstantTimeEq;
use tokio::time::{sleep_until, Instant};
use tokio_util::sync::CancellationToken;

use super::model::PrepareUploadResponse;
use super::{lock, Progress, STALL};
use crate::events::{Event, EventTx};
use crate::receive::Plan;

/// Why unfinished files failed when the sender went silent.
pub(super) const SILENT: &str = "the sender stopped responding";

/// One sender at a time, from its request until its last file is settled.
#[derive(Default)]
pub(super) struct Seat(Mutex<Holder>);

#[derive(Default)]
enum Holder {
    #[default]
    Nobody,
    /// A request is waiting for the user's answer.
    Asking,
    Sending(Arc<Session>),
}

impl Seat {
    pub(super) fn is_taken(&self) -> bool {
        !matches!(*lock(&self.0), Holder::Nobody)
    }

    /// Takes the seat for a new request, if it is free.
    pub(super) fn claim(self: &Arc<Self>) -> Option<Claim> {
        let mut holder = lock(&self.0);
        if !matches!(*holder, Holder::Nobody) {
            return None;
        }
        *holder = Holder::Asking;
        Some(Claim { seat: self.clone(), used: false })
    }

    /// The running session, if `id` and `ip` are its own.
    pub(super) fn session(&self, id: &str, ip: IpAddr) -> Option<Arc<Session>> {
        self.current().filter(|s| same(&s.id, id) && s.ip == ip)
    }

    pub(super) fn current(&self) -> Option<Arc<Session>> {
        match &*lock(&self.0) {
            Holder::Sending(s) => Some(s.clone()),
            _ => None,
        }
    }
}

/// The seat while a request is being answered. Dropping it frees the seat.
pub(super) struct Claim {
    seat: Arc<Seat>,
    used: bool,
}

impl Drop for Claim {
    fn drop(&mut self) {
        if !self.used {
            *lock(&self.seat.0) = Holder::Nobody;
        }
    }
}

/// What the sender announced about one file.
pub(super) struct Announced {
    pub(super) id: String,
    pub(super) sha256: Option<String>,
}

impl Claim {
    /// Turns the request into a session. `files[i]` is the plan's file `i`.
    /// The session ends by itself when every file has arrived, when `cancel`
    /// or `shutdown` fires, or after `STALL` without a running upload.
    pub(super) fn start(
        mut self,
        ip: IpAddr,
        files: Vec<Announced>,
        plan: Plan,
        events: EventTx,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> PrepareUploadResponse {
        let files: HashMap<String, Expected> = files
            .into_iter()
            .enumerate()
            .map(|(index, f)| (f.id, Expected { index, token: secret(), sha256: f.sha256 }))
            .collect();
        let answer = PrepareUploadResponse {
            session_id: secret(),
            files: files.iter().map(|(id, f)| (id.clone(), f.token.clone())).collect(),
        };
        let _ = events.send(Event::Nearby);
        let session = Arc::new(Session {
            id: answer.session_id.clone(),
            ip,
            seat: self.seat.clone(),
            state: Mutex::new(State {
                files: plan.files.iter().map(|_| File::Waiting(None)).collect(),
                unfinished: plan.files.len(),
                running: 0,
                quiet_since: Instant::now(),
                ending: None,
            }),
            files,
            progress: Progress::new(events, plan.total_size()),
            plan,
            stop: CancellationToken::new(),
            closed: CancellationToken::new(),
        });
        *lock(&self.seat.0) = Holder::Sending(session.clone());
        self.used = true;
        tokio::spawn(session.watch(cancel, shutdown));
        answer
    }
}

/// 32 hex digits from the system's random source.
fn secret() -> String {
    let mut b = [0u8; 16];
    OsRng.fill_bytes(&mut b);
    b.iter().map(|b| format!("{b:02x}")).collect()
}

/// Compares without telling by the time taken how much matched.
fn same(a: &str, b: &str) -> bool {
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

/// An accepted transfer.
pub(super) struct Session {
    id: String,
    /// Only this address may upload or cancel.
    ip: IpAddr,
    seat: Arc<Seat>,
    /// By file id.
    files: HashMap<String, Expected>,
    pub(super) plan: Plan,
    progress: Progress,
    state: Mutex<State>,
    /// Tells running uploads to give up.
    pub(super) stop: CancellationToken,
    /// No upload is running, the seat is free and every event is out.
    closed: CancellationToken,
}

struct Expected {
    index: usize,
    token: String,
    sha256: Option<String>,
}

struct State {
    /// Same order as the plan's files.
    files: Vec<File>,
    unfinished: usize,
    /// Uploads running now.
    running: usize,
    /// When the last upload ended, or the session started.
    quiet_since: Instant,
    /// Why the session is ending early.
    ending: Option<&'static str>,
}

#[derive(Clone)]
enum File {
    /// May be uploaded; holds why the last try failed.
    Waiting(Option<String>),
    Uploading,
    Finished,
}

impl Session {
    /// Starts an upload of file `id`. `None`: wrong id or token, or the file is
    /// uploading or finished already, or the session is over.
    pub(super) fn begin(self: Arc<Self>, id: &str, token: &str) -> Option<Upload> {
        let file = self.files.get(id).filter(|f| same(&f.token, token))?;
        let (index, sha256) = (file.index, file.sha256.clone());
        let mut state = lock(&self.state);
        if state.ending.is_some() || !matches!(state.files[index], File::Waiting(_)) {
            return None;
        }
        state.files[index] = File::Uploading;
        state.running += 1;
        drop(state);
        Some(Upload { session: self, index, sha256, received: 0, settled: false })
    }

    /// Ends the session early: running uploads stop, then the unfinished files
    /// are reported as failed. The first reason counts.
    pub(super) fn end(&self, why: &'static str) {
        let mut state = lock(&self.state);
        if state.ending.is_none() {
            state.ending = Some(why);
            self.stop.cancel();
            self.close_if_settled(&mut state);
        }
    }

    /// Waits until the session is completely over.
    pub(super) async fn closed(&self) {
        self.closed.cancelled().await;
    }

    async fn watch(self: Arc<Self>, cancel: CancellationToken, shutdown: CancellationToken) {
        loop {
            let silent_at = {
                let state = lock(&self.state);
                // A running upload watches for silence itself.
                let since = if state.running > 0 { Instant::now() } else { state.quiet_since };
                since + STALL
            };
            tokio::select! {
                biased;
                _ = self.closed() => return,
                _ = cancel.cancelled() => break self.end("cancelled"),
                _ = shutdown.cancelled() => break self.end("receiving was turned off"),
                _ = sleep_until(silent_at) => {
                    let quiet = {
                        let state = lock(&self.state);
                        state.running == 0 && state.quiet_since + STALL <= Instant::now()
                    };
                    if quiet {
                        break self.end(SILENT);
                    }
                }
            }
        }
    }

    /// An upload is over: `file` is the file's new state.
    fn settle(&self, index: usize, file: File, event: Option<Event>) {
        let mut state = lock(&self.state);
        state.running -= 1;
        state.quiet_since = Instant::now();
        if matches!(file, File::Finished) {
            state.unfinished -= 1;
        }
        state.files[index] = file;
        // Sent under the lock, so nothing can follow `Finished`.
        if let Some(e) = event {
            let _ = self.progress.events.send(e);
        }
        self.close_if_settled(&mut state);
    }

    /// Frees the seat and sends the last events once every file has arrived, or
    /// once an ending session has no upload left. Runs once: either condition
    /// is checked only when an upload ends or `end` is first called, and no
    /// upload starts after the first time it holds.
    fn close_if_settled(&self, state: &mut State) {
        let settled = state.unfinished == 0 || state.ending.is_some();
        if !settled || state.running > 0 || self.closed.is_cancelled() {
            return;
        }
        // Everything arrived: a later `end` has nothing to do.
        let why = *state.ending.get_or_insert("");
        for (i, file) in state.files.iter().enumerate() {
            if let File::Waiting(problem) = file {
                let reason = problem.clone().unwrap_or_else(|| why.into());
                let path = self.plan.rel(i);
                let _ = self.progress.events.send(Event::FileFailed { path, reason });
            }
        }
        // Free before `Finished`: whoever sees that may start the next one.
        *lock(&self.seat.0) = Holder::Nobody;
        self.progress.emit(true);
        let _ = self.progress.events.send(Event::Finished);
        self.closed.cancel();
    }
}

/// One running upload. It ends with `finished` or `failed`; until then the
/// session can't close. Dropped without either (a panic), it counts as failed.
pub(super) struct Upload {
    pub(super) session: Arc<Session>,
    /// The file's place in the plan.
    pub(super) index: usize,
    /// The digest to check, if the sender gave one.
    pub(super) sha256: Option<String>,
    received: u64,
    settled: bool,
}

impl Drop for Upload {
    fn drop(&mut self) {
        if !self.settled {
            self.fail("something went wrong".into());
        }
    }
}

impl Upload {
    pub(super) fn size(&self) -> u64 {
        self.session.plan.files[self.index].size
    }

    /// How much of the file hasn't arrived yet.
    pub(super) fn missing(&self) -> u64 {
        self.size() - self.received
    }

    /// `n` more bytes are in, at most `missing()`.
    pub(super) fn received(&mut self, n: u64) {
        self.received += n;
        self.session.progress.add(n);
    }

    /// The file is in place as `path`.
    pub(super) fn finished(mut self, path: String) {
        self.settle(File::Finished, Some(Event::FileFinished { path }));
    }

    /// The file didn't make it; the sender may try again while the session lives.
    pub(super) fn failed(mut self, why: String) {
        self.fail(why);
    }

    fn fail(&mut self, why: String) {
        self.session.progress.undo(self.received);
        // Uploads stopped by the session's end fail for that reason instead.
        let why = (!self.session.stop.is_cancelled()).then_some(why);
        self.settle(File::Waiting(why), None);
    }

    fn settle(&mut self, file: File, event: Option<Event>) {
        self.settled = true;
        self.session.settle(self.index, file, event);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::mpsc::unbounded_channel;
    use tokio::time::timeout;

    use super::*;
    use crate::receive::plan;
    use crate::wire::{FileEntry, Offer};

    #[tokio::test(start_paused = true)]
    async fn an_upload_that_panics_settles_its_file() {
        let dest = tempfile::tempdir().unwrap();
        let files = vec![FileEntry { path: "a".into(), size: 2 }];
        let plan = plan(&Offer { files, ..Default::default() }, dest.path()).unwrap();
        let seat = Arc::new(Seat::default());
        let (events, mut rx) = unbounded_channel();
        let ip = IpAddr::from([127, 0, 0, 1]);
        let announced = vec![Announced { id: "0".into(), sha256: None }];
        let (cancel, shutdown) = (CancellationToken::new(), CancellationToken::new());
        let claim = seat.claim().unwrap();
        let answer = claim.start(ip, announced, plan, events, cancel, shutdown);
        let session = seat.session(&answer.session_id, ip).unwrap();

        let mut upload = session.clone().begin("0", &answer.files["0"]).unwrap();
        let crashed = tokio::spawn(async move {
            upload.received(1);
            panic!("on purpose");
        });
        assert!(crashed.await.unwrap_err().is_panic());

        // The sender may try again, and the session can still end.
        drop(session.clone().begin("0", &answer.files["0"]).expect("the file is still taken"));
        session.end("over");
        timeout(Duration::from_secs(1), session.closed()).await.expect("never closes");
        assert!(!seat.is_taken());
        let events: Vec<Event> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        let reason = "something went wrong".to_string();
        assert!(events.contains(&Event::FileFailed { path: "a".into(), reason }), "{events:?}");
        assert_eq!(events.last(), Some(&Event::Finished));
    }
}

use crate::net::PathKind;

/// Progress and lifecycle events emitted while a transfer runs.
#[derive(Clone, PartialEq, Eq)]
pub enum Event {
    Code { display: String, link: String },
    PeerJoined,
    Path(PathKind),
    Nearby,
    Progress { done: u64, total: u64, bytes_per_sec: u64 },
    FileFinished { path: String },
    FileFailed { path: String, reason: String },
    Reconnecting,
    Receivers { active: u32, completed: u32 },
    Finished,
}

/// Like the derived one, but hides the code and its link, so they can't end up
/// in a log.
impl std::fmt::Debug for Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Event::Code { .. } => f.write_str("Code { .. }"),
            Event::PeerJoined => f.write_str("PeerJoined"),
            Event::Path(kind) => f.debug_tuple("Path").field(kind).finish(),
            Event::Nearby => f.write_str("Nearby"),
            Event::Progress { done, total, bytes_per_sec } => f
                .debug_struct("Progress")
                .field("done", done)
                .field("total", total)
                .field("bytes_per_sec", bytes_per_sec)
                .finish(),
            Event::FileFinished { path } => {
                f.debug_struct("FileFinished").field("path", path).finish()
            }
            Event::FileFailed { path, reason } => f
                .debug_struct("FileFailed")
                .field("path", path)
                .field("reason", reason)
                .finish(),
            Event::Reconnecting => f.write_str("Reconnecting"),
            Event::Receivers { active, completed } => f
                .debug_struct("Receivers")
                .field("active", active)
                .field("completed", completed)
                .finish(),
            Event::Finished => f.write_str("Finished"),
        }
    }
}

pub type EventTx = tokio::sync::mpsc::UnboundedSender<Event>;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use codedrop_core::localsend::{IncomingRequest, Nearby};
use codedrop_core::session::IncomingOffer;
use codedrop_core::web_share::WebShareHandle;
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

pub struct AppState {
    pub data_dir: PathBuf,
    pub cache_dir: PathBuf,
    /// Wrapped in Arc so transfers clone the Arc and release the Mutex immediately.
    pub nearby: Mutex<Option<Arc<Nearby>>>,
    pub nearby_error: Mutex<Option<String>>,
    pub pending_nearby_offer: Mutex<Option<IncomingRequest>>,
    pub pending_code_offer: Mutex<Option<IncomingOffer>>,
    pub active_keeper: Mutex<Option<Arc<Notify>>>,
    pub active_cancel: Mutex<Option<CancellationToken>>,
    pub transfer_active: AtomicBool,
    pub pending_deep_link: Mutex<Option<String>>,
    pub last_deep_link: Mutex<Option<(String, Instant)>>,
    pub pending_send_paths: Mutex<Vec<String>>,
    pub pending_send_text: Mutex<Option<String>>,
    pub web_share: Mutex<Option<(WebShareHandle, Option<PathBuf>)>>,
}

impl AppState {
    pub fn new(data_dir: PathBuf, cache_dir: PathBuf) -> Self {
        Self {
            data_dir,
            cache_dir,
            nearby: Mutex::new(None),
            nearby_error: Mutex::new(None),
            pending_nearby_offer: Mutex::new(None),
            pending_code_offer: Mutex::new(None),
            active_keeper: Mutex::new(None),
            active_cancel: Mutex::new(None),
            transfer_active: AtomicBool::new(false),
            pending_deep_link: Mutex::new(None),
            last_deep_link: Mutex::new(None),
            pending_send_paths: Mutex::new(Vec::new()),
            pending_send_text: Mutex::new(None),
            web_share: Mutex::new(None),
        }
    }

    pub fn set_transfer_active(&self, active: bool) {
        self.transfer_active.store(active, Ordering::SeqCst);
    }

    #[allow(dead_code)]
    pub fn is_transfer_active(&self) -> bool {
        self.transfer_active.load(Ordering::SeqCst)
    }
}

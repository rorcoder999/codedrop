mod android_bridge;
mod state;
mod storage;

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use codedrop_core::code::Code;
use codedrop_core::events::Event;
use codedrop_core::localsend::model::DeviceType;
use codedrop_core::localsend::{Nearby, NearbyConfig, NearbyEvent, Peer, DEFAULT_PORT};
use codedrop_core::net::{PathKind, RelayChoice};
use codedrop_core::pake::Side;
use codedrop_core::send::SendOutcome;
use codedrop_core::session::{self, Config};
use codedrop_core::web_share::{self, WebShareConfig, WebShareInfo};
use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Emitter, Manager, State};
use tauri_plugin_deep_link::DeepLinkExt;
use tauri_plugin_fs::{FilePath, FsExt, OpenOptions};
use tauri_plugin_opener::OpenerExt;
use tokio::sync::mpsc::unbounded_channel;
use tokio_util::sync::CancellationToken;

use state::AppState;
use storage::{
    append_history, clear_history as storage_clear_history, clear_unfinished_parts,
    is_windows_public_network, link_base_for_server, load_history, load_settings,
    receive_staging_dir, save_settings as storage_save_settings, HistoryEntry, Settings,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerDto {
    pub alias: String,
    pub device_model: String,
    pub device_type: String,
    pub fingerprint: String,
    pub ip: String,
    pub port: u16,
    pub is_codedrop: bool,
}

impl From<&Peer> for PeerDto {
    fn from(p: &Peer) -> Self {
        let model = p.info.device_model.clone().unwrap_or_default();
        let dtype = match p.info.device_type.unwrap_or(DeviceType::Desktop) {
            DeviceType::Mobile => "mobile",
            DeviceType::Desktop => "desktop",
            DeviceType::Web => "web",
            DeviceType::Headless => "headless",
            DeviceType::Server => "server",
        };
        Self {
            alias: p.info.alias.clone(),
            is_codedrop: model.starts_with("CodeDrop"),
            device_model: model,
            device_type: dtype.into(),
            fingerprint: p.info.fingerprint.clone(),
            ip: p.ip.to_string(),
            port: p.port,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OfferFileDto {
    pub path: String,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OfferDto {
    pub mode: String, // "code" | "nearby"
    pub sender_name: String,
    pub fingerprint: String,
    pub is_codedrop: bool,
    pub files: Vec<OfferFileDto>,
    pub total_size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingSharedDto {
    pub paths: Vec<String>,
    pub text: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectedItemDto {
    pub path: String,
    pub name: String,
    pub size: u64,
    pub is_dir: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum UiEvent {
    Status { message: String },
    Code { display: String, link: String },
    PeerJoined,
    Path { path: String },
    Nearby,
    Progress { done: u64, total: u64, bytes_per_sec: u64 },
    FileFinished { path: String },
    FileFailed { path: String, reason: String },
    TextReceived { title: String, text: String, sender: String },
    Reconnecting,
    Receivers { active: u32, completed: u32 },
    Finished,
    Declined,
    Cancelled,
    Error { message: String },
}

fn emit_core_event(app: &AppHandle, ev: Event) {
    let ui = match ev {
        Event::Code { display, link } => UiEvent::Code { display, link },
        Event::PeerJoined => UiEvent::PeerJoined,
        Event::Path(k) => UiEvent::Path {
            path: match k {
                PathKind::Direct => "direct".into(),
                PathKind::Relay => "relay".into(),
                PathKind::Unknown => "unknown".into(),
            },
        },
        Event::Nearby => UiEvent::Nearby,
        Event::Progress { done, total, bytes_per_sec } => {
            UiEvent::Progress { done, total, bytes_per_sec }
        }
        Event::FileFinished { path } => UiEvent::FileFinished { path },
        Event::FileFailed { path, reason } => UiEvent::FileFailed { path, reason },
        Event::Reconnecting => UiEvent::Reconnecting,
        Event::Receivers { active, completed } => UiEvent::Receivers { active, completed },
        Event::Finished => UiEvent::Finished,
    };
    let _ = app.emit("transfer-event", ui);
}

/// On Android, exports a completed file from `staging_dir/<rel>` into public
/// `Downloads/CodeDrop/<rel>` via MediaStore so it shows up in the phone's Files app.
async fn finalize_received_file(staging_dir: &Path, rel_path: &str) -> Result<(), String> {
    #[cfg(target_os = "android")]
    {
        let src = staging_dir.join(rel_path);
        let src_str = src.to_string_lossy().into_owned();
        let rel = rel_path.to_string();
        tokio::task::spawn_blocking(move || android_bridge::export_to_downloads(&src_str, &rel))
            .await
            .map_err(|e| format!("Export task failed: {e}"))?
    }
    #[cfg(not(target_os = "android"))]
    {
        let _ = (staging_dir, rel_path);
        Ok(())
    }
}

/// If a received file is a CodeDrop text/clipboard note (`.codedrop-note-*`),
/// reads its UTF-8 content, deletes the file immediately (zero storage), and returns `(title, text)`.
fn try_consume_text_note(staging_dir: &Path, rel_path: &str) -> Option<(String, String)> {
    let base = rel_path.rsplit(['/', '\\']).next().unwrap_or(rel_path);
    if !base.starts_with(".codedrop-note-") {
        return None;
    }
    let full = staging_dir.join(rel_path);
    let meta = fs::metadata(&full).ok()?;
    if meta.len() > 262_144 {
        return None;
    }
    let bytes = fs::read(&full).ok()?;
    let text = String::from_utf8(bytes).ok()?;
    let _ = fs::remove_file(&full);
    let title = base
        .strip_prefix(".codedrop-note-")
        .unwrap_or("Note")
        .strip_suffix(".txt")
        .unwrap_or(base)
        .to_string();
    Some((title, text))
}

fn extract_name_from_uri_or_path(raw: &str) -> String {
    if raw.starts_with("content://") {
        if let Some(real_name) = android_bridge::get_content_display_name(raw) {
            return sanitize_staged_filename(&real_name);
        }
        let decoded = url::form_urlencoded::parse(raw.as_bytes())
            .next()
            .map(|(k, _)| k.into_owned())
            .unwrap_or_else(|| raw.to_string());
        let pct_decoded = percent_decode(&decoded);
        let tail = pct_decoded
            .rsplit(['/', ':'])
            .next()
            .filter(|s| !s.is_empty())
            .unwrap_or("file");
        return sanitize_staged_filename(tail);
    }
    Path::new(raw)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(raw)
        .to_string()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn sanitize_staged_filename(name: &str) -> String {
    let clean: String = name
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\0' => '_',
            _ => c,
        })
        .collect();
    let trimmed = clean.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        "file".into()
    } else {
        trimmed.into()
    }
}

/// Converts selected paths/URIs into filesystem paths readable by `codedrop-core`.
/// Normal paths pass straight through with zero copying; `content://` URIs are
/// streamed via Tauri's Android ContentResolver bridge into a temp staging dir.
fn stage_paths(
    app: &AppHandle,
    cache_dir: &Path,
    inputs: &[String],
) -> Result<(Vec<PathBuf>, Option<PathBuf>), String> {
    let mut out = Vec::with_capacity(inputs.len());
    let mut stage_dir: Option<PathBuf> = None;

    for (idx, raw) in inputs.iter().enumerate() {
        if raw.starts_with("content://") {
            let dir = match &stage_dir {
                Some(d) => d.clone(),
                None => {
                    let ts = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map(|d| d.as_millis())
                        .unwrap_or(0);
                    let d = cache_dir.join("staged").join(format!("tx-{ts}"));
                    fs::create_dir_all(&d)
                        .map_err(|e| format!("Could not prepare staging dir: {e}"))?;
                    stage_dir = Some(d.clone());
                    d
                }
            };
            let url = url::Url::parse(raw).map_err(|e| format!("Invalid URI: {e}"))?;
            let mut opts = OpenOptions::new();
            opts.read(true);
            let mut src = app
                .fs()
                .open(FilePath::Url(url), opts)
                .map_err(|e| format!("Could not open selected file: {e}"))?;
            let mut name = extract_name_from_uri_or_path(raw);
            let mut target = dir.join(&name);
            if target.exists() {
                name = format!("{idx}_{name}");
                target = dir.join(&name);
            }
            let mut dst =
                fs::File::create(&target).map_err(|e| format!("Could not stage file: {e}"))?;
            io::copy(&mut src, &mut dst).map_err(|e| format!("Could not read file: {e}"))?;
            out.push(target);
        } else {
            out.push(PathBuf::from(raw));
        }
    }

    Ok((out, stage_dir))
}

fn dir_size(path: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                total += dir_size(&p);
            } else if let Ok(meta) = entry.metadata() {
                total += meta.len();
            }
        }
    }
    total
}

fn build_session_config(settings: &Settings) -> Config {
    let relay = if settings.relay_url.trim().is_empty() {
        RelayChoice::Default
    } else {
        RelayChoice::Custom(settings.relay_url.trim().to_string())
    };
    Config {
        server_url: settings.server_url.trim().to_string(),
        device_name: settings.device_name.trim().to_string(),
        relay,
        link_base: link_base_for_server(&settings.server_url),
    }
}

fn build_nearby_config(settings: &Settings, data_dir: &Path) -> NearbyConfig {
    #[cfg(target_os = "android")]
    let (device_model, device_type) = {
        let m = android_bridge::get_device_model().unwrap_or_else(|| "Android".into());
        (format!("CodeDrop · {m}"), DeviceType::Mobile)
    };
    #[cfg(target_os = "ios")]
    let (device_model, device_type) = ("CodeDrop · iOS".to_string(), DeviceType::Mobile);
    #[cfg(target_os = "macos")]
    let (device_model, device_type) = ("CodeDrop · macOS".to_string(), DeviceType::Desktop);
    #[cfg(target_os = "linux")]
    let (device_model, device_type) = ("CodeDrop · Linux".to_string(), DeviceType::Desktop);
    #[cfg(target_os = "windows")]
    let (device_model, device_type) = ("CodeDrop · Windows".to_string(), DeviceType::Desktop);
    #[cfg(not(any(
        target_os = "android",
        target_os = "ios",
        target_os = "macos",
        target_os = "linux",
        target_os = "windows"
    )))]
    let (device_model, device_type) = ("CodeDrop".to_string(), DeviceType::Desktop);

    NearbyConfig {
        alias: settings.device_name.trim().to_string(),
        device_model,
        device_type,
        port: DEFAULT_PORT,
        multicast_port: DEFAULT_PORT,
        data_dir: data_dir.to_path_buf(),
    }
}

async fn stop_nearby_inner(state: &Arc<AppState>) {
    let old = {
        let mut g = state.nearby.lock().await;
        g.take()
    };
    if let Some(arc) = old {
        if let Ok(n) = Arc::try_unwrap(arc) {
            n.stop().await;
        }
    }
}

async fn start_nearby_inner(app: AppHandle, state: Arc<AppState>) -> Result<(), String> {
    let settings = load_settings(&state.data_dir);
    stop_nearby_inner(&state).await;

    if !settings.nearby_visible {
        *state.nearby_error.lock().await = None;
        let _ = app.emit("nearby-error", Option::<String>::None);
        return Ok(());
    }

    let cfg = build_nearby_config(&settings, &state.data_dir);
    let (tx, mut rx) = unbounded_channel();
    let nearby = match Nearby::start(cfg, tx) {
        Ok(n) => {
            *state.nearby_error.lock().await = None;
            let _ = app.emit("nearby-error", Option::<String>::None);
            Arc::new(n)
        }
        Err(e) => {
            let msg = e.to_string();
            *state.nearby_error.lock().await = Some(msg.clone());
            let _ = app.emit("nearby-error", Some(msg.clone()));
            return Err(msg);
        }
    };

    {
        let mut guard = state.nearby.lock().await;
        *guard = Some(nearby);
    }

    let app_clone = app.clone();
    let state_clone = state.clone();
    tauri::async_runtime::spawn(async move {
        while let Some(ev) = rx.recv().await {
            match ev {
                NearbyEvent::DeviceFound(_) => {
                    let devices = {
                        let g = state_clone.nearby.lock().await;
                        g.as_ref()
                            .map(|n| n.devices().iter().map(PeerDto::from).collect::<Vec<_>>())
                            .unwrap_or_default()
                    };
                    let _ = app_clone.emit("nearby-devices", devices);
                }
                NearbyEvent::Incoming(req) => {
                    let total_size: u64 = req.files.iter().map(|f| f.size).sum();
                    let fp = req.from.fingerprint.clone();
                    let dto = OfferDto {
                        mode: "nearby".into(),
                        sender_name: req.from.alias.clone(),
                        fingerprint: fp.clone(),
                        is_codedrop: req.is_codedrop(),
                        files: req
                            .files
                            .iter()
                            .map(|f| OfferFileDto {
                                path: f.file_name.clone(),
                                size: f.size,
                            })
                            .collect(),
                        total_size,
                    };
                    let settings = load_settings(&state_clone.data_dir);
                    let is_trusted = !fp.is_empty() && settings.trusted_fingerprints.contains(&fp);
                    if is_trusted {
                        let _ = app_clone.emit("nearby-auto-accepted", dto);
                        let _ = accept_nearby_request(app_clone.clone(), state_clone.clone(), req).await;
                    } else {
                        {
                            let mut pending = state_clone.pending_nearby_offer.lock().await;
                            *pending = Some(req);
                        }
                        let _ = app_clone.emit("incoming-offer", dto);
                    }
                    #[cfg(not(any(target_os = "android", target_os = "ios")))]
                    if let Some(w) = app_clone.get_webview_window("main") {
                        let _ = w.unminimize();
                        let _ = w.show();
                        let _ = w.set_focus();
                    }
                }
            }
        }
    });

    Ok(())
}

async fn handle_incoming_deep_link(app: &AppHandle, state: &Arc<AppState>, raw: &str) {
    let Some(code) = parse_deep_link_code(raw) else {
        return;
    };
    // Deduplicate rapid double-triggers (e.g., browser auto-redirect + button tap)
    {
        let mut last = state.last_deep_link.lock().await;
        if let Some((prev, at)) = last.as_ref() {
            if prev == &code && at.elapsed() < Duration::from_secs(3) {
                return;
            }
        }
        *last = Some((code.clone(), Instant::now()));
    }
    *state.pending_deep_link.lock().await = Some(code.clone());
    let _ = app.emit("deep-link-code", code);
    if let Some(win) = app.get_webview_window("main") {
        #[cfg(not(any(target_os = "android", target_os = "ios")))]
        let _ = win.unminimize();
        let _ = win.show();
        let _ = win.set_focus();
    }
}

// ---------------------------------------------------------------- commands ---

#[tauri::command]
fn get_platform() -> String {
    #[cfg(target_os = "android")]
    {
        "android".into()
    }
    #[cfg(target_os = "ios")]
    {
        "ios".into()
    }
    #[cfg(target_os = "windows")]
    {
        "windows".into()
    }
    #[cfg(target_os = "macos")]
    {
        "macos".into()
    }
    #[cfg(target_os = "linux")]
    {
        "linux".into()
    }
    #[cfg(not(any(
        target_os = "android",
        target_os = "ios",
        target_os = "windows",
        target_os = "macos",
        target_os = "linux"
    )))]
    {
        "desktop".into()
    }
}

#[tauri::command]
fn get_settings(state: State<'_, Arc<AppState>>) -> Settings {
    load_settings(&state.data_dir)
}

#[tauri::command]
async fn save_settings(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    settings: Settings,
) -> Result<(), String> {
    let prev = load_settings(&state.data_dir);
    storage_save_settings(&state.data_dir, &settings)?;
    if prev.device_name != settings.device_name || prev.nearby_visible != settings.nearby_visible {
        let _ = start_nearby_inner(app, state.inner().clone()).await;
    }
    Ok(())
}

#[tauri::command]
fn get_history(state: State<'_, Arc<AppState>>) -> Vec<HistoryEntry> {
    load_history(&state.data_dir)
}

#[tauri::command]
fn clear_history(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    storage_clear_history(&state.data_dir)
}

#[tauri::command]
fn clear_unfinished_downloads(state: State<'_, Arc<AppState>>) -> u64 {
    let settings = load_settings(&state.data_dir);
    let dir = receive_staging_dir(&state.data_dir, &settings);
    clear_unfinished_parts(&dir)
}

#[tauri::command]
fn check_public_network() -> bool {
    is_windows_public_network()
}

#[tauri::command]
async fn get_nearby_error(state: State<'_, Arc<AppState>>) -> Result<Option<String>, String> {
    Ok(state.nearby_error.lock().await.clone())
}

#[tauri::command]
async fn take_pending_deep_link(state: State<'_, Arc<AppState>>) -> Result<Option<String>, String> {
    Ok(state.pending_deep_link.lock().await.take())
}

#[tauri::command]
async fn take_pending_shared(state: State<'_, Arc<AppState>>) -> Result<PendingSharedDto, String> {
    let mut paths = {
        let mut g = state.pending_send_paths.lock().await;
        std::mem::take(&mut *g)
    };
    let mut text = state.pending_send_text.lock().await.take();

    let android_uris = android_bridge::take_pending_shared_uris();
    paths.extend(android_uris);
    if text.is_none() {
        text = android_bridge::take_pending_shared_text();
    }
    Ok(PendingSharedDto { paths, text })
}

#[tauri::command]
fn toggle_trusted_device(
    state: State<'_, Arc<AppState>>,
    fingerprint: String,
) -> Result<Vec<String>, String> {
    let fp = fingerprint.trim().to_string();
    if fp.is_empty() {
        return Err("Invalid device fingerprint.".into());
    }
    let mut s = load_settings(&state.data_dir);
    if let Some(pos) = s.trusted_fingerprints.iter().position(|x| x == &fp) {
        s.trusted_fingerprints.remove(pos);
    } else {
        s.trusted_fingerprints.push(fp);
    }
    storage_save_settings(&state.data_dir, &s)?;
    Ok(s.trusted_fingerprints)
}

#[tauri::command]
async fn save_text_note(
    state: State<'_, Arc<AppState>>,
    title: String,
    text: String,
) -> Result<String, String> {
    let settings = load_settings(&state.data_dir);
    let dest = receive_staging_dir(&state.data_dir, &settings);
    fs::create_dir_all(&dest).map_err(|e| format!("Could not create download folder: {e}"))?;
    let base = title.trim();
    let raw_name = if base.is_empty() {
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        format!("note-{ts}.txt")
    } else if base.ends_with(".txt") {
        base.to_string()
    } else {
        format!("{base}.txt")
    };
    let name = sanitize_staged_filename(&raw_name);
    let path = dest.join(&name);
    fs::write(&path, text.as_bytes()).map_err(|e| format!("Could not save note: {e}"))?;
    finalize_received_file(&dest, &name).await?;
    Ok(name)
}

#[tauri::command]
fn inspect_selection(app: AppHandle, paths: Vec<String>) -> Vec<SelectedItemDto> {
    paths
        .into_iter()
        .map(|raw| {
            let name = extract_name_from_uri_or_path(&raw);
            if raw.starts_with("content://") {
                let size = android_bridge::get_content_size(&raw).unwrap_or_else(|| {
                    url::Url::parse(&raw)
                        .ok()
                        .and_then(|u| {
                            let mut opts = OpenOptions::new();
                            opts.read(true);
                            app.fs().open(FilePath::Url(u), opts).ok()
                        })
                        .and_then(|f| f.metadata().ok())
                        .map(|m| m.len())
                        .unwrap_or(0)
                });
                SelectedItemDto { path: raw, name, size, is_dir: false }
            } else {
                let p = PathBuf::from(&raw);
                let is_dir = p.is_dir();
                let size = if is_dir {
                    dir_size(&p)
                } else {
                    fs::metadata(&p).map(|m| m.len()).unwrap_or(0)
                };
                SelectedItemDto { path: raw, name, size, is_dir }
            }
        })
        .collect()
}

#[tauri::command]
async fn nearby_start(app: AppHandle, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    start_nearby_inner(app, state.inner().clone()).await
}

#[tauri::command]
async fn nearby_stop(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    stop_nearby_inner(state.inner()).await;
    Ok(())
}

#[tauri::command]
async fn nearby_devices(state: State<'_, Arc<AppState>>) -> Result<Vec<PeerDto>, String> {
    let nearby = state.nearby.lock().await.clone();
    Ok(nearby
        .as_ref()
        .map(|n| n.devices().iter().map(PeerDto::from).collect())
        .unwrap_or_default())
}

#[tauri::command]
async fn nearby_refresh(app: AppHandle, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let nearby = state.nearby.lock().await.clone();
    if let Some(n) = nearby {
        n.refresh();
        Ok(())
    } else {
        // Retry starting Nearby if it wasn't running yet
        start_nearby_inner(app, state.inner().clone()).await
    }
}

#[tauri::command]
async fn nearby_send(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    fingerprint: String,
    paths: Vec<String>,
) -> Result<(), String> {
    if paths.is_empty() {
        return Err("Select at least one file to send.".into());
    }
    let nearby = state
        .nearby
        .lock()
        .await
        .clone()
        .ok_or("Nearby mode is turned off.")?;
    let peer = nearby
        .devices()
        .into_iter()
        .find(|p| p.info.fingerprint == fingerprint)
        .ok_or("That device is no longer nearby. Tap Refresh and try again.")?;

    let cancel = CancellationToken::new();
    {
        let mut c = state.active_cancel.lock().await;
        *c = Some(cancel.clone());
    }
    state.set_transfer_active(true);

    let state_arc = state.inner().clone();
    let peer_name = peer.info.alias.clone();
    let app_clone = app.clone();

    tauri::async_runtime::spawn(async move {
        let has_content = paths.iter().any(|p| p.starts_with("content://"));
        if has_content {
            let _ = app_clone.emit(
                "transfer-event",
                UiEvent::Status { message: "Preparing files…".into() },
            );
        }

        let app_stage = app_clone.clone();
        let cache_dir = state_arc.cache_dir.clone();
        let staged_res =
            tokio::task::spawn_blocking(move || stage_paths(&app_stage, &cache_dir, &paths)).await;

        let (staged, stage_dir) = match staged_res {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                state_arc.set_transfer_active(false);
                *state_arc.active_cancel.lock().await = None;
                let _ = app_clone.emit("transfer-event", UiEvent::Error { message: e });
                return;
            }
            Err(e) => {
                state_arc.set_transfer_active(false);
                *state_arc.active_cancel.lock().await = None;
                let _ = app_clone
                    .emit("transfer-event", UiEvent::Error { message: e.to_string() });
                return;
            }
        };

        let file_count = staged.len();
        let total_bytes: u64 = staged
            .iter()
            .map(|p| {
                if p.is_dir() {
                    dir_size(p)
                } else {
                    fs::metadata(p).map(|m| m.len()).unwrap_or(0)
                }
            })
            .sum();

        let _ = app_clone.emit(
            "transfer-event",
            UiEvent::Status { message: format!("Waiting for {peer_name} to accept…") },
        );

        let (tx, mut rx) = unbounded_channel();
        let app_ev = app_clone.clone();
        let ev_task = tauri::async_runtime::spawn(async move {
            while let Some(ev) = rx.recv().await {
                emit_core_event(&app_ev, ev);
            }
        });

        let res = nearby.send(&peer, &staged, &tx, &cancel).await;
        drop(tx);
        let _ = ev_task.await;

        if let Some(d) = stage_dir {
            let _ = fs::remove_dir_all(d);
        }
        state_arc.set_transfer_active(false);
        *state_arc.active_cancel.lock().await = None;

        let status = match &res {
            Ok(()) => "completed",
            Err(codedrop_core::localsend::client::NearbyError::Declined) => {
                let _ = app_clone.emit("transfer-event", UiEvent::Declined);
                "declined"
            }
            Err(codedrop_core::localsend::client::NearbyError::Cancelled) => {
                let _ = app_clone.emit("transfer-event", UiEvent::Cancelled);
                "cancelled"
            }
            Err(e) => {
                let _ =
                    app_clone.emit("transfer-event", UiEvent::Error { message: e.to_string() });
                "failed"
            }
        };
        append_history(
            &state_arc.data_dir,
            HistoryEntry::now("send", "nearby", peer_name, file_count, total_bytes, status),
        );
    });

    Ok(())
}

async fn accept_nearby_request(
    app: AppHandle,
    state: Arc<AppState>,
    req: codedrop_core::localsend::IncomingRequest,
) -> Result<(), String> {
    let settings = load_settings(&state.data_dir);
    let dest = receive_staging_dir(&state.data_dir, &settings);
    fs::create_dir_all(&dest).map_err(|e| format!("Could not create download folder: {e}"))?;

    let sender_name = req.from.alias.clone();
    let file_count = req.files.len();
    let total_bytes: u64 = req.files.iter().map(|f| f.size).sum();

    let cancel = CancellationToken::new();
    {
        let mut c = state.active_cancel.lock().await;
        *c = Some(cancel.clone());
    }
    state.set_transfer_active(true);

    let (tx, mut rx) = unbounded_channel();
    req.accept(dest.clone(), tx, cancel.clone());

    let state_arc = state.clone();
    let sender_for_note = sender_name.clone();
    tauri::async_runtime::spawn(async move {
        let mut any_failed = false;
        while let Some(ev) = rx.recv().await {
            match ev {
                Event::FileFinished { path } => {
                    if let Some((title, text)) = try_consume_text_note(&dest, &path) {
                        let _ = app.emit(
                            "transfer-event",
                            UiEvent::TextReceived {
                                title,
                                text,
                                sender: sender_for_note.clone(),
                            },
                        );
                    } else {
                        match finalize_received_file(&dest, &path).await {
                            Ok(()) => emit_core_event(&app, Event::FileFinished { path }),
                            Err(e) => {
                                any_failed = true;
                                emit_core_event(
                                    &app,
                                    Event::FileFailed {
                                        path,
                                        reason: format!("Saved locally, export failed: {e}"),
                                    },
                                );
                            }
                        }
                    }
                }
                Event::FileFailed { path, reason } => {
                    any_failed = true;
                    emit_core_event(&app, Event::FileFailed { path, reason });
                }
                other => emit_core_event(&app, other),
            }
        }
        state_arc.set_transfer_active(false);
        *state_arc.active_cancel.lock().await = None;

        let status = if cancel.is_cancelled() {
            "cancelled"
        } else if any_failed {
            "failed"
        } else {
            "completed"
        };
        append_history(
            &state_arc.data_dir,
            HistoryEntry::now("receive", "nearby", sender_name, file_count, total_bytes, status),
        );
    });

    Ok(())
}

#[tauri::command]
async fn nearby_accept(app: AppHandle, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let req = {
        let mut p = state.pending_nearby_offer.lock().await;
        p.take().ok_or("No pending offer.")?
    };
    accept_nearby_request(app, state.inner().clone(), req).await
}

#[tauri::command]
async fn nearby_decline(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let mut p = state.pending_nearby_offer.lock().await;
    if let Some(req) = p.take() {
        req.decline();
    }
    Ok(())
}

#[tauri::command]
async fn code_start_send(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    paths: Vec<String>,
    multi: Option<bool>,
) -> Result<(), String> {
    let is_multi = multi.unwrap_or(true);
    if paths.is_empty() {
        return Err("Select at least one file to send.".into());
    }
    // Cancel any previous send cleanly
    if let Some(prev) = state.active_cancel.lock().await.take() {
        prev.cancel();
    }
    *state.active_keeper.lock().await = None;

    let settings = load_settings(&state.data_dir);
    let cfg = build_session_config(&settings);

    let pre_cancel = CancellationToken::new();
    *state.active_cancel.lock().await = Some(pre_cancel.clone());
    state.set_transfer_active(true);

    let state_arc = state.inner().clone();
    let app_clone = app.clone();

    tauri::async_runtime::spawn(async move {
        let has_content = paths.iter().any(|p| p.starts_with("content://"));
        if has_content {
            let _ = app_clone.emit(
                "transfer-event",
                UiEvent::Status { message: "Preparing files…".into() },
            );
        }

        let app_stage = app_clone.clone();
        let cache_dir = state_arc.cache_dir.clone();
        let staged_res =
            tokio::task::spawn_blocking(move || stage_paths(&app_stage, &cache_dir, &paths)).await;

        let (staged, stage_dir) = match staged_res {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                state_arc.set_transfer_active(false);
                *state_arc.active_cancel.lock().await = None;
                let _ = app_clone.emit("transfer-event", UiEvent::Error { message: e });
                return;
            }
            Err(e) => {
                state_arc.set_transfer_active(false);
                *state_arc.active_cancel.lock().await = None;
                let _ = app_clone
                    .emit("transfer-event", UiEvent::Error { message: e.to_string() });
                return;
            }
        };

        if pre_cancel.is_cancelled() {
            if let Some(d) = stage_dir {
                let _ = fs::remove_dir_all(d);
            }
            state_arc.set_transfer_active(false);
            let _ = app_clone.emit("transfer-event", UiEvent::Cancelled);
            return;
        }

        let file_count = staged.len();
        let total_bytes: u64 = staged
            .iter()
            .map(|p| {
                if p.is_dir() {
                    dir_size(p)
                } else {
                    fs::metadata(p).map(|m| m.len()).unwrap_or(0)
                }
            })
            .sum();

        let (tx, mut rx) = unbounded_channel();
        let use_ws_server =
            cfg.server_url.starts_with("ws://") || cfg.server_url.starts_with("wss://");
        let handle = if !use_ws_server {
            session::start_send_8digit(cfg, staged, is_multi, tx)
        } else if is_multi {
            session::start_send_multi(cfg, staged, tx)
        } else {
            session::start_send(cfg, staged, tx)
        };
        let cancel = handle.canceller();
        let keeper = handle.keeper();

        *state_arc.active_cancel.lock().await = Some(cancel);
        *state_arc.active_keeper.lock().await = Some(keeper);

        let app_ev = app_clone.clone();
        let ev_task = tauri::async_runtime::spawn(async move {
            while let Some(ev) = rx.recv().await {
                emit_core_event(&app_ev, ev);
            }
        });

        let res = handle.join().await;
        let _ = ev_task.await;

        if let Some(d) = stage_dir {
            let _ = fs::remove_dir_all(d);
        }
        state_arc.set_transfer_active(false);
        *state_arc.active_cancel.lock().await = None;
        *state_arc.active_keeper.lock().await = None;

        let status = match res {
            Ok(SendOutcome::Completed) => {
                let _ = app_clone.emit("transfer-event", UiEvent::Finished);
                "completed"
            }
            Ok(SendOutcome::Declined) => {
                let _ = app_clone.emit("transfer-event", UiEvent::Declined);
                "declined"
            }
            Ok(SendOutcome::Cancelled) => {
                let _ = app_clone.emit("transfer-event", UiEvent::Cancelled);
                "cancelled"
            }
            Err(e) => {
                let _ = app_clone.emit(
                    "transfer-event",
                    UiEvent::Error { message: e.message(Side::Sender) },
                );
                "failed"
            }
        };
        append_history(
            &state_arc.data_dir,
            HistoryEntry::now(
                "send",
                "code",
                "Code transfer".into(),
                file_count,
                total_bytes,
                status,
            ),
        );
    });

    Ok(())
}

#[tauri::command]
async fn code_keep_waiting(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let k = state.active_keeper.lock().await.clone();
    if let Some(notify) = k {
        notify.notify_one();
        Ok(())
    } else {
        Err("No active code session.".into())
    }
}

#[tauri::command]
async fn code_receive(state: State<'_, Arc<AppState>>, input: String) -> Result<OfferDto, String> {
    let settings = load_settings(&state.data_dir);
    let cfg = build_session_config(&settings);
    let use_ws_server =
        cfg.server_url.starts_with("ws://") || cfg.server_url.starts_with("wss://");

    let incoming = if session::is_direct_code(&input) {
        session::receive_direct(&cfg, &input)
            .await
            .map_err(|e| e.to_string())?
    } else if !use_ws_server {
        session::receive_8digit(&cfg, &input)
            .await
            .map_err(|e| e.to_string())?
    } else {
        let code = Code::parse(&input).map_err(|e| e.to_string())?;
        session::receive(&cfg, &code)
            .await
            .map_err(|e| e.to_string())?
    };
    let offer = incoming.offer();
    let dto = OfferDto {
        mode: "code".into(),
        sender_name: incoming.sender_name().to_string(),
        fingerprint: String::new(),
        is_codedrop: true,
        files: offer
            .files
            .iter()
            .map(|f| OfferFileDto { path: f.path.clone(), size: f.size })
            .collect(),
        total_size: offer.total_size(),
    };

    let mut pending = state.pending_code_offer.lock().await;
    *pending = Some(incoming);
    Ok(dto)
}

#[tauri::command]
async fn code_accept(app: AppHandle, state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let incoming = {
        let mut p = state.pending_code_offer.lock().await;
        p.take().ok_or("No pending offer.")?
    };
    let settings = load_settings(&state.data_dir);
    let dest = receive_staging_dir(&state.data_dir, &settings);
    fs::create_dir_all(&dest).map_err(|e| format!("Could not create download folder: {e}"))?;

    let sender_name = incoming.sender_name().to_string();
    let file_count = incoming.offer().files.len();
    let total_bytes = incoming.offer().total_size();

    let cancel = CancellationToken::new();
    {
        let mut c = state.active_cancel.lock().await;
        *c = Some(cancel.clone());
    }
    state.set_transfer_active(true);

    let (tx, mut rx) = unbounded_channel();
    let app_ev = app.clone();
    let dest_ev = dest.clone();
    let sender_for_note = sender_name.clone();
    let ev_task = tauri::async_runtime::spawn(async move {
        let mut any_failed = false;
        while let Some(ev) = rx.recv().await {
            match ev {
                Event::FileFinished { path } => {
                    if let Some((title, text)) = try_consume_text_note(&dest_ev, &path) {
                        let _ = app_ev.emit(
                            "transfer-event",
                            UiEvent::TextReceived {
                                title,
                                text,
                                sender: sender_for_note.clone(),
                            },
                        );
                    } else {
                        match finalize_received_file(&dest_ev, &path).await {
                            Ok(()) => emit_core_event(&app_ev, Event::FileFinished { path }),
                            Err(e) => {
                                any_failed = true;
                                emit_core_event(
                                    &app_ev,
                                    Event::FileFailed {
                                        path,
                                        reason: format!("Saved locally, export failed: {e}"),
                                    },
                                );
                            }
                        }
                    }
                }
                Event::FileFailed { path, reason } => {
                    any_failed = true;
                    emit_core_event(&app_ev, Event::FileFailed { path, reason });
                }
                other => emit_core_event(&app_ev, other),
            }
        }
        any_failed
    });

    let state_arc = state.inner().clone();
    tauri::async_runtime::spawn(async move {
        let res = incoming.accept(dest, tx, cancel).await;
        let any_failed = ev_task.await.unwrap_or(false);

        state_arc.set_transfer_active(false);
        *state_arc.active_cancel.lock().await = None;

        let status = match res {
            Ok(()) => {
                let _ = app.emit("transfer-event", UiEvent::Finished);
                if any_failed {
                    "failed"
                } else {
                    "completed"
                }
            }
            Err(codedrop_core::session::SessionError::Cancelled) => {
                let _ = app.emit("transfer-event", UiEvent::Cancelled);
                "cancelled"
            }
            Err(e) => {
                let _ = app.emit("transfer-event", UiEvent::Error { message: e.to_string() });
                "failed"
            }
        };
        append_history(
            &state_arc.data_dir,
            HistoryEntry::now("receive", "code", sender_name, file_count, total_bytes, status),
        );
    });

    Ok(())
}

#[tauri::command]
async fn code_decline(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let incoming = {
        let mut p = state.pending_code_offer.lock().await;
        p.take()
    };
    if let Some(offer) = incoming {
        offer.decline().await;
    }
    Ok(())
}

#[tauri::command]
async fn cancel_transfer(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    if let Some(c) = state.active_cancel.lock().await.as_ref() {
        c.cancel();
    }
    Ok(())
}

#[tauri::command]
fn stage_text_item(
    state: State<'_, Arc<AppState>>,
    title: String,
    text: String,
) -> Result<SelectedItemDto, String> {
    if text.is_empty() {
        return Err("Enter some text to send.".into());
    }
    let dir = state.cache_dir.join("text");
    fs::create_dir_all(&dir).map_err(|e| format!("Could not prepare text dir: {e}"))?;
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let base = title.trim();
    let raw_name = if base.is_empty() {
        format!(".codedrop-note-clipboard-{ts}.txt")
    } else if base.ends_with(".txt") {
        format!(".codedrop-note-{base}")
    } else {
        format!(".codedrop-note-{base}.txt")
    };
    let name = sanitize_staged_filename(&raw_name);
    let path = dir.join(&name);
    fs::write(&path, text.as_bytes()).map_err(|e| format!("Could not write text file: {e}"))?;
    let size = text.len() as u64;
    let display_name = name
        .strip_prefix(".codedrop-note-")
        .unwrap_or(&name)
        .to_string();
    Ok(SelectedItemDto {
        path: path.to_string_lossy().into_owned(),
        name: display_name,
        size,
        is_dir: false,
    })
}

#[tauri::command]
async fn web_share_start(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
    paths: Vec<String>,
    public_internet: Option<bool>,
    encrypted: bool,
    pin: Option<String>,
    max_downloads: Option<u32>,
    expires_in_secs: Option<u64>,
    allow_upload: Option<bool>,
) -> Result<WebShareInfo, String> {
    if paths.is_empty() {
        return Err("Select at least one file or text item to share.".into());
    }

    // Stop any previous web share cleanly
    {
        let prev = state.web_share.lock().await.take();
        if let Some((handle, dir)) = prev {
            handle.stop().await;
            if let Some(d) = dir {
                let _ = fs::remove_dir_all(d);
            }
        }
    }

    let app_stage = app.clone();
    let cache_dir = state.cache_dir.clone();
    let (staged, stage_dir) =
        tokio::task::spawn_blocking(move || stage_paths(&app_stage, &cache_dir, &paths))
            .await
            .map_err(|e| e.to_string())??;

    let settings = load_settings(&state.data_dir);
    let upload_dir = receive_staging_dir(&state.data_dir, &settings);
    let cfg = WebShareConfig {
        device_name: settings.device_name,
        data_dir: state.data_dir.clone(),
        public_internet: public_internet.unwrap_or(true),
        encrypted,
        pin,
        max_downloads,
        expires_in_secs,
        allow_upload: allow_upload.unwrap_or(false),
        upload_dir,
    };

    let (tx, mut rx) = unbounded_channel();
    let handle = match web_share::start(cfg, staged, tx).await {
        Ok(h) => h,
        Err(e) => {
            if let Some(d) = stage_dir {
                let _ = fs::remove_dir_all(d);
            }
            return Err(e);
        }
    };
    let info = handle.info();
    *state.web_share.lock().await = Some((handle, stage_dir));

    let app_ev = app.clone();
    tauri::async_runtime::spawn(async move {
        while let Some(ev) = rx.recv().await {
            if let codedrop_core::web_share::WebShareEvent::Uploaded {
                ref filename,
                ref path,
                ..
            } = ev
            {
                #[cfg(target_os = "android")]
                {
                    let p = path.clone();
                    let f = filename.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        android_bridge::export_to_downloads(&p, &f)
                    })
                    .await;
                }
                #[cfg(not(target_os = "android"))]
                let _ = (filename, path);
            }
            let _ = app_ev.emit("web-share-event", ev);
        }
    });

    Ok(info)
}

#[tauri::command]
async fn web_share_stop(state: State<'_, Arc<AppState>>) -> Result<(), String> {
    let prev = state.web_share.lock().await.take();
    if let Some((handle, dir)) = prev {
        handle.stop().await;
        if let Some(d) = dir {
            let _ = fs::remove_dir_all(d);
        }
    }
    Ok(())
}

#[tauri::command]
async fn web_share_status(state: State<'_, Arc<AppState>>) -> Result<Option<WebShareInfo>, String> {
    let g = state.web_share.lock().await;
    Ok(g.as_ref().map(|(h, _)| h.info()))
}

#[tauri::command]
async fn open_download_folder(
    app: AppHandle,
    state: State<'_, Arc<AppState>>,
) -> Result<(), String> {
    let settings = load_settings(&state.data_dir);
    let dest = receive_staging_dir(&state.data_dir, &settings);
    let _ = fs::create_dir_all(&dest);
    app.opener()
        .open_path(dest.to_string_lossy().into_owned(), None::<&str>)
        .map_err(|e| e.to_string())
}

fn parse_deep_link_code(raw: &str) -> Option<String> {
    if let Ok(u) = url::Url::parse(raw) {
        if let Some((_, v)) = u.query_pairs().find(|(k, _)| k == "code") {
            if session::is_direct_code(&v) || Code::parse(&v).is_ok() {
                return Some(v.into_owned());
            }
        }
        if let Some(frag) = u.fragment() {
            if session::is_direct_code(frag) || Code::parse(frag).is_ok() {
                return Some(frag.to_string());
            }
        }
    }
    if session::is_direct_code(raw) || Code::parse(raw).is_ok() {
        return Some(raw.to_string());
    }
    None
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    #[allow(unused_mut)]
    let mut builder = tauri::Builder::default();

    // Prevent duplicate desktop instances fighting over port 53317; bring existing window to front.
    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    {
        builder = builder.plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            if let Some(w) = app.get_webview_window("main") {
                let _ = w.unminimize();
                let _ = w.show();
                let _ = w.set_focus();
            }
            if let Some(state) = app.try_state::<Arc<AppState>>() {
                let st = state.inner().clone();
                let app_h = app.clone();
                let mut iter = args.into_iter().skip(1);
                let mut send_paths = Vec::new();
                while let Some(arg) = iter.next() {
                    if arg == "--send" {
                        if let Some(p) = iter.next() {
                            if !p.is_empty() {
                                send_paths.push(p);
                            }
                        }
                    } else if arg.starts_with("codedrop://") {
                        let st_c = st.clone();
                        let app_c = app_h.clone();
                        tauri::async_runtime::spawn(async move {
                            handle_incoming_deep_link(&app_c, &st_c, &arg).await;
                        });
                    }
                }
                if !send_paths.is_empty() {
                    let st_s = st.clone();
                    let app_s = app_h.clone();
                    tauri::async_runtime::spawn(async move {
                        st_s.pending_send_paths.lock().await.extend(send_paths);
                        let _ = app_s.emit("incoming-share", ());
                    });
                }
            }
        }));
    }

    builder
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_fs::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_deep_link::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .setup(|app| {
            let data_dir = app
                .path()
                .app_data_dir()
                .unwrap_or_else(|_| PathBuf::from("."));
            let cache_dir = app
                .path()
                .app_cache_dir()
                .unwrap_or_else(|_| data_dir.join("cache"));
            let _ = fs::create_dir_all(&data_dir);
            let _ = fs::create_dir_all(&cache_dir);

            // Clean up any leftover staged files from a previous crash
            let _ = fs::remove_dir_all(cache_dir.join("staged"));
            let _ = fs::remove_dir_all(cache_dir.join("text"));

            let state = Arc::new(AppState::new(data_dir, cache_dir));
            app.manage(state.clone());

            // Collect cold-start `--send <path>` arguments (Windows right-click menu)
            {
                let mut iter = std::env::args().skip(1);
                let mut send_paths = Vec::new();
                while let Some(arg) = iter.next() {
                    if arg == "--send" {
                        if let Some(p) = iter.next() {
                            if !p.is_empty() {
                                send_paths.push(p);
                            }
                        }
                    }
                }
                if !send_paths.is_empty() {
                    let st_s = state.clone();
                    tauri::async_runtime::spawn(async move {
                        st_s.pending_send_paths.lock().await.extend(send_paths);
                    });
                }
            }

            // Auto-start Nearby mode if enabled in settings
            let handle = app.handle().clone();
            let state_bg = state.clone();
            tauri::async_runtime::spawn(async move {
                let _ = start_nearby_inner(handle, state_bg).await;
            });

            // Handle cold-start deep links
            if let Ok(Some(urls)) = app.deep_link().get_current() {
                for url in urls {
                    let h = app.handle().clone();
                    let st = state.clone();
                    let raw = url.to_string();
                    tauri::async_runtime::spawn(async move {
                        handle_incoming_deep_link(&h, &st, &raw).await;
                    });
                }
            }

            // Handle runtime codedrop:// deep links
            let dl_handle = app.handle().clone();
            let dl_state = state.clone();
            app.deep_link().on_open_url(move |event| {
                for url in event.urls() {
                    let h = dl_handle.clone();
                    let st = dl_state.clone();
                    let raw = url.to_string();
                    tauri::async_runtime::spawn(async move {
                        handle_incoming_deep_link(&h, &st, &raw).await;
                    });
                }
            });

            // Desktop system tray + close-to-tray ONLY during active transfers
            #[cfg(not(any(target_os = "android", target_os = "ios")))]
            {
                use tauri::menu::{Menu, MenuItem};
                use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
                use tauri::WindowEvent;

                let show_i = MenuItem::with_id(app, "show", "Show CodeDrop", true, None::<&str>)?;
                let quit_i = MenuItem::with_id(app, "quit", "Quit", true, None::<&str>)?;
                let menu = Menu::with_items(app, &[&show_i, &quit_i])?;

                let mut tray = TrayIconBuilder::new()
                    .menu(&menu)
                    .tooltip("CodeDrop")
                    .on_menu_event(|app, event| match event.id.as_ref() {
                        "show" => {
                            if let Some(w) = app.get_webview_window("main") {
                                let _ = w.unminimize();
                                let _ = w.show();
                                let _ = w.set_focus();
                            }
                        }
                        "quit" => {
                            app.exit(0);
                        }
                        _ => {}
                    })
                    .on_tray_icon_event(|tray, event| {
                        if let TrayIconEvent::Click {
                            button: MouseButton::Left,
                            button_state: MouseButtonState::Up,
                            ..
                        } = event
                        {
                            let app = tray.app_handle();
                            if let Some(w) = app.get_webview_window("main") {
                                let _ = w.unminimize();
                                let _ = w.show();
                                let _ = w.set_focus();
                            }
                        }
                    });
                if let Some(icon) = app.default_window_icon() {
                    tray = tray.icon(icon.clone());
                }
                let _ = tray.build(app);

                if let Some(win) = app.get_webview_window("main") {
                    let st = state.clone();
                    let w_clone = win.clone();
                    win.on_window_event(move |event| {
                        if let WindowEvent::CloseRequested { api, .. } = event {
                            if st.is_transfer_active() {
                                api.prevent_close();
                                let _ = w_clone.hide();
                            }
                        }
                    });
                }
            }

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            get_platform,
            get_settings,
            save_settings,
            get_history,
            clear_history,
            clear_unfinished_downloads,
            check_public_network,
            get_nearby_error,
            take_pending_deep_link,
            take_pending_shared,
            toggle_trusted_device,
            save_text_note,
            inspect_selection,
            nearby_start,
            nearby_stop,
            nearby_devices,
            nearby_refresh,
            nearby_send,
            nearby_accept,
            nearby_decline,
            code_start_send,
            code_keep_waiting,
            code_receive,
            code_accept,
            code_decline,
            cancel_transfer,
            stage_text_item,
            web_share_start,
            web_share_stop,
            web_share_status,
            open_download_folder,
        ])
        .run(tauri::generate_context!())
        .expect("error while running CodeDrop");
}

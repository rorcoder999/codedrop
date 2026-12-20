use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

#[cfg(target_os = "android")]
use crate::android_bridge;

/// Empty by default = zero-server Direct P2P codes (`CD1-...`) over iroh QUIC.
/// Users can optionally set a self-hosted `server/` URL for short 8-digit codes.
pub const DEFAULT_SERVER_URL: &str = "";
pub const DEFAULT_LINK_BASE: &str = "";
const MAX_HISTORY: usize = 50;

pub fn link_base_for_server(server_url: &str) -> String {
    if let Ok(mut u) = url::Url::parse(server_url.trim()) {
        let scheme = match u.scheme() {
            "ws" => "http",
            _ => "https",
        };
        if u.set_scheme(scheme).is_ok() {
            u.set_path("/r");
            u.set_query(None);
            u.set_fragment(None);
            return u.to_string();
        }
    }
    DEFAULT_LINK_BASE.to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    pub device_name: String,
    pub download_dir: String,
    pub server_url: String,
    pub relay_url: String,
    pub theme: String, // "system" | "dark" | "black" | "light"
    pub nearby_visible: bool,
    #[serde(default)]
    pub trusted_fingerprints: Vec<String>,
}

impl Settings {
    pub fn default_with_dirs(default_download: PathBuf) -> Self {
        let device_name = default_device_name();
        Self {
            device_name,
            download_dir: default_download.to_string_lossy().into_owned(),
            server_url: DEFAULT_SERVER_URL.into(),
            relay_url: String::new(),
            theme: "system".into(),
            nearby_visible: true,
            trusted_fingerprints: Vec::new(),
        }
    }
}

fn default_device_name() -> String {
    #[cfg(target_os = "android")]
    {
        android_bridge::get_device_model().unwrap_or_else(|| "Android Phone".into())
    }
    #[cfg(not(target_os = "android"))]
    {
        hostname::get()
            .ok()
            .and_then(|h| h.into_string().ok())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "CodeDrop-PC".into())
    }
}

/// Checks whether a directory can actually have files created, renamed, and removed inside it.
/// On Android 11+ Scoped Storage, `create_dir_all` can succeed while creating files fails with EACCES.
pub fn is_dir_writable(dir: &Path) -> bool {
    if fs::create_dir_all(dir).is_err() {
        return false;
    }
    let probe_a = dir.join(".codedrop-write-probe");
    let probe_b = dir.join(".codedrop-write-probe2");
    let ok = fs::write(&probe_a, b"ok").is_ok() && fs::rename(&probe_a, &probe_b).is_ok();
    let _ = fs::remove_file(&probe_a);
    let _ = fs::remove_file(&probe_b);
    ok
}

pub fn default_download_dir(app_data_dir: &Path) -> PathBuf {
    #[cfg(target_os = "android")]
    {
        // Always download into guaranteed-writable app-private staging storage,
        // then export finished files into public Downloads/CodeDrop via MediaStore.
        app_data_dir.join("incoming")
    }
    #[cfg(not(target_os = "android"))]
    {
        dirs::download_dir()
            .unwrap_or_else(|| app_data_dir.to_path_buf())
            .join("CodeDrop")
    }
}

/// Returns the actual writable directory `codedrop-core` writes into.
/// On Android this is always `app_data_dir/incoming` before MediaStore export.
pub fn receive_staging_dir(data_dir: &Path, settings: &Settings) -> PathBuf {
    #[cfg(target_os = "android")]
    {
        let _ = settings;
        let dir = data_dir.join("incoming");
        let _ = fs::create_dir_all(&dir);
        dir
    }
    #[cfg(not(target_os = "android"))]
    {
        let configured = PathBuf::from(&settings.download_dir);
        if is_dir_writable(&configured) {
            configured
        } else {
            let fallback = default_download_dir(data_dir);
            let _ = fs::create_dir_all(&fallback);
            fallback
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryEntry {
    pub id: String,
    pub direction: String, // "send" | "receive"
    pub mode: String,      // "code" | "nearby"
    pub peer: String,
    pub file_count: usize,
    pub total_bytes: u64,
    pub status: String, // "completed" | "failed" | "cancelled" | "declined"
    pub timestamp: String,
}

impl HistoryEntry {
    pub fn now(
        direction: &str,
        mode: &str,
        peer: String,
        file_count: usize,
        total_bytes: u64,
        status: &str,
    ) -> Self {
        let now = OffsetDateTime::now_utc();
        let timestamp = now.format(&Rfc3339).unwrap_or_default();
        let id = format!("{}-{}", now.unix_timestamp_nanos(), file_count);
        Self {
            id,
            direction: direction.into(),
            mode: mode.into(),
            peer,
            file_count,
            total_bytes,
            status: status.into(),
            timestamp,
        }
    }
}

pub fn load_settings(data_dir: &Path) -> Settings {
    let path = data_dir.join("settings.json");
    let def = Settings::default_with_dirs(default_download_dir(data_dir));
    let Ok(bytes) = fs::read(&path) else {
        return def;
    };
    #[allow(unused_mut)]
    let mut s: Settings = serde_json::from_slice(&bytes).unwrap_or(def);

    // Migrate old unreachable localhost default to zero-server Direct P2P mode
    if s.server_url.trim() == "ws://127.0.0.1:8787/ws" {
        s.server_url.clear();
    }

    #[cfg(target_os = "android")]
    {
        // Heal old installs that saved unwritable `/storage/emulated/0/Download/CodeDrop`
        if s.download_dir.starts_with("/storage/emulated/0/Download")
            || !is_dir_writable(Path::new(&s.download_dir))
        {
            s.download_dir = "Downloads/CodeDrop".into();
        }
        if s.device_name == "Android Phone" {
            if let Some(model) = android_bridge::get_device_model() {
                s.device_name = model;
            }
        }
    }

    s
}

pub fn save_settings(data_dir: &Path, settings: &Settings) -> Result<(), String> {
    fs::create_dir_all(data_dir).map_err(|e| e.to_string())?;
    let path = data_dir.join("settings.json");
    let json = serde_json::to_vec_pretty(settings).map_err(|e| e.to_string())?;
    fs::write(path, json).map_err(|e| e.to_string())
}

pub fn load_history(data_dir: &Path) -> Vec<HistoryEntry> {
    let path = data_dir.join("history.json");
    let Ok(bytes) = fs::read(&path) else {
        return Vec::new();
    };
    serde_json::from_slice(&bytes).unwrap_or_default()
}

pub fn append_history(data_dir: &Path, entry: HistoryEntry) -> Vec<HistoryEntry> {
    let mut list = load_history(data_dir);
    list.insert(0, entry);
    list.truncate(MAX_HISTORY);
    let _ = fs::create_dir_all(data_dir);
    if let Ok(json) = serde_json::to_vec_pretty(&list) {
        let _ = fs::write(data_dir.join("history.json"), json);
    }
    list
}

pub fn clear_history(data_dir: &Path) -> Result<(), String> {
    let path = data_dir.join("history.json");
    if path.exists() {
        fs::remove_file(path).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Deletes all `.codedrop-part` files recursively inside `dir`. Returns count removed.
pub fn clear_unfinished_parts(dir: &Path) -> u64 {
    fn walk(p: &Path, removed: &mut u64) {
        let Ok(entries) = fs::read_dir(p) else { return };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, removed);
            } else if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".codedrop-part"))
            {
                if fs::remove_file(&path).is_ok() {
                    *removed += 1;
                }
            }
        }
    }
    let mut removed = 0;
    walk(dir, &mut removed);
    removed
}

/// On Windows, returns true if any active physical Wi-Fi/Ethernet profile is set to Public.
pub fn is_windows_public_network() -> bool {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x08000000;
        let out = std::process::Command::new("powershell")
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                "$p = Get-NetConnectionProfile -ErrorAction SilentlyContinue | Where-Object { $_.InterfaceAlias -notmatch 'Tailscale|vEthernet|WSL|Loopback' }; ($p.NetworkCategory -contains 'Public') -and -not ($p.NetworkCategory -contains 'Private')",
            ])
            .creation_flags(CREATE_NO_WINDOW)
            .output();
        if let Ok(o) = out {
            let s = String::from_utf8_lossy(&o.stdout);
            return s.trim().eq_ignore_ascii_case("true");
        }
        false
    }
    #[cfg(not(target_os = "windows"))]
    {
        false
    }
}

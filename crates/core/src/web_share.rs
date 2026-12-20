//! Self-contained in-app HTTP/HTTPS Share-via-Link server.
//!
//! Runs directly inside CodeDrop with zero external servers or cloud dependencies:
//! any browser on the network can open the link and download the shared files,
//! with optional HTTPS encryption + PIN protection, custom download count limit,
//! and custom expiry timer.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use axum_server::tls_rustls::RustlsConfig;
use rand::Rng;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_util::io::ReaderStream;

use crate::localsend::cert;
use crate::scan::scan;
use crate::tunnel::{self, PublicTunnel};
use crate::wire::Outgoing;

#[derive(Debug, Clone)]
pub struct WebShareConfig {
    pub device_name: String,
    pub data_dir: PathBuf,
    /// `true` = expose over public internet via built-in HTTPS tunnel; `false` = local Wi-Fi only.
    pub public_internet: bool,
    /// `true` = HTTPS (TLS) + PIN protection; `false` = plain HTTP on LAN (or open HTTPS on internet).
    pub encrypted: bool,
    /// Optional custom PIN; if `encrypted` is true and this is None/empty, a 6-digit PIN is generated.
    pub pin: Option<String>,
    /// Maximum number of file downloads allowed (`None` = unlimited).
    pub max_downloads: Option<u32>,
    /// Auto-expire after this many seconds (`None` = no time limit).
    pub expires_in_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebShareInfo {
    /// Primary URL to share (public `https://...` when `public_internet` is on, else LAN URL).
    pub url: String,
    /// Always-available local Wi-Fi URL.
    pub local_url: String,
    pub public_internet: bool,
    pub encrypted: bool,
    pub pin: Option<String>,
    pub max_downloads: Option<u32>,
    pub downloads: u32,
    pub expires_in_secs: Option<u64>,
    pub file_count: usize,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum WebShareEvent {
    Updated { downloads: u32, max_downloads: Option<u32> },
    Ended { reason: String },
}

pub type WebShareTx = mpsc::UnboundedSender<WebShareEvent>;

struct ShareState {
    device_name: String,
    token: String,
    pin: Option<String>,
    out: Outgoing,
    max_downloads: Option<u32>,
    downloads: AtomicU32,
    deadline: Option<Instant>,
    closed: AtomicBool,
    http_handle: axum_server::Handle<SocketAddr>,
    events: WebShareTx,
}

impl ShareState {
    fn is_expired(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
            || self.deadline.is_some_and(|d| Instant::now() >= d)
    }

    fn limit_reached(&self) -> bool {
        self.max_downloads
            .is_some_and(|max| self.downloads.load(Ordering::SeqCst) >= max)
    }

    fn close_with(&self, reason: &str) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            let _ = self.events.send(WebShareEvent::Ended { reason: reason.into() });
            self.http_handle.graceful_shutdown(Some(Duration::from_secs(3)));
        }
    }
}

pub struct WebShareHandle {
    info: WebShareInfo,
    state: Arc<ShareState>,
    task: tokio::task::JoinHandle<()>,
    expiry_task: Option<tokio::task::JoinHandle<()>>,
    tunnel: Option<PublicTunnel>,
}

impl WebShareHandle {
    pub fn info(&self) -> WebShareInfo {
        let mut info = self.info.clone();
        info.downloads = self.state.downloads.load(Ordering::SeqCst);
        info
    }

    pub async fn stop(mut self) {
        if let Some(t) = self.expiry_task.take() {
            t.abort();
        }
        if let Some(tun) = self.tunnel.take() {
            tun.stop().await;
        }
        self.state.closed.store(true, Ordering::SeqCst);
        self.state.http_handle.shutdown();
        let _ = (&mut self.task).await;
    }
}

impl Drop for WebShareHandle {
    fn drop(&mut self) {
        if let Some(t) = self.expiry_task.take() {
            t.abort();
        }
        let _ = self.tunnel.take();
        self.state.closed.store(true, Ordering::SeqCst);
        self.state.http_handle.shutdown();
    }
}

/// Detects the best local IPv4 address for LAN browser access.
fn best_local_ipv4() -> Ipv4Addr {
    if let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("8.8.8.8:80").is_ok() {
            if let Ok(addr) = sock.local_addr() {
                if let IpAddr::V4(ip) = addr.ip() {
                    if !ip.is_loopback() && !ip.is_unspecified() {
                        return ip;
                    }
                }
            }
        }
    }
    for iface in netdev::get_interfaces() {
        if iface.is_up() && !iface.is_loopback() {
            for ip in iface.ipv4_addrs() {
                if !ip.is_loopback() && !ip.is_unspecified() {
                    return ip;
                }
            }
        }
    }
    Ipv4Addr::LOCALHOST
}

fn random_token() -> String {
    let mut rng = rand::thread_rng();
    const CHARS: &[u8] = b"abcdefghjkmnpqrstuvwxyz23456789";
    (0..10)
        .map(|_| CHARS[rng.gen_range(0..CHARS.len())] as char)
        .collect()
}

fn random_pin() -> String {
    let mut rng = rand::thread_rng();
    format!("{:06}", rng.gen_range(0..1_000_000u32))
}

#[allow(deprecated)]
fn tls_config(identity: &cert::Identity) -> Result<rustls::ServerConfig, rustls::Error> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(identity.cert_der.clone())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(identity.key_der.clone())),
        )?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

/// Starts a self-contained HTTP or HTTPS share server on a free local port.
pub async fn start(
    cfg: WebShareConfig,
    selection: Vec<PathBuf>,
    events: WebShareTx,
) -> Result<WebShareHandle, String> {
    let out = tokio::task::spawn_blocking(move || scan(&selection))
        .await
        .map_err(|e| format!("Scan task failed: {e}"))?
        .map_err(|e| format!("Could not read selected files: {e}"))?;

    if out.offer.files.is_empty() {
        return Err("No files found to share.".into());
    }

    let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0))
        .map_err(|e| format!("Could not start share server: {e}"))?;
    let port = listener
        .local_addr()
        .map_err(|e| format!("Could not inspect server port: {e}"))?
        .port();

    let ip = best_local_ipv4();
    let token = random_token();
    let pin = match cfg.pin.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(custom) => Some(custom.to_string()),
        None if cfg.encrypted => Some(random_pin()),
        None => None,
    };

    // When using the public HTTPS tunnel, the tunnel terminates public TLS and forwards
    // plain HTTP over the encrypted SSH tunnel to our local port.
    let use_local_tls = cfg.encrypted && !cfg.public_internet;
    let scheme = if use_local_tls { "https" } else { "http" };
    let local_url = format!("{scheme}://{ip}:{port}/s/{token}");
    let file_count = out.offer.files.len();
    let total_bytes = out.offer.total_size();
    let deadline = cfg.expires_in_secs.map(|s| Instant::now() + Duration::from_secs(s));
    let http_handle = axum_server::Handle::new();

    let state = Arc::new(ShareState {
        device_name: cfg.device_name,
        token: token.clone(),
        pin: pin.clone(),
        out,
        max_downloads: cfg.max_downloads,
        downloads: AtomicU32::new(0),
        deadline,
        closed: AtomicBool::new(false),
        http_handle: http_handle.clone(),
        events,
    });

    let app = Router::new()
        .route("/s/{token}", get(serve_page))
        .route("/s/{token}/d/{idx}", get(serve_file))
        .with_state(state.clone());

    let task = if use_local_tls {
        let identity = cert::load_or_create(&cfg.data_dir)
            .map_err(|e| format!("Could not load TLS certificate: {e}"))?;
        let tls = RustlsConfig::from_config(Arc::new(
            tls_config(&identity).map_err(|e| format!("TLS setup failed: {e}"))?,
        ));
        let server = axum_server::from_tcp_rustls(listener, tls)
            .map_err(|e| format!("Could not bind HTTPS server: {e}"))?
            .handle(http_handle);
        tokio::spawn(async move {
            let _ = server.serve(app.into_make_service()).await;
        })
    } else {
        let server = axum_server::from_tcp(listener)
            .map_err(|e| format!("Could not bind HTTP server: {e}"))?
            .handle(http_handle);
        tokio::spawn(async move {
            let _ = server.serve(app.into_make_service()).await;
        })
    };

    let tunnel = if cfg.public_internet {
        let lease = cfg.expires_in_secs.unwrap_or(3600).min(7200) as u32;
        match tunnel::open_public(ip, port, scheme, lease).await {
            Ok(t) => Some(t),
            Err(e) => {
                state.closed.store(true, Ordering::SeqCst);
                state.http_handle.shutdown();
                let _ = task.await;
                return Err(e);
            }
        }
    } else {
        None
    };

    let url = match &tunnel {
        Some(t) => format!("{}/s/{token}", t.public_url()),
        None => local_url.clone(),
    };

    let is_encrypted = cfg.encrypted
        || tunnel.as_ref().is_some_and(|t| !t.is_direct());

    let expiry_task = cfg.expires_in_secs.map(|secs| {
        let st = state.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(secs)).await;
            st.close_with("Share link expired.");
        })
    });

    let info = WebShareInfo {
        url,
        local_url,
        public_internet: cfg.public_internet,
        encrypted: is_encrypted,
        pin,
        max_downloads: cfg.max_downloads,
        downloads: 0,
        expires_in_secs: cfg.expires_in_secs,
        file_count,
        total_bytes,
    };

    Ok(WebShareHandle { info, state, task, expiry_task, tunnel })
}

#[derive(Deserialize)]
struct PinQuery {
    pin: Option<String>,
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn human_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    const UNITS: [&str; 4] = ["KB", "MB", "GB", "TB"];
    let mut n = bytes as f64 / 1024.0;
    let mut i = 0;
    while n >= 1024.0 && i < UNITS.len() - 1 {
        n /= 1024.0;
        i += 1;
    }
    format!("{n:.1} {}", UNITS[i])
}

async fn serve_page(
    State(state): State<Arc<ShareState>>,
    AxumPath(token): AxumPath<String>,
    Query(q): Query<PinQuery>,
) -> Response {
    if token != state.token {
        return (StatusCode::NOT_FOUND, Html("<h2>Link not found</h2>")).into_response();
    }
    if state.is_expired() {
        return (StatusCode::GONE, Html("<h2>This share link has expired.</h2>")).into_response();
    }
    if state.limit_reached() {
        return (
            StatusCode::GONE,
            Html("<h2>Download limit reached for this link.</h2>"),
        )
            .into_response();
    }

    if let Some(expected_pin) = &state.pin {
        let provided = q.pin.as_deref().unwrap_or("");
        if provided != expected_pin {
            let err_msg = if q.pin.is_some() {
                "<div class='err'>Incorrect PIN. Please try again.</div>"
            } else {
                ""
            };
            let html = format!(
                r#"<!doctype html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>CodeDrop — Enter PIN</title>
<style>
*{{box-sizing:border-box}}body{{margin:0;min-height:100vh;display:grid;place-items:center;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;background:#000;color:#fff;padding:20px}}
.card{{max-width:400px;width:100%;background:#0a0a0c;border:1px solid rgba(255,255,255,.12);border-radius:16px;padding:26px 22px;text-align:center}}
h1{{margin:0 0 6px;font-size:21px}}p{{color:#9498a4;font-size:14px;margin:0 0 18px}}
input{{width:100%;padding:12px;border-radius:10px;border:1px solid rgba(255,255,255,.15);background:#151518;color:#fff;font-size:20px;letter-spacing:4px;text-align:center;margin-bottom:12px}}
button{{width:100%;padding:12px;border-radius:10px;border:none;background:#3b82f6;color:#fff;font-weight:600;font-size:15px;cursor:pointer}}
.err{{color:#ef4444;font-size:13px;margin-bottom:12px}}
</style></head><body><div class="card">
<h1>CodeDrop</h1><p><strong>{}</strong> shared protected files. Enter the PIN to unlock.</p>
{err_msg}
<form method="GET"><input name="pin" type="text" placeholder="Enter PIN" autocomplete="off" required><button type="submit">Unlock files</button></form>
</div></body></html>"#,
                escape_html(&state.device_name)
            );
            return Html(html).into_response();
        }
    }

    let pin_qs = state
        .pin
        .as_deref()
        .map(|p| format!("?pin={p}"))
        .unwrap_or_default();

    let used = state.downloads.load(Ordering::SeqCst);
    let limit_badge = match state.max_downloads {
        Some(max) => format!("{} / {} downloads used", used, max),
        None => format!("{} downloaded · Unlimited", used),
    };

    let mut rows = String::new();
    for (idx, f) in state.out.offer.files.iter().enumerate() {
        rows.push_str(&format!(
            r#"<div class="row"><div class="meta"><div class="name">{}</div><div class="sz">{}</div></div><a class="dl" href="/s/{}/d/{idx}{}">Download</a></div>"#,
            escape_html(&f.path),
            human_bytes(f.size),
            state.token,
            pin_qs
        ));
    }

    let html = format!(
        r#"<!doctype html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>CodeDrop — Shared Files</title>
<style>
*{{box-sizing:border-box}}body{{margin:0;min-height:100vh;display:grid;place-items:center;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif;background:#000;color:#fff;padding:16px}}
.card{{max-width:480px;width:100%;background:#0a0a0c;border:1px solid rgba(255,255,255,.12);border-radius:16px;padding:22px}}
.hdr{{display:flex;align-items:center;justify-content:space-between;gap:10px;margin-bottom:14px}}
.title{{font-size:19px;font-weight:700}}.sub{{color:#9498a4;font-size:13px}}
.pill{{background:#151518;border:1px solid rgba(255,255,255,.1);color:#10b981;font-size:12px;font-weight:600;padding:4px 10px;border-radius:999px;white-space:nowrap}}
.list{{display:flex;flex-direction:column;gap:8px}}
.row{{display:flex;align-items:center;justify-content:space-between;gap:10px;background:#151518;border:1px solid rgba(255,255,255,.08);border-radius:12px;padding:10px 12px}}
.meta{{min-width:0;flex:1}}.name{{font-weight:600;font-size:14px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}}.sz{{color:#9498a4;font-size:12px}}
.dl{{background:#3b82f6;color:#fff;text-decoration:none;font-weight:600;font-size:13px;padding:8px 14px;border-radius:9px;flex-shrink:0}}
.foot{{margin-top:14px;text-align:center;color:#9498a4;font-size:12px}}
</style></head><body><div class="card">
<div class="hdr"><div><div class="title">{}</div><div class="sub">{} file{} · {}</div></div><span class="pill">{}</span></div>
<div class="list">{rows}</div>
<div class="foot">Served directly from the sender&rsquo;s device via CodeDrop</div>
</div></body></html>"#,
        escape_html(&state.device_name),
        state.out.offer.files.len(),
        if state.out.offer.files.len() == 1 { "" } else { "s" },
        human_bytes(state.out.offer.total_size()),
        limit_badge
    );

    Html(html).into_response()
}

async fn serve_file(
    State(state): State<Arc<ShareState>>,
    AxumPath((token, idx)): AxumPath<(String, usize)>,
    Query(q): Query<PinQuery>,
) -> Response {
    if token != state.token {
        return StatusCode::NOT_FOUND.into_response();
    }
    if state.is_expired() {
        return StatusCode::GONE.into_response();
    }
    if let Some(expected_pin) = &state.pin {
        if q.pin.as_deref() != Some(expected_pin.as_str()) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
    }
    let Some(source) = state.out.sources.get(idx) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(entry) = state.out.offer.files.get(idx) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    // Enforce custom download limit atomically
    if let Some(max) = state.max_downloads {
        let mut cur = state.downloads.load(Ordering::SeqCst);
        loop {
            if cur >= max {
                return (StatusCode::GONE, "Download limit reached").into_response();
            }
            match state.downloads.compare_exchange(
                cur,
                cur + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    } else {
        state.downloads.fetch_add(1, Ordering::SeqCst);
    }

    let now_count = state.downloads.load(Ordering::SeqCst);
    let _ = state.events.send(WebShareEvent::Updated {
        downloads: now_count,
        max_downloads: state.max_downloads,
    });

    let file = match tokio::fs::File::open(source).await {
        Ok(f) => f,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let size = file.metadata().await.map(|m| m.len()).unwrap_or(entry.size);
    let filename = entry
        .path
        .rsplit('/')
        .next()
        .unwrap_or(&entry.path)
        .replace('"', "_");
    let mime = mime_guess::from_path(&filename)
        .first_or_octet_stream()
        .to_string();

    if state.max_downloads.is_some_and(|max| now_count >= max) {
        let st = state.clone();
        tokio::spawn(async move {
            // Give the final stream a moment to start before graceful shutdown
            tokio::time::sleep(Duration::from_millis(250)).await;
            st.close_with("Download limit reached.");
        });
    }

    let stream = ReaderStream::with_capacity(file, 256 * 1024);
    let body = Body::from_stream(stream);
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, mime),
            (header::CONTENT_LENGTH, size.to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            ),
        ],
        body,
    )
        .into_response()
}

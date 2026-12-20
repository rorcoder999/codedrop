//! Public internet exposure for CodeDrop's in-app Web Share server:
//! 1. First tries automatic router **UPnP port forwarding** (`igd-next`) for direct
//!    full-ISP-speed transfers with zero external server in the middle.
//! 2. Automatically falls back to an embedded pure-Rust SSH reverse tunnel
//!    (`russh` + `ring`, tuned with 8 MB window + 256 KB buffers + TCP_NODELAY)
//!    so sharing works even behind mobile 4G/5G CGNAT.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use igd_next::aio::tokio as igd_tokio;
use igd_next::{PortMappingProtocol, SearchOptions};
use russh::client::{self, AuthResult, ChannelOpenHandle, Handler, Msg};
use russh::keys::PublicKeyOrCertificate;
use russh::{Channel, ChannelMsg};
use tokio::io::copy_bidirectional_with_sizes;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::time::timeout;

const UPNP_TIMEOUT: Duration = Duration::from_secs(3);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(12);
const URL_TIMEOUT: Duration = Duration::from_secs(12);
const BUF_SIZE: usize = 256 * 1024;

/// Public SSH-to-HTTPS tunnel providers tried in order (zero account required).
/// `(host, port, user, remote_bind_port)`
/// `serveo.net` is tried first because `localhost.run` heavily throttles free anonymous downloads.
const PROVIDERS: &[(&str, u16, &str, u32)] = &[
    ("serveo.net", 22, "codedrop", 80),
    ("localhost.run", 22, "nokey", 80),
];

pub enum PublicTunnel {
    /// Direct public IP via router UPnP (full ISP speed, zero relay).
    Upnp {
        public_url: String,
        gateway: igd_next::aio::Gateway<igd_tokio::Tokio>,
        external_port: u16,
    },
    /// Embedded SSH reverse tunnel (works behind 4G/5G CGNAT).
    Ssh {
        public_url: String,
        session: client::Handle<TunnelClient>,
        reader_task: tokio::task::JoinHandle<()>,
    },
}

impl PublicTunnel {
    pub fn public_url(&self) -> &str {
        match self {
            PublicTunnel::Upnp { public_url, .. } => public_url,
            PublicTunnel::Ssh { public_url, .. } => public_url,
        }
    }

    pub fn is_direct(&self) -> bool {
        matches!(self, PublicTunnel::Upnp { .. })
    }

    pub async fn stop(self) {
        match &self {
            PublicTunnel::Upnp { gateway, external_port, .. } => {
                let _ = timeout(
                    Duration::from_secs(2),
                    gateway.remove_port(PortMappingProtocol::TCP, *external_port),
                )
                .await;
            }
            PublicTunnel::Ssh { session, reader_task, .. } => {
                reader_task.abort();
                let _ = session
                    .disconnect(russh::Disconnect::ByApplication, "", "en")
                    .await;
            }
        }
    }
}

impl Drop for PublicTunnel {
    fn drop(&mut self) {
        if let PublicTunnel::Ssh { reader_task, .. } = self {
            reader_task.abort();
        }
    }
}

/// Attempts direct router UPnP port forwarding. Returns `None` on CGNAT or non-UPnP routers.
async fn try_upnp(
    local_ip: Ipv4Addr,
    local_port: u16,
    scheme: &str,
    lease_secs: u32,
) -> Option<PublicTunnel> {
    let mut opts = SearchOptions::default();
    opts.timeout = Some(UPNP_TIMEOUT);
    let gateway = timeout(UPNP_TIMEOUT, igd_tokio::search_gateway(opts))
        .await
        .ok()?
        .ok()?;
    let ext_ip = timeout(UPNP_TIMEOUT, gateway.get_external_ip())
        .await
        .ok()?
        .ok()?;
    // Skip private / CGNAT external IPs (100.64.0.0/10, 10.x, 192.168.x, 172.16-31.x)
    if let IpAddr::V4(v4) = ext_ip {
        let o = v4.octets();
        let cgnat = o[0] == 100 && (o[1] & 0b1100_0000) == 64;
        if v4.is_private() || v4.is_loopback() || v4.is_link_local() || cgnat {
            return None;
        }
    }
    let local_addr = SocketAddr::new(IpAddr::V4(local_ip), local_port);
    let lease = lease_secs.clamp(600, 7200);
    timeout(
        UPNP_TIMEOUT,
        gateway.add_port(
            PortMappingProtocol::TCP,
            local_port,
            local_addr,
            lease,
            "CodeDrop Web Share",
        ),
    )
    .await
    .ok()?
    .ok()?;

    let public_url = format!("{scheme}://{ext_ip}:{local_port}");
    Some(PublicTunnel::Upnp {
        public_url,
        gateway,
        external_port: local_port,
    })
}

pub struct TunnelClient {
    local_port: u16,
}

impl Handler for TunnelClient {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        _server_public_key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        Ok(true)
    }

    async fn server_channel_open_forwarded_tcpip(
        &mut self,
        channel: Channel<Msg>,
        _connected_address: &str,
        _connected_port: u32,
        _originator_address: &str,
        _originator_port: u32,
        reply: ChannelOpenHandle,
        _session: &mut client::Session,
    ) -> Result<(), Self::Error> {
        reply.accept().await;
        let port = self.local_port;
        tokio::spawn(async move {
            let Ok(mut local) = TcpStream::connect(("127.0.0.1", port)).await else {
                return;
            };
            let _ = local.set_nodelay(true);
            let mut remote = channel.into_stream();
            let _ = copy_bidirectional_with_sizes(&mut local, &mut remote, BUF_SIZE, BUF_SIZE).await;
        });
        Ok(())
    }
}

fn extract_tunnel_url(text: &str) -> Option<String> {
    for raw in text.split_whitespace() {
        let cleaned = raw.trim_matches(|c: char| {
            matches!(c, '"' | '\'' | '(' | ')' | '[' | ']' | ',' | '.' | ';' | '\r' | '\n')
        });
        if let Some(rest) = cleaned.strip_prefix("https://") {
            let host = rest.split('/').next().unwrap_or("");
            if host.is_empty()
                || host.contains("admin.localhost.run")
                || host.contains("console.serveo.net")
                || host == "localhost.run"
                || host == "serveo.net"
                || host == "pinggy.io"
                || host.ends_with(".pinggy.io")
            {
                continue;
            }
            if host.ends_with(".serveousercontent.com")
                || host.ends_with(".serveo.net")
                || host.ends_with(".lhr.life")
                || host.ends_with(".localhost.run")
                || host.ends_with(".pinggy.link")
            {
                return Some(format!("https://{host}"));
            }
        }
    }
    None
}

async fn authenticate_anon(
    session: &mut client::Handle<TunnelClient>,
    host: &str,
    user: &str,
) -> Result<(), String> {
    if let Ok(Ok(AuthResult::Success)) = timeout(CONNECT_TIMEOUT, session.authenticate_none(user)).await {
        return Ok(());
    }
    if let Ok(Ok(AuthResult::Success)) =
        timeout(CONNECT_TIMEOUT, session.authenticate_password(user, "")).await
    {
        return Ok(());
    }
    if let Ok(Ok(resp)) = timeout(
        CONNECT_TIMEOUT,
        session.authenticate_keyboard_interactive_start(user, None),
    )
    .await
    {
        match resp {
            client::KeyboardInteractiveAuthResponse::Success => return Ok(()),
            client::KeyboardInteractiveAuthResponse::InfoRequest { prompts, .. } => {
                let answers = vec![String::new(); prompts.len()];
                if let Ok(Ok(client::KeyboardInteractiveAuthResponse::Success)) = timeout(
                    CONNECT_TIMEOUT,
                    session.authenticate_keyboard_interactive_respond(answers),
                )
                .await
                {
                    return Ok(());
                }
            }
            client::KeyboardInteractiveAuthResponse::Failure { .. } => {}
        }
    }
    Err(format!("{host}: anonymous auth rejected"))
}

async fn connect_provider(
    host: &str,
    port: u16,
    user: &str,
    remote_port: u32,
    local_port: u16,
) -> Result<PublicTunnel, String> {
    let config = Arc::new(client::Config {
        nodelay: true,
        window_size: 16 * 1024 * 1024,
        maximum_packet_size: 32_768,
        channel_buffer_size: 512,
        keepalive_interval: Some(Duration::from_secs(20)),
        keepalive_max: 3,
        ..Default::default()
    });
    let mut session = timeout(
        CONNECT_TIMEOUT,
        client::connect(config, (host, port), TunnelClient { local_port }),
    )
    .await
    .map_err(|_| format!("{host}: connection timed out"))?
    .map_err(|e| format!("{host}: {e}"))?;

    authenticate_anon(&mut session, host, user).await?;

    timeout(CONNECT_TIMEOUT, session.tcpip_forward("", remote_port))
        .await
        .map_err(|_| format!("{host}: port forward timed out"))?
        .map_err(|e| format!("{host}: port forward failed: {e}"))?;

    let mut channel = timeout(CONNECT_TIMEOUT, session.channel_open_session())
        .await
        .map_err(|_| format!("{host}: session open timed out"))?
        .map_err(|e| format!("{host}: session open failed: {e}"))?;

    let _ = channel.request_shell(false).await;

    let (url_tx, url_rx) = oneshot::channel::<String>();
    let reader_task = tokio::spawn(async move {
        let mut tx = Some(url_tx);
        let mut buf = String::new();
        while let Some(msg) = channel.wait().await {
            match msg {
                ChannelMsg::Data { data } | ChannelMsg::ExtendedData { data, .. } => {
                    let s = String::from_utf8_lossy(&data);
                    if tx.is_some() {
                        buf.push_str(&s);
                        if let Some(found) = extract_tunnel_url(&buf) {
                            if let Some(sender) = tx.take() {
                                let _ = sender.send(found);
                            }
                        }
                    }
                }
                ChannelMsg::Eof | ChannelMsg::Close => break,
                _ => {}
            }
        }
    });

    let public_url = match timeout(URL_TIMEOUT, url_rx).await {
        Ok(Ok(u)) => u,
        _ => {
            reader_task.abort();
            let _ = session
                .disconnect(russh::Disconnect::ByApplication, "", "en")
                .await;
            return Err(format!("{host}: did not assign a public URL"));
        }
    };

    Ok(PublicTunnel::Ssh { public_url, session, reader_task })
}

/// Exposes `local_port` over the public internet: tries direct UPnP first (full ISP speed),
/// then falls back to the tuned SSH HTTPS tunnel (works behind 4G/5G CGNAT).
pub async fn open_public(
    local_ip: Ipv4Addr,
    local_port: u16,
    local_scheme: &str,
    lease_secs: u32,
) -> Result<PublicTunnel, String> {
    if let Some(direct) = try_upnp(local_ip, local_port, local_scheme, lease_secs).await {
        return Ok(direct);
    }
    let mut last_err = String::from("No public tunnel providers available");
    for &(host, port, user, remote_port) in PROVIDERS {
        match connect_provider(host, port, user, remote_port, local_port).await {
            Ok(h) => return Ok(h),
            Err(e) => last_err = e,
        }
    }
    Err(format!("Could not open public internet link ({last_err})"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_serveo_lhr_and_pinggy_urls() {
        let s1 = "Forwarding HTTP traffic from https://abc123.serveousercontent.com\nTip: https://console.serveo.net/settings";
        assert_eq!(
            extract_tunnel_url(s1).as_deref(),
            Some("https://abc123.serveousercontent.com")
        );
        let s2 = "Welcome to https://admin.localhost.run/ your tunnel is https://f34e5377d06288.app.lhr.life tunneled with tls";
        assert_eq!(
            extract_tunnel_url(s2).as_deref(),
            Some("https://f34e5377d06288.app.lhr.life")
        );
        let s3 = "https://rnqab-49-43-249-233.a.free.pinggy.link\nDashboard: https://dashboard.pinggy.io";
        assert_eq!(
            extract_tunnel_url(s3).as_deref(),
            Some("https://rnqab-49-43-249-233.a.free.pinggy.link")
        );
    }

    #[tokio::test]
    #[ignore]
    #[allow(deprecated)]
    async fn live_public_tunnel_end_to_end() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { break };
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut req = [0u8; 2048];
                    let _ = sock.read(&mut req).await;
                    let total = 4 * 1024 * 1024usize;
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
                    );
                    if sock.write_all(hdr.as_bytes()).await.is_err() {
                        return;
                    }
                    let chunk = vec![b'A'; 256 * 1024];
                    for _ in 0..(total / chunk.len()) {
                        if sock.write_all(&chunk).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap();

        for &(host, port, user, remote_port) in PROVIDERS {
            eprintln!("=== Benchmarking {host}:{port} (4 MB via russh) ===");
            match connect_provider(host, port, user, remote_port, local_port).await {
                Ok(tun) => {
                    let url = tun.public_url().to_string();
                    eprintln!("Assigned URL: {url}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let t0 = std::time::Instant::now();
                    match client.get(&url).send().await {
                        Ok(r) => {
                            let st = r.status();
                            let bytes = r.bytes().await.map(|b| b.len()).unwrap_or(0);
                            let dt = t0.elapsed().as_secs_f64();
                            eprintln!(
                                "HTTP {st}: {:.2} MB in {:.2}s = {:.2} MB/s",
                                bytes as f64 / 1048576.0,
                                dt,
                                (bytes as f64 / 1048576.0) / dt
                            );
                        }
                        Err(e) => eprintln!("HTTP fetch failed: {e}"),
                    }
                    tun.stop().await;
                }
                Err(e) => eprintln!("Provider failed: {e}"),
            }
        }
    }
}

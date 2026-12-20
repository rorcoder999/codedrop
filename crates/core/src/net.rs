//! The only module that names iroh types. Everything else imports from here.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use iroh::endpoint::{presets, ConnectionError, WeakConnectionHandle};
use iroh::{Endpoint, RelayMode, RelayUrl, SecretKey, Watcher};

pub use iroh::endpoint::{Connection, RecvStream, SendStream};

pub type PeerId = iroh::EndpointId;
pub type PeerAddr = iroh::EndpointAddr;

pub const ALPN: &[u8] = b"codedrop/1";

/// Application error code used when closing a connection from an unexpected peer.
const UNEXPECTED_PEER: u32 = 1;

/// Why one side closed a connection. Travels as the QUIC close code, so the
/// other side can tell "gone for good" from a lost link worth reconnecting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// Only this connection is over; a new one may follow.
    Lost,
    /// The transfer completed.
    Done,
    Declined,
    Cancelled,
    /// The closing side gave up because of an error.
    Failed,
}

impl End {
    /// 1 is `UNEXPECTED_PEER`.
    fn code(self) -> u32 {
        match self {
            End::Lost => 0,
            End::Done => 2,
            End::Declined => 3,
            End::Cancelled => 4,
            End::Failed => 5,
        }
    }
}

/// Closes `conn` with a reason. Does nothing if it is already closed.
pub fn end(conn: &Connection, why: End) {
    if conn.close_reason().is_none() {
        conn.close(why.code().into(), b"");
    }
}

/// The reason the peer gave for closing `conn` for good, if it did.
pub fn peer_end(conn: &Connection) -> Option<End> {
    let Some(ConnectionError::ApplicationClosed(c)) = conn.close_reason() else { return None };
    [End::Done, End::Declined, End::Cancelled, End::Failed]
        .into_iter()
        .find(|e| c.error_code == e.code().into())
}

/// Longest we wait for one incoming handshake to complete.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayChoice {
    /// iroh's default public relays and default discovery.
    Default,
    /// A specific relay URL, no discovery.
    Custom(String),
    /// No relay, no discovery (tests, same-LAN use).
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathKind {
    Direct,
    Relay,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetError(pub String);

impl std::fmt::Display for NetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for NetError {}

fn ne(e: impl std::fmt::Display) -> NetError {
    NetError(e.to_string())
}

/// A fresh random peer identity (public half of a new secret key).
pub fn random_peer_id() -> PeerId {
    SecretKey::generate().public()
}

pub struct Net {
    endpoint: Endpoint,
    relay: RelayChoice,
    conns: Arc<Mutex<HashMap<PeerId, WeakConnectionHandle>>>,
}

impl Net {
    pub async fn bind(relay: &RelayChoice) -> Result<Net, NetError> {
        let builder = match relay {
            RelayChoice::Default => Endpoint::builder(presets::N0),
            RelayChoice::Custom(url) => {
                let url: RelayUrl = url.parse().map_err(|e| ne(format!("bad relay url: {e}")))?;
                Endpoint::builder(presets::Minimal).relay_mode(RelayMode::custom([url]))
            }
            RelayChoice::Disabled => Endpoint::builder(presets::Minimal),
        };
        let endpoint = builder
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await
            .map_err(ne)?;
        Ok(Net {
            endpoint,
            relay: relay.clone(),
            conns: Arc::default(),
        })
    }

    pub fn id(&self) -> PeerId {
        self.endpoint.id()
    }

    /// Our dialable address. Waits until at least one direct address is known;
    /// with a relay configured, also gives the home relay a few seconds to connect.
    pub async fn addr(&self) -> PeerAddr {
        let waited = tokio::time::timeout(Duration::from_secs(5), async {
            if self.relay != RelayChoice::Disabled {
                let _ = tokio::time::timeout(Duration::from_secs(3), self.endpoint.online()).await;
            }
            let mut w = self.endpoint.watch_addr();
            let mut addr = w.get();
            while addr.ip_addrs().next().is_none() {
                match w.updated().await {
                    Ok(a) => addr = a,
                    Err(_) => break,
                }
            }
            addr
        })
        .await;
        // On timeout, return whatever we know right now.
        let mut addr = waited.unwrap_or_else(|_| self.endpoint.addr());
        if self.relay == RelayChoice::Disabled {
            // Make same-machine connections possible: wildcard binds become loopback.
            for s in self.endpoint.bound_sockets() {
                if let IpAddr::V4(ip) = s.ip() {
                    if ip.is_unspecified() {
                        addr = addr.with_ip_addr(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), s.port()));
                    }
                }
            }
        }
        addr
    }

    pub async fn connect(&self, peer: PeerAddr) -> Result<Connection, NetError> {
        let id = peer.id;
        let conn = self.endpoint.connect(peer, ALPN).await.map_err(ne)?;
        self.remember(id, &conn);
        Ok(conn)
    }

    /// Wait for a connection from `expected`. Connections from any other id are
    /// closed (code 1, "unexpected peer") and ignored.
    pub async fn accept_from(&self, expected: PeerId) -> Result<Connection, NetError> {
        // Handshakes run concurrently so one stalled peer cannot block the rest.
        // Dropping the JoinSet on return aborts any still-pending handshakes.
        let mut pending: tokio::task::JoinSet<Option<Connection>> = tokio::task::JoinSet::new();
        loop {
            let finished = tokio::select! {
                incoming = self.endpoint.accept() => {
                    let incoming = incoming.ok_or_else(|| NetError("endpoint closed".into()))?;
                    if let Ok(accepting) = incoming.accept() {
                        pending.spawn(async move {
                            tokio::time::timeout(HANDSHAKE_TIMEOUT, accepting)
                                .await
                                .ok()
                                .and_then(|r| r.ok())
                        });
                    }
                    continue;
                }
                Some(res) = pending.join_next(), if !pending.is_empty() => res,
            };
            let Ok(Some(conn)) = finished else { continue };
            if conn.remote_id() == expected {
                self.remember(expected, &conn);
                return Ok(conn);
            }
            conn.close(UNEXPECTED_PEER.into(), b"unexpected peer");
        }
    }

    /// Wait for a connection from any peer currently in `allowed`. Connections
    /// from any other id are closed (code 1, "unexpected peer") and ignored.
    pub async fn accept_allowed(
        &self,
        allowed: &Arc<Mutex<HashSet<PeerId>>>,
    ) -> Result<(PeerId, Connection), NetError> {
        let mut pending: tokio::task::JoinSet<Option<Connection>> = tokio::task::JoinSet::new();
        loop {
            let finished = tokio::select! {
                incoming = self.endpoint.accept() => {
                    let incoming = incoming.ok_or_else(|| NetError("endpoint closed".into()))?;
                    if let Ok(accepting) = incoming.accept() {
                        pending.spawn(async move {
                            tokio::time::timeout(HANDSHAKE_TIMEOUT, accepting)
                                .await
                                .ok()
                                .and_then(|r| r.ok())
                        });
                    }
                    continue;
                }
                Some(res) = pending.join_next(), if !pending.is_empty() => res,
            };
            let Ok(Some(conn)) = finished else { continue };
            let id = conn.remote_id();
            if allowed.lock().unwrap().contains(&id) {
                self.remember(id, &conn);
                return Ok((id, conn));
            }
            conn.close(UNEXPECTED_PEER.into(), b"unexpected peer");
        }
    }

    /// Wait for a connection from any peer that knows this ephemeral endpoint's
    /// 256-bit address (used by zero-server direct P2P share codes).
    pub async fn accept_any(&self) -> Result<(PeerId, Connection), NetError> {
        let mut pending: tokio::task::JoinSet<Option<Connection>> = tokio::task::JoinSet::new();
        loop {
            let finished = tokio::select! {
                incoming = self.endpoint.accept() => {
                    let incoming = incoming.ok_or_else(|| NetError("endpoint closed".into()))?;
                    if let Ok(accepting) = incoming.accept() {
                        pending.spawn(async move {
                            tokio::time::timeout(HANDSHAKE_TIMEOUT, accepting)
                                .await
                                .ok()
                                .and_then(|r| r.ok())
                        });
                    }
                    continue;
                }
                Some(res) = pending.join_next(), if !pending.is_empty() => res,
            };
            let Ok(Some(conn)) = finished else { continue };
            let id = conn.remote_id();
            self.remember(id, &conn);
            return Ok((id, conn));
        }
    }

    /// Whether the connection to `peer` currently runs over a direct path or a relay.
    pub fn path_kind(&self, peer: PeerId) -> PathKind {
        let conn = self
            .conns
            .lock()
            .unwrap()
            .get(&peer)
            .and_then(|w| w.upgrade());
        let Some(conn) = conn else { return PathKind::Unknown };
        let paths = conn.paths();
        if let Some(p) = paths.iter().find(|p| p.is_selected()) {
            if p.is_ip() {
                return PathKind::Direct;
            }
            if p.is_relay() {
                return PathKind::Relay;
            }
        }
        if paths.iter().any(|p| p.is_ip()) {
            PathKind::Direct
        } else if paths.iter().any(|p| p.is_relay()) {
            PathKind::Relay
        } else {
            PathKind::Unknown
        }
    }

    pub async fn close(&self) {
        self.endpoint.close().await;
    }

    fn remember(&self, id: PeerId, conn: &Connection) {
        self.conns.lock().unwrap().insert(id, conn.weak_handle());
    }
}

/// A `Net` dropped without `close` still closes in the background, so peers
/// hear about it instead of waiting for a timeout.
impl Drop for Net {
    fn drop(&mut self) {
        if self.endpoint.is_closed() {
            return;
        }
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            let endpoint = self.endpoint.clone();
            rt.spawn(async move { endpoint.close().await });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{read_msg, write_msg, Control};

    #[tokio::test(flavor = "multi_thread")]
    async fn loopback_connect_accept_and_path() {
        let a = Net::bind(&RelayChoice::Disabled).await.unwrap();
        let b = Net::bind(&RelayChoice::Disabled).await.unwrap();
        let c = Net::bind(&RelayChoice::Disabled).await.unwrap();
        let a_addr = a.addr().await;
        let b_id = b.id();

        let accept = tokio::spawn(async move {
            let conn = a.accept_from(b_id).await.unwrap();
            let (mut tx, mut rx) = conn.accept_bi().await.unwrap();
            let got: Control = read_msg(&mut rx).await.unwrap();
            write_msg(&mut tx, &Control::Accept).await.unwrap();
            tx.finish().unwrap();
            (a, conn, got)
        });

        // A third party dials A first; it must be turned away while A waits for B.
        let c_conn = c.connect(a_addr.clone()).await.unwrap();

        let conn = b.connect(a_addr).await.unwrap();
        let (mut tx, mut rx) = conn.open_bi().await.unwrap();
        write_msg(&mut tx, &Control::Ready).await.unwrap();
        let reply: Control = read_msg(&mut rx).await.unwrap();
        assert_eq!(reply, Control::Accept);

        let (a, _aconn, got) = accept.await.unwrap();
        assert_eq!(got, Control::Ready);
        assert_eq!(b.path_kind(a.id()), PathKind::Direct);
        assert_ne!(a.path_kind(b.id()), PathKind::Relay);

        // The impostor was closed with our application code.
        let closed = tokio::time::timeout(Duration::from_secs(5), c_conn.closed())
            .await
            .expect("impostor connection closed");
        assert!(format!("{closed}").contains("unexpected peer"), "{closed}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn impostor_does_not_block_expected_peer() {
        let a = Net::bind(&RelayChoice::Disabled).await.unwrap();
        let b = Net::bind(&RelayChoice::Disabled).await.unwrap();
        let c = Net::bind(&RelayChoice::Disabled).await.unwrap();
        let a_addr = a.addr().await;
        let b_id = b.id();
        // Raw UDP junk toward A must not wedge the accept loop either.
        let junk = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for sa in a_addr.ip_addrs() {
            let _ = junk.send_to(&[0xC0; 64], sa).await;
        }
        let accept = tokio::spawn(async move { a.accept_from(b_id).await.map(|c| (a, c)) });
        let _c_conn = c.connect(a_addr.clone()).await.unwrap();
        let _b_conn = b.connect(a_addr).await.unwrap();
        let res = tokio::time::timeout(Duration::from_secs(5), accept)
            .await
            .expect("expected peer accepted promptly")
            .unwrap();
        assert!(res.is_ok());
    }
}

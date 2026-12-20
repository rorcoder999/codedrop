//! The HTTPS server that makes us visible and receives files.
//!
//! Anyone on the network can talk to it, so nothing is written before the user
//! accepted, and then only what was announced, to the paths `receive::plan`
//! chose, from the address that asked, with the token we gave out.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, BodyDataStream, Bytes};
use axum::extract::rejection::QueryRejection;
use axum::extract::{ConnectInfo, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use axum_server::tls_rustls::RustlsConfig;
use futures_util::StreamExt;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::{oneshot, Semaphore};
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

use super::cert::Identity;
use super::discovery::Devices;
use super::model::{DeviceInfo, LsFile, PrepareUploadRequest};
use super::session::{Announced, Claim, Seat, Upload, SILENT};
use super::{tls_provider, Accepted, IncomingRequest, NearbyConfig, NearbyEvent, NearbyTx, Peer};
use super::{API, STALL};
use crate::paths::sanitize_rel;
use crate::receive::{check_space, flush_into_std, plan, Plan, TransferError};
use crate::send::CHUNK;
use crate::session::{blocking, human};
use crate::wire::{FileEntry, Offer};

/// How long a request waits for the user's answer.
const ANSWER_WAIT: Duration = Duration::from_secs(300);
/// Largest file list, as JSON.
const MAX_LIST: usize = 16 * 1024 * 1024;
/// Largest body of the other JSON requests.
const MAX_SMALL: usize = 64 * 1024;
/// A request's headers, and a JSON body, must be complete within this long.
const READ_WAIT: Duration = Duration::from_secs(30);
/// File lists read into memory at the same time.
const LISTS_AT_ONCE: usize = 4;
/// How long we keep reading from a sender we already refused.
const DRAIN: Duration = Duration::from_secs(3);

struct Server {
    info: DeviceInfo,
    tx: NearbyTx,
    devices: Arc<Devices>,
    seat: Arc<Seat>,
    lists: Semaphore,
    shutdown: CancellationToken,
}

/// The running server. Stops when dropped.
pub struct ServerHandle {
    server: Arc<Server>,
    port: u16,
    http: axum_server::Handle<SocketAddr>,
    task: tokio::task::JoinHandle<()>,
}

impl ServerHandle {
    /// The port really bound.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Who we say we are: what `send_to` needs as `me`.
    pub fn info(&self) -> &DeviceInfo {
        &self.server.info
    }

    /// The devices around us: those that registered here, and whoever else is
    /// added to it.
    pub(super) fn devices(&self) -> &Arc<Devices> {
        &self.server.devices
    }

    /// Stops the server. A running transfer is ended and its parts are
    /// deleted; the port is free when this returns.
    pub async fn stop(mut self) {
        self.shut_down();
        let _ = (&mut self.task).await;
        if let Some(session) = self.server.seat.current() {
            session.closed().await;
        }
    }

    fn shut_down(&self) {
        self.server.shutdown.cancel();
        self.http.shutdown();
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.shut_down();
    }
}

/// Starts serving on `cfg.port`, on every IPv4 address of this device. Must be
/// called inside a tokio runtime. Requests and found devices go to `tx`.
pub fn serve(cfg: &NearbyConfig, identity: &Identity, tx: NearbyTx) -> io::Result<ServerHandle> {
    let tls = RustlsConfig::from_config(Arc::new(tls_config(identity).map_err(io::Error::other)?));
    let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, cfg.port))?;
    let port = listener.local_addr()?.port();
    let server = Arc::new(Server {
        info: cfg.device_info(&identity.fingerprint, port),
        devices: Arc::new(Devices::new(identity.fingerprint.clone(), tx.clone())),
        tx,
        seat: Arc::default(),
        lists: Semaphore::new(LISTS_AT_ONCE),
        shutdown: CancellationToken::new(),
    });
    let routes = Router::new()
        .route("/info", get(info))
        .route("/register", post(register))
        .route("/prepare-upload", post(prepare_upload))
        .route("/upload", post(upload))
        .route("/cancel", post(cancel));
    let app = Router::new()
        .nest(API, routes)
        .with_state(server.clone())
        .into_make_service_with_connect_info::<SocketAddr>();

    let http = axum_server::Handle::new();
    let mut listening = axum_server::from_tcp_rustls(listener, tls)?.handle(http.clone()).http1_only();
    listening.http_builder().http1().header_read_timeout(READ_WAIT);
    let task = tokio::spawn(async move {
        // Accept errors don't end it; only a shutdown does.
        let _ = listening.serve(app).await;
    });
    Ok(ServerHandle { server, port, http, task })
}

fn tls_config(identity: &Identity) -> Result<rustls::ServerConfig, rustls::Error> {
    let mut config = rustls::ServerConfig::builder_with_provider(tls_provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(identity.cert_der.clone())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(identity.key_der.clone())),
        )?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

fn json<T: Serialize>(value: &T) -> Response {
    let body = serde_json::to_vec(value).expect("our JSON types serialise");
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

/// Answers now but goes on reading what is still being sent, for a moment.
/// Closing right away would reset the connection, and the sender could lose
/// the answer.
fn refuse(status: StatusCode, mut rest: BodyDataStream) -> Response {
    let drain = async move {
        let _ = timeout(DRAIN, async { while let Some(Ok(_)) = rest.next().await {} }).await;
        None::<Result<Bytes, Infallible>>
    };
    let empty = futures_util::stream::once(drain).filter_map(std::future::ready);
    (status, Body::from_stream(empty)).into_response()
}

/// Reads a JSON body of at most `limit` bytes.
async fn read_json<T: DeserializeOwned>(body: Body, limit: usize) -> Result<T, Response> {
    let mut body = body.into_data_stream();
    let mut bytes = Vec::new();
    let read = timeout(READ_WAIT, async {
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|_| StatusCode::BAD_REQUEST)?;
            if chunk.len() > limit - bytes.len() {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(())
    });
    match read.await.unwrap_or(Err(StatusCode::REQUEST_TIMEOUT)) {
        Ok(()) => serde_json::from_slice(&bytes)
            .map_err(|_| StatusCode::BAD_REQUEST.into_response()),
        Err(status) => Err(refuse(status, body)),
    }
}

async fn info(State(server): State<Arc<Server>>) -> Response {
    json(&server.info)
}

async fn register(
    State(server): State<Arc<Server>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    body: Body,
) -> Result<Response, Response> {
    let caller: DeviceInfo = read_json(body, MAX_SMALL).await?;
    server.devices.found(Peer::seen(caller, addr.ip()));
    Ok(json(&server.info))
}

/// Asks the user. If the sender hangs up meanwhile, hyper drops this future;
/// that frees the seat, and answering later reports that the sender is gone.
async fn prepare_upload(
    State(server): State<Arc<Server>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    body: Body,
) -> Result<Response, Response> {
    if server.seat.is_taken() {
        return Err(refuse(StatusCode::CONFLICT, body.into_data_stream()));
    }
    let request: PrepareUploadRequest = {
        let _permit = server.lists.acquire().await.expect("never closed");
        read_json(body, MAX_LIST).await?
    };
    if request.files.is_empty() {
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    let files = files_by_key(request.files);
    if files.iter().any(|f| sanitize_rel(&f.file_name).is_err()) {
        return Err(StatusCode::FORBIDDEN.into_response());
    }
    if files.iter().try_fold(0u64, |sum, f| sum.checked_add(f.size)).is_none() {
        return Err(StatusCode::BAD_REQUEST.into_response());
    }
    let offer = Offer {
        files: files.iter().map(|f| FileEntry { path: f.file_name.clone(), size: f.size }).collect(),
        ..Default::default()
    };
    let announced = files
        .iter()
        .map(|f| Announced { id: f.id.clone(), sha256: f.sha256.clone() })
        .collect();

    let Some(claim) = server.seat.claim() else {
        return Err(StatusCode::CONFLICT.into_response());
    };
    let (answer, answered) = oneshot::channel();
    let ip = addr.ip();
    let incoming = IncomingRequest { from: request.info, ip, files, answer };
    // If nobody listens, this drops the request, which declines it.
    let _ = server.tx.send(NearbyEvent::Incoming(incoming));
    match timeout(ANSWER_WAIT, answered).await {
        Ok(Ok(accepted)) => start(&server, claim, ip, offer, announced, accepted).await,
        _ => Err(StatusCode::FORBIDDEN.into_response()),
    }
}

/// The files with the key they were listed under as their id.
fn files_by_key(files: BTreeMap<String, LsFile>) -> Vec<LsFile> {
    files.into_iter().map(|(id, f)| LsFile { id, ..f }).collect()
}

/// Plans where everything goes and opens the session.
async fn start(
    server: &Server,
    claim: Claim,
    ip: IpAddr,
    offer: Offer,
    announced: Vec<Announced>,
    mut accepted: Accepted,
) -> Result<Response, Response> {
    let dest = accepted.dest.clone();
    let planning = blocking(move || -> Result<Plan, TransferError> {
        check_space(&dest, offer.total_size())?;
        Ok(plan(&offer, &dest)?)
    });
    let planned = tokio::select! {
        biased;
        _ = accepted.cancel.cancelled() => Err(TransferError::Cancelled),
        p = planning => p,
    };
    match planned {
        Ok(plan) => {
            accepted.problem = None; // started: from here on the session reports
            let (events, cancel) = (accepted.events.clone(), accepted.cancel.clone());
            let shutdown = server.shutdown.clone();
            Ok(json(&claim.start(ip, announced, plan, events, cancel, shutdown)))
        }
        Err(e) => {
            drop(claim); // before the user hears that it's over
            accepted.problem = Some(match e {
                TransferError::NoSpace { need, have } => {
                    format!("Not enough space: need {}, have {}", human(need), human(have))
                }
                e => e.to_string(),
            });
            Err(StatusCode::FORBIDDEN.into_response())
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadQuery {
    session_id: String,
    file_id: String,
    token: String,
}

async fn upload(
    State(server): State<Arc<Server>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    query: Result<Query<UploadQuery>, QueryRejection>,
    body: Body,
) -> Response {
    let body = body.into_data_stream();
    let Ok(Query(q)) = query else {
        return refuse(StatusCode::BAD_REQUEST, body);
    };
    let upload = server
        .seat
        .session(&q.session_id, addr.ip())
        .and_then(|session| session.begin(&q.file_id, &q.token));
    let Some(upload) = upload else {
        return refuse(StatusCode::FORBIDDEN, body);
    };
    // In its own task: hyper drops this future when the sender hangs up, but
    // the part still has to be deleted and the session told.
    match tokio::spawn(receive_file(upload, body)).await {
        Ok((StatusCode::OK, _)) => StatusCode::OK.into_response(),
        Ok((status, rest)) => refuse(status, rest),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

/// Why a file wasn't saved: the answer to the sender and the text for our user.
type Refusal = (StatusCode, String);

fn unsaved(e: io::Error) -> Refusal {
    (StatusCode::INTERNAL_SERVER_ERROR, format!("couldn't save: {e}"))
}

/// Receives one file into its part and moves it into place, or deletes the
/// part. Returns the answer and what wasn't read of the body.
async fn receive_file(
    mut upload: Upload,
    mut body: BodyDataStream,
) -> (StatusCode, BodyDataStream) {
    let (session, index) = (upload.session.clone(), upload.index);
    // Nearby can't resume: whatever an old part holds is dropped.
    let part = match session.plan.open(index, 0).await {
        Ok((part, ..)) => part,
        Err(e) => {
            let (status, why) = unsaved(e);
            upload.failed(why);
            return (status, body);
        }
    };
    let buffer = upload.size().min(CHUNK as u64) as usize;
    let mut part = BufWriter::with_capacity(buffer, tokio::fs::File::from_std(part));
    let copied = copy(&mut upload, &mut body, &mut part).await;
    let held = flush_into_std(part).await;
    let outcome = blocking(move || {
        let (held, refusal) = match (copied, held) {
            (Ok(()), Ok(held)) => {
                let (path, moved) = session.plan.deliver(index, held);
                return moved.map(|()| path).map_err(unsaved);
            }
            (Ok(()), Err(e)) => (Err(io::ErrorKind::Other.into()), unsaved(e)),
            (Err(refusal), held) => (held, refusal),
        };
        session.plan.discard_open(index, held);
        Err(refusal)
    });
    match outcome.await {
        Ok(path) => {
            upload.finished(path);
            (StatusCode::OK, body)
        }
        Err((status, why)) => {
            upload.failed(why);
            (status, body)
        }
    }
}

/// Copies the body into the part: exactly the announced bytes, or an error.
async fn copy(
    upload: &mut Upload,
    body: &mut BodyDataStream,
    part: &mut BufWriter<tokio::fs::File>,
) -> Result<(), Refusal> {
    let session = upload.session.clone();
    let mut hasher = upload.sha256.is_some().then(Sha256::new);
    loop {
        let chunk = tokio::select! {
            biased;
            _ = session.stop.cancelled() => {
                return Err((StatusCode::FORBIDDEN, "cancelled".into()));
            }
            chunk = timeout(STALL, body.next()) => chunk,
        };
        let chunk = match chunk {
            Ok(Some(Ok(chunk))) => chunk,
            Ok(Some(Err(_))) => {
                return Err((StatusCode::BAD_REQUEST, "the connection was lost".into()));
            }
            Ok(None) => break,
            Err(_) => {
                session.end(SILENT);
                return Err((StatusCode::REQUEST_TIMEOUT, SILENT.into()));
            }
        };
        let n = chunk.len() as u64;
        if n > upload.missing() {
            return Err((StatusCode::BAD_REQUEST, "more data came than announced".into()));
        }
        part.write_all(&chunk).await.map_err(unsaved)?;
        if let Some(h) = &mut hasher {
            h.update(&chunk);
        }
        upload.received(n);
    }
    if upload.missing() > 0 {
        return Err((StatusCode::BAD_REQUEST, "it didn't arrive completely".into()));
    }
    if let (Some(hasher), Some(want)) = (hasher, &upload.sha256) {
        let got: String = hasher.finalize().iter().map(|b| format!("{b:02x}")).collect();
        if !got.eq_ignore_ascii_case(want) {
            return Err((StatusCode::UNPROCESSABLE_ENTITY, "integrity check failed".into()));
        }
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CancelQuery {
    session_id: String,
}

/// Answers once the session's parts are gone.
async fn cancel(
    State(server): State<Arc<Server>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Query(q): Query<CancelQuery>,
) -> StatusCode {
    let Some(session) = server.seat.session(&q.session_id, addr.ip()) else {
        return StatusCode::FORBIDDEN;
    };
    session.end("the sender cancelled");
    session.closed().await;
    StatusCode::OK
}

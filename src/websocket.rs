use std::error::Error;
use std::fmt::{self, Display};
use std::io;
use std::sync::Arc;

use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
#[cfg(feature = "warps")]
use axum::extract::{Multipart, Path, Query};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
#[cfg(feature = "warps")]
use axum::routing::{post, put};
use axum::{Extension, Json, Router};
use futures::sink::SinkExt;
use futures::stream::{SplitSink, StreamExt};
#[cfg(feature = "warps")]
use jiff::Timestamp;
use reliquary_archiver::export::fribbels::{CaptureEvent, OptimizerEvent};
#[cfg(feature = "warps")]
use reliquary_archiver::export::fribbels::{GachaFunds, Material};
#[cfg(feature = "warps")]
use reliquary_archiver::export::tracking;
#[cfg(feature = "metrics")]
use reliquary_archiver::metrics;
#[cfg(feature = "warps")]
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tokio::task::AbortHandle;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{Any, CorsLayer};
#[cfg(feature = "warps")]
use tracing::debug;
use tracing::{error, info, warn};

use crate::accounts::{Captured, SharedManager};
#[cfg(feature = "art")]
use crate::warps::art::{ArtCache, BannerArt, Layer, Manifest, Surface, Weight};
#[cfg(feature = "warps")]
use crate::warps::{
    Pool, csv,
    service::Command::{ImportCsv, ImportSrs, Sync},
    service::{
        AccountJson, BannerJson, FundsJson, GachaStandingJson, PullJson, WarpEvent, WarpService, banner_json, banners_json, gacha_json,
        json_from_pulls, status_json,
    },
    stats::{Correction, Outcome, Place},
    store::{AccountingRow, HeldAccount},
    uigf,
};

/// Why the server could not start
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerError {
    /// Something else listens on the port. Only the GUI reads it, the CLI knows its one port
    #[cfg_attr(not(feature = "gui"), allow(dead_code))]
    PortInUse(u16),
    Other(String),
}

impl Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServerError::PortInUse(_) => {
                f.write_str("Address already in use, please close any other instances of the application or try another address")
            }
            ServerError::Other(e) => f.write_str(e),
        }
    }
}

impl Error for ServerError {}

/// Every error the server answers with is a status code and this body — `{"error": "<message>"}` —
/// never a bare string, so a client parses an error the same way wherever it comes from
fn error(status: StatusCode, message: impl Display) -> axum::response::Response {
    (status, Json(serde_json::json!({ "error": message.to_string() }))).into_response()
}

/// What an address no route answers with, like every other error a JSON body
async fn not_found_handler() -> axum::response::Response {
    error(StatusCode::NOT_FOUND, "the archiver has no route at that address")
}

/// Keeps axum's own rejections — a body that isn't the JSON a route asked for, a path param that
/// isn't a number, a query that won't parse — from answering with a bare string: whatever error
/// body isn't already JSON is wrapped in the `{"error": …}` the API answers with. It sits inside the
/// compression layer, so it reads the body before it's compressed
async fn json_error_bodies(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    let res = next.run(req).await;
    let status = res.status();
    let is_json = res
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|content_type| content_type.to_str().ok())
        .is_some_and(|content_type| content_type.starts_with("application/json"));
    if !status.is_client_error() && !status.is_server_error() || is_json {
        return res;
    }
    let (parts, body) = res.into_parts();
    let bytes = axum::body::to_bytes(body, 1024 * 1024).await.unwrap_or_default();
    let message = String::from_utf8_lossy(&bytes);
    let message = message.trim();
    let message = if message.is_empty() {
        status.canonical_reason().unwrap_or("the request failed")
    } else {
        message
    };
    error(parts.status, message)
}

struct WebSocketServerState {
    manager: SharedManager,
    /// What the capture learns, as whoever runs it hands it on
    captures: broadcast::Sender<Captured>,
    selected_account_rx: watch::Receiver<Option<u32>>,
    /// How many clients are connected
    client_count: watch::Sender<usize>,
    /// When the server started, which the liveness answer's uptime counts from
    started: std::time::Instant,
    /// Who keeps the warp history, when the capture is keeping it. A watch, because the GUI's
    /// server starts before the database has opened: whoever needs it waits for it to be there.
    /// Commands are queued by the service itself, so nothing here holds a lock while it waits
    #[cfg(feature = "warps")]
    warps: watch::Receiver<Option<Arc<WarpService>>>,
}

impl WebSocketServerState {
    /// Who keeps the warp history, once the database has opened: `None` until it has, and when it
    /// failed to open
    #[cfg(feature = "warps")]
    fn warp_service(&self) -> Option<Arc<WarpService>> {
        self.warps.borrow().clone()
    }

    /// Sends the complete state of the account to the client, if there is one to send yet
    ///
    /// Building an account's whole export and serializing it is heavy CPU work, so it happens on a
    /// blocking thread: a client connecting while the capture is reading a packet shouldn't take a
    /// runtime thread away from it.
    async fn send_initial_scan(&self, uid: u32, sender: &mut SplitSink<WebSocket, Message>) -> Result<(), Box<dyn Error>> {
        let manager = self.manager.clone();
        let scan = tokio::task::spawn_blocking(move || {
            let manager = manager.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let export = manager
                .account_exporter(uid)
                .filter(|exporter| exporter.is_initialized())
                .and_then(|exporter| exporter.export())?;
            Some(serde_json::to_string(&OptimizerEvent::InitialScan(&export)))
        })
        .await?;

        match scan {
            Some(Ok(message)) => {
                sender.send(Message::Text(Utf8Bytes::from(message))).await?;
                Ok(())
            }
            Some(Err(e)) => Err(Box::new(e)),
            // Nothing known of this account yet, so there's nothing to bring it up to date with
            None => Ok(()),
        }
    }

    /// Changes the client count by `change` and returns the new count
    fn count_clients(&self, change: isize) -> usize {
        let mut count = 0;
        self.client_count.send_modify(|clients| {
            *clients = clients.saturating_add_signed(change);
            count = *clients;
        });
        counted!(metrics::websocket_clients(count));
        count
    }
}

#[cfg(feature = "gui")]
#[derive(Clone)]
pub enum PortCommand {
    Open(u16),
    Close,
}

/// Serves on `port` for as long as the program runs, sending clients what's sent on `captures`.
/// Browsers may fetch from `cors_origins`, or from any origin when that list is empty
pub async fn start_websocket_server(
    port: u16,
    manager: SharedManager,
    captures: broadcast::Sender<Captured>,
    selected_account_rx: watch::Receiver<Option<u32>>,
    #[cfg(feature = "warps")] warp_service: Option<Arc<WarpService>>,
    cors_origins: Vec<String>,
) -> Result<(), ServerError> {
    let state = Arc::new(WebSocketServerState {
        manager,
        captures,
        selected_account_rx,
        client_count: watch::channel(0).0,
        started: std::time::Instant::now(),
        #[cfg(feature = "warps")]
        warps: watch::channel(warp_service).1,
    });

    serve(port, &state, &cors_origins).await.map(|_| ())
}

/// Serves on the port `commands` asked for last, until it asks to close.
///
/// Returns the ports the server opens (or why it couldn't), and how many clients are connected.
/// A server that runs keeps running when it can't move to another port.
#[cfg(feature = "gui")]
pub fn start_dynamic_websocket_server(
    mut commands: tokio_stream::wrappers::WatchStream<PortCommand>,
    manager: SharedManager,
    captures: broadcast::Sender<Captured>,
    selected_account_rx: watch::Receiver<Option<u32>>,
    #[cfg(feature = "warps")] warps: watch::Receiver<Option<Arc<WarpService>>>,
) -> (
    impl futures::Stream<Item = Result<u16, ServerError>>,
    impl futures::Stream<Item = usize>,
) {
    use tokio_stream::wrappers::WatchStream;

    let (client_count, client_count_rx) = watch::channel(0);
    let (port_tx, port_rx) = watch::channel::<Result<u16, ServerError>>(Ok(0));

    let state = Arc::new(WebSocketServerState {
        manager,
        captures,
        selected_account_rx,
        client_count,
        started: std::time::Instant::now(),
        #[cfg(feature = "warps")]
        warps,
    });

    tokio::spawn(async move {
        let mut running: Option<(u16, AbortHandle)> = None;

        while let Some(command) = commands.next().await {
            match command {
                PortCommand::Close => stop(&mut running),
                PortCommand::Open(port) => match serve(port, &state, &[]).await {
                    Ok(server) => {
                        stop(&mut running);
                        port_tx.send(Ok(server.0)).ok();
                        running = Some(server);
                    }
                    Err(e) => {
                        port_tx.send(Err(e)).ok();
                    }
                },
            }
        }
    });

    // The port channel starts out with a placeholder, only report the ports the server actually runs on
    (WatchStream::from_changes(port_rx), WatchStream::new(client_count_rx))
}

#[cfg(feature = "gui")]
fn stop(running: &mut Option<(u16, AbortHandle)>) {
    if let Some((port, handle)) = running.take() {
        info!("Terminating WebSocket server on 0.0.0.0:{}", port);
        handle.abort();
    }
}

/// Starts serving on `port` (any free one for 0). Returns the port and what stops the server.
async fn serve(port: u16, state: &Arc<WebSocketServerState>, cors_origins: &[String]) -> Result<(u16, AbortHandle), ServerError> {
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));

    let listener = tokio::net::TcpListener::bind(addr).await.map_err(|e| match e.kind() {
        io::ErrorKind::AddrInUse => ServerError::PortInUse(port),
        _ => ServerError::Other(e.to_string()),
    })?;
    let local_addr = listener.local_addr().map_err(|e| ServerError::Other(e.to_string()))?;

    let service = Router::new().route("/", get(liveness_handler));
    // The counted metrics as Prometheus text, while the build counts them
    #[cfg(feature = "metrics")]
    let service = service.route("/metrics", get(metrics_handler));
    // The accounts' endpoints, while the build keeps warp histories
    #[cfg(feature = "warps")]
    let service = service
        .route("/accounts", get(accounts_handler))
        .route("/accounts/{uid}", get(account_handler))
        .route("/accounts/{uid}/export", get(export_handler))
        .route("/accounts/{uid}/inventory", get(inventory_handler))
        .route("/accounts/{uid}/accounting", get(accounting_handler))
        .route("/accounts/{uid}/gacha", get(gacha_handler))
        .route("/accounts/{uid}/gacha/pulls", get(pulls_handler).post(pulls_upload_handler))
        .route("/accounts/{uid}/gacha/corrections", put(corrections_handler))
        .route("/accounts/{uid}/status", get(status_handler))
        .route("/accounts/{uid}/status/sync", post(status_sync_handler))
        .route("/info/banners", get(banners_handler))
        .route("/info/banners/{id}", get(banner_handler));
    // The art's routes, while the build serves hsr-warp-art's files through it
    #[cfg(feature = "art")]
    let service = service
        .route("/info/banners/{id}/art", get(banner_art_handler))
        .route("/info/art/{*file}", get(art_file_handler))
        .route("/info/art/items/{item}", get(item_icon_handler));
    let service = service
        .route("/ws", get(ws_handler))
        .fallback(not_found_handler)
        .layer(Extension(state.clone()))
        .layer(cors_layer(cors_origins))
        // Inside the compression layer, so it reads an error's body before it's compressed, and
        // wraps whatever isn't already JSON — axum's rejections above all — in `{"error": …}`
        .layer(axum::middleware::from_fn(json_error_bodies))
        // Compresses the answers for the clients whose `accept-encoding` accepts gzip or deflate,
        // and leaves the rest alone — including the WebSocket handshake, which has no body to
        // compress, and the answers too small or already compressed to be worth it
        .layer(CompressionLayer::new())
        .into_make_service();

    let task = tokio::spawn(async move {
        info!("Starting WebSocket server on {}", local_addr);
        if let Err(e) = axum::serve(listener, service).await {
            error!("WebSocket server on {} stopped: {}", local_addr, e);
        }
    });

    Ok((local_addr.port(), task.abort_handle()))
}

/// The CORS layer: `cors_origins` are the origins a browser page may fetch from, or any origin
/// when the list is empty. The preflight requests browser pages send first are answered here
fn cors_layer(cors_origins: &[String]) -> CorsLayer {
    let layer = CorsLayer::new().allow_methods(Any).allow_headers(Any);
    if cors_origins.is_empty() {
        return layer.allow_origin(Any);
    }
    let mut allowed: Vec<HeaderValue> = Vec::new();
    for origin in cors_origins {
        match origin.parse() {
            Ok(value) => allowed.push(value),
            Err(e) => warn!(origin = %origin, %e, "that isn't a usable CORS origin, leaving it out"),
        }
    }
    if allowed.is_empty() {
        warn!("no usable CORS origin was configured, no browser page is allowed to fetch");
    }
    layer.allow_origin(allowed)
}

/// What `GET /` answers: that the server is up, which version it is and how long it's been, and
/// which halves this build compiled in, so a client knows which routes can answer
#[derive(Serialize)]
struct LivenessJson {
    /// `"ok"` whenever the server answers — reaching it at all is the liveness
    status: &'static str,
    version: &'static str,
    uptime_seconds: u64,
    features: LivenessFeatures,
}

/// Which halves this build compiled in
#[derive(Serialize)]
struct LivenessFeatures {
    warps: bool,
    art: bool,
    metrics: bool,
    /// The capture the server rides on: this module only exists with it, so it's always true
    stream: bool,
}

/// A liveness answer, as JSON
async fn liveness_handler(Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    Json(LivenessJson {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        uptime_seconds: state.started.elapsed().as_secs(),
        features: LivenessFeatures {
            warps: cfg!(feature = "warps"),
            art: cfg!(feature = "art"),
            metrics: cfg!(feature = "metrics"),
            stream: true,
        },
    })
    .into_response()
}

/// Everything counted so far, in the text format Prometheus scrapes. The route is only there when
/// the `metrics` feature is built in, since without it nothing is counted to serve.
#[cfg(feature = "metrics")]
async fn metrics_handler() -> axum::http::Response<String> {
    axum::http::Response::builder()
        .header(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")
        .body(metrics::render())
        .unwrap()
}

async fn ws_handler(ws: WebSocketUpgrade, Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

/// What the answers say while the archiver isn't keeping a warp history: a recording keeps none,
/// the GUI's server is up before its database has opened, and a database that failed to open never
/// opens one
#[cfg(feature = "warps")]
const NO_WARP_HISTORY: &str = "the archiver isn't keeping a warp history";

/// Why the account's saved holdings couldn't be read: the warp history isn't open, so there's no
/// saved export to read, or the saved export itself can't be read
#[cfg(feature = "warps")]
enum HoldingsError {
    /// The warp history isn't open
    NoHistory,
    /// The saved export couldn't be read
    Unreadable(String),
}

#[cfg(feature = "warps")]
impl HoldingsError {
    /// The status the error deserves: 503 while the history isn't open, 500 when the saved export
    /// can't be read
    fn status(&self) -> StatusCode {
        match self {
            HoldingsError::NoHistory => StatusCode::SERVICE_UNAVAILABLE,
            HoldingsError::Unreadable(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

#[cfg(feature = "warps")]
impl Display for HoldingsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HoldingsError::NoHistory => f.write_str(NO_WARP_HISTORY),
            HoldingsError::Unreadable(err) => f.write_str(err),
        }
    }
}

#[cfg(feature = "warps")]
fn account_of(held: HeldAccount, funds: FundsJson) -> AccountJson {
    AccountJson {
        uid: held.uid,
        level: held.level,
        world_level: held.world_level,
        trailblazer: held.trailblazer_id,
        pulls: held.pulls,
        newest_pull: held.newest_pull,
        funds,
        // Borrowed before the nickname moves out
        last_seen: held.last_seen(),
        last_export: held.last_export,
        nickname: held.nickname,
    }
}

/// The accounts the database holds, each with how much history it has, what it was bought with and
/// how fresh it is: those with pulls first, the newest pull's first, so a client can default to
/// the first
#[cfg(feature = "warps")]
async fn accounts_handler(Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    // Who the database holds, read before any holdings are — reading holdings locks the store
    // itself, and holding the lock here would deadlock on the first account
    let mut held = match service.store.lock().await.held_accounts() {
        Ok(held) => held,
        Err(err) => return error(StatusCode::INTERNAL_SERVER_ERROR, err),
    };
    held.sort_by(|a, b| {
        b.newest_pull
            .cmp(&a.newest_pull)
            .then_with(|| b.last_seen().cmp(&a.last_seen()))
            .then_with(|| a.uid.cmp(&b.uid))
    });
    let mut accounts = Vec::with_capacity(held.len());
    for held in held {
        let funds = match funds_of(&state, held.uid).await {
            Ok(funds) => funds,
            Err(err) => return error(err.status(), err),
        };
        accounts.push(account_of(held, funds));
    }
    Json(accounts).into_response()
}

/// One account: who plays it, what it was bought with and how fresh what the archiver holds of it
/// is. 404 when the database holds nothing of it
#[cfg(feature = "warps")]
async fn account_handler(Path(uid): Path<u32>, Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    let held = match service.store.lock().await.held_accounts() {
        Ok(held) => held.into_iter().find(|held| held.uid == uid),
        Err(err) => return error(StatusCode::INTERNAL_SERVER_ERROR, err),
    };
    let Some(held) = held else {
        return error(StatusCode::NOT_FOUND, "the archiver holds nothing of that account");
    };
    // The holdings are read after the lookup and never under the store's lock — reading them
    // locks the store themselves
    let funds = match funds_of(&state, uid).await {
        Ok(funds) => funds,
        Err(err) => return error(err.status(), err),
    };
    Json(account_of(held, funds)).into_response()
}

/// The account's fribbels export, made on demand: the capture's fresh one while the account is
/// connected and its export is complete, else the one the database saved, which outlives a
/// restart. 404 when neither is there
#[cfg(feature = "warps")]
async fn export_handler(Path(uid): Path<u32>, Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    // Building the export is heavy CPU work, so it happens on a blocking thread, as the
    // websocket's initial scan does
    let manager = state.manager.clone();
    let live = match tokio::task::spawn_blocking(move || {
        let manager = manager.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        manager
            .account_exporter(uid)
            .filter(|exporter| exporter.is_initialized())
            .and_then(|exporter| exporter.export())
    })
    .await
    {
        Ok(export) => export,
        Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    if let Some(export) = live {
        return Json(export).into_response();
    }
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    match service.store.lock().await.export_json(uid) {
        Ok(Some(export)) => axum::http::Response::builder()
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(export))
            .expect("that's a valid header")
            .into_response(),
        Ok(None) => error(StatusCode::NOT_FOUND, "the archiver holds no export of that account"),
        Err(err) => error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

/// One stack of the account's material bag, as `GET /accounts/{uid}/inventory` serves it
#[cfg(feature = "warps")]
#[derive(Serialize)]
struct MaterialJson {
    id: u32,
    count: u32,
}

/// What the account holds, as `GET /accounts/{uid}/inventory` serves it: the whole material bag —
/// credit rides in it as one stack among the rest, there's no field of its own for it — and when
/// the bag was last received
#[cfg(feature = "warps")]
#[derive(Serialize)]
struct InventoryJson {
    uid: u32,
    materials: Vec<MaterialJson>,
    /// When the bag was last received; null when nothing records it
    updated: Option<Timestamp>,
}

/// The saved export as far as the gacha endpoints read it: what the account was bought with and
/// what its bag holds. The export's own type isn't deserializable — its `source`, `build` and
/// trailblazer are `&'static str` — so those fields are read back through this
#[cfg(feature = "warps")]
#[derive(Deserialize)]
struct SavedHoldings {
    gacha: GachaFunds,
    materials: Vec<Material>,
}

/// What the account holds, as the capture or the saved export has it: what it was bought with and
/// what its bag holds, and when the bag last arrived
#[cfg(feature = "warps")]
struct Holdings {
    funds: GachaFunds,
    materials: Vec<Material>,
    updated: Option<Timestamp>,
}

/// What the account holds, from the live capture's view while the account is connected and its
/// export is complete, else from the export the database saved, which outlives a restart. None
/// when neither is there; the error when the warp history isn't open or the saved export can't be
/// read back
#[cfg(feature = "warps")]
async fn holdings(state: &WebSocketServerState, uid: u32) -> Result<Option<Holdings>, HoldingsError> {
    // The manager's lock is the one the capture's heavy command reading takes, so the holdings are
    // read on a blocking thread, as the export handler does — only the clone is this handler's work
    let manager = state.manager.clone();
    let live = tokio::task::spawn_blocking(move || {
        let manager = manager.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(exporter) = manager.account_exporter(uid).filter(|exporter| exporter.is_initialized()) else {
            return None;
        };
        Some(Holdings {
            funds: exporter.gacha_funds(),
            materials: exporter.materials().values().cloned().collect(),
            updated: exporter.materials_updated(),
        })
    })
    .await
    .map_err(|e| HoldingsError::Unreadable(e.to_string()))?;
    if let Some(live) = live {
        return Ok(Some(live));
    }
    let Some(service) = state.warp_service() else {
        return Err(HoldingsError::NoHistory);
    };
    let store = service.store.lock().await;
    let Some(saved) = store.export_json(uid).map_err(|e| HoldingsError::Unreadable(e.to_string()))? else {
        return Ok(None);
    };
    let saved: SavedHoldings = serde_json::from_str(&saved).map_err(|e| HoldingsError::Unreadable(e.to_string()))?;
    let updated = store
        .export_state(uid)
        .map_err(|e| HoldingsError::Unreadable(e.to_string()))?
        .and_then(|export_state| export_state.last_export);
    Ok(Some(Holdings {
        funds: saved.gacha,
        materials: saved.materials,
        updated,
    }))
}

/// What the account was bought with, from the live capture's view while the account is connected
/// and its export is complete, else from the export the database saved; zero apiece when the
/// archiver holds neither
#[cfg(feature = "warps")]
async fn funds_of(state: &WebSocketServerState, uid: u32) -> Result<FundsJson, HoldingsError> {
    Ok(match holdings(state, uid).await? {
        Some(holdings) => FundsJson::from_holdings(holdings.funds, &holdings.materials),
        None => FundsJson::default(),
    })
}

/// What a `GET /accounts/{uid}/inventory` request may ask to narrow the bag by
#[cfg(feature = "warps")]
#[derive(Deserialize)]
struct InventoryQuery {
    /// Only the bag's stacks of these item ids, comma separated
    items: Option<String>,
}

/// What `items` asked for: the item ids to keep, or `None` for no narrowing. An empty list, like no
/// list at all, asks for no narrowing; a part that isn't an id is the error's text
#[cfg(feature = "warps")]
fn item_filter(items: Option<&str>) -> Result<Option<Vec<u32>>, String> {
    let Some(items) = items else { return Ok(None) };
    let mut ids = Vec::new();
    for part in items.split(',').map(str::trim) {
        if part.is_empty() {
            continue;
        }
        let id: u32 = part.parse().map_err(|_| format!("'{part}' isn't an item id"))?;
        ids.push(id);
    }
    Ok((!ids.is_empty()).then_some(ids))
}

/// What the account holds: the whole material bag, credit among it as one stack. The live
/// capture's bag while the account is connected and its export is complete, else the one the
/// database saved, which outlives a restart. 404 when neither is there
#[cfg(feature = "warps")]
async fn inventory_handler(
    Path(uid): Path<u32>,
    Query(query): Query<InventoryQuery>,
    Extension(state): Extension<Arc<WebSocketServerState>>,
) -> axum::response::Response {
    let wanted = match item_filter(query.items.as_deref()) {
        Ok(wanted) => wanted,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    match holdings(&state, uid).await {
        Ok(Some(holdings)) => Json(InventoryJson {
            uid,
            materials: holdings
                .materials
                .iter()
                .filter(|material| wanted.as_ref().is_none_or(|ids| ids.contains(&material.id)))
                .map(|material| MaterialJson {
                    id: material.id,
                    count: material.count,
                })
                .collect(),
            updated: holdings.updated,
        })
        .into_response(),
        Ok(None) => error(StatusCode::NOT_FOUND, "the archiver holds no export of that account"),
        Err(err) => error(err.status(), err),
    }
}

/// One line of an account's accounting, as `GET /accounts/{uid}/accounting` serves it: what
/// changed, when, and the change itself as JSON — a pull's gacha_id, num and request_no; a
/// currency's name and balance; a lost relic's or light cone's id; a character's or material's
/// whole self. The time an RFC 3339 time in UTC, as the pulls' are
#[cfg(feature = "warps")]
#[derive(Serialize)]
struct AccountingJson {
    time: String,
    kind: String,
    detail: serde_json::Value,
    /// For a currency line, what moved it: this balance minus the one before it. `null` for the
    /// first line of a currency and for every other kind
    delta: Option<i64>,
}

#[cfg(feature = "warps")]
impl From<&AccountingRow> for AccountingJson {
    fn from(row: &AccountingRow) -> Self {
        Self {
            time: row.time.strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
            kind: row.kind.clone(),
            detail: row.detail.clone(),
            delta: row.delta,
        }
    }
}

/// What a `GET /accounts/{uid}/accounting` request may ask to narrow the record by
#[cfg(feature = "warps")]
#[derive(Deserialize)]
struct AccountingQuery {
    /// Only the changes from this time on, as RFC 3339 or Unix seconds
    since: Option<String>,
    /// Only the changes of this kind: pull, currency, relic, light cone, character or material
    kind: Option<String>,
    /// At most this many, the oldest first
    limit: Option<usize>,
}

/// What `kind` asked for: the kind of change to keep, or nothing for no narrowing. An empty value,
/// like no value at all, asks for every kind; anything else is the error's text
#[cfg(feature = "warps")]
fn kind_filter(kind: Option<&str>) -> Result<Option<String>, String> {
    match kind.map(str::trim) {
        None | Some("") => Ok(None),
        Some(kind) => {
            let kind = kind.to_ascii_lowercase();
            match kind.as_str() {
                "pull" | "currency" | "relic" | "light cone" | "character" | "material" => Ok(Some(kind)),
                _ => Err(format!("'{kind}' isn't pull, currency, relic, light cone, character or material")),
            }
        }
    }
}

/// What `since` asked for: the time to keep the changes from on, as RFC 3339 or Unix seconds, or
/// nothing for no narrowing. Anything else is the error's text
#[cfg(feature = "warps")]
fn since_filter(since: Option<&str>) -> Result<Option<Timestamp>, String> {
    let Some(text) = since else { return Ok(None) };
    let time = text
        .parse::<Timestamp>()
        .ok()
        .or_else(|| Timestamp::from_second(text.parse().ok()?).ok())
        .ok_or_else(|| format!("'{text}' isn't a time, as RFC 3339 or Unix seconds"))?;
    Ok(Some(time))
}

/// The account's accounting: the record of what changed and when — a pull, a currency's balance, a
/// lost relic or light cone, a changed character or material — kept whether `--log-tracking` asked
/// for it or not. The query narrows by time, kind and size; the changes come oldest first, and a
/// currency line's `delta` is what moved its balance, read off the lines around it
#[cfg(feature = "warps")]
async fn accounting_handler(
    Path(uid): Path<u32>,
    Extension(state): Extension<Arc<WebSocketServerState>>,
    Query(query): Query<AccountingQuery>,
) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    let kind = match kind_filter(query.kind.as_deref()) {
        Ok(kind) => kind,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    let since = match since_filter(query.since.as_deref()) {
        Ok(since) => since,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    let store = service.store.clone();
    let rows = match store.lock().await.accounting(uid, since, kind.as_deref(), query.limit) {
        Ok(rows) => rows,
        Err(e) => return error(StatusCode::INTERNAL_SERVER_ERROR, e),
    };
    Json(rows.iter().map(AccountingJson::from).collect::<Vec<_>>()).into_response()
}

/// The account's gacha standing and record, and the resources warps are bought with, as
/// `GET /accounts/{uid}/gacha` serves it — a warp planner's entire need, standing alone
#[cfg(feature = "warps")]
#[derive(Serialize)]
struct GachaJson {
    uid: u32,
    funds: FundsJson,
    #[serde(flatten)]
    standing: GachaStandingJson,
}

/// What a `GET /accounts/{uid}/gacha` request may ask to narrow the pools by
#[cfg(feature = "warps")]
#[derive(Deserialize)]
struct GachaQuery {
    /// Only the warps of these warp types, comma separated
    gacha_type: Option<String>,
}

/// What `gacha_type` asked for: the warp types to keep, or `None` for no narrowing. An empty list,
/// like no list at all, asks for no narrowing; a type the game doesn't number is the error's text
#[cfg(feature = "warps")]
fn gacha_type_filter(gacha_type: Option<&str>) -> Result<Option<Vec<u32>>, String> {
    let Some(gacha_type) = gacha_type else { return Ok(None) };
    let mut types = Vec::new();
    for part in gacha_type.split(',').map(str::trim) {
        if part.is_empty() {
            continue;
        }
        let gacha_type: u32 = part.parse().map_err(|_| format!("'{part}' isn't a warp type"))?;
        if Pool::from_gacha_type(gacha_type).is_none() {
            return Err(format!("{gacha_type} isn't a warp type"));
        }
        types.push(gacha_type);
    }
    Ok((!types.is_empty()).then_some(types))
}

/// How the account's warps stand: each pool's pity, guarantees and record over the whole history,
/// and the resources warps are bought with. `gacha_type` narrows the pools. Unlike `/inventory` it
/// never 404s — an account with no warps on record stands at nothing, which is an answer
#[cfg(feature = "warps")]
async fn gacha_handler(
    Path(uid): Path<u32>,
    Query(query): Query<GachaQuery>,
    Extension(state): Extension<Arc<WebSocketServerState>>,
) -> axum::response::Response {
    let wanted = match gacha_type_filter(query.gacha_type.as_deref()) {
        Ok(wanted) => wanted,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    match gacha_answer(&service, &state, uid).await {
        Ok(mut answer) => {
            // The funds, the unconfirmed count and the request counter are the account's own and
            // stand whole whatever the query narrows
            if let Some(types) = wanted {
                answer.standing.pools.retain(|pool| types.contains(&pool.gacha_type));
            }
            Json(answer).into_response()
        }
        Err(reason) => error(StatusCode::INTERNAL_SERVER_ERROR, reason),
    }
}

/// The account's `/gacha` answer: its standing and the resources warps are bought with, served
/// together so a warp planner's need stands alone
#[cfg(feature = "warps")]
async fn gacha_answer(service: &WarpService, state: &WebSocketServerState, uid: u32) -> Result<GachaJson, String> {
    let standing = {
        let store = service.store.lock().await;
        gacha_json(&store, uid).map_err(|err| err.to_string())?
    };
    // The standing is read and the store's lock released before the holdings are — reading them
    // locks the store themselves
    Ok(GachaJson {
        uid,
        funds: funds_of(state, uid).await.map_err(|err| err.to_string())?,
        standing,
    })
}

/// What a `PUT /accounts/{uid}/gacha/corrections` request says: the correction to pin to the
/// pull in row `anchor` of the pool — or, when every field of it is null, the one to remove from
/// there
#[cfg(feature = "warps")]
#[derive(Deserialize)]
struct CorrectionRequest {
    /// The game's warp type number, as the history numbers it
    gacha_type: u32,
    /// The pull's row, as `/gacha/pulls` serves it; `0` for before the pool's first pull
    anchor: i64,
    /// `"at"` the pull or `"after"` it
    place: PlaceRequest,
    /// The 5 and 4 star counters: at the pull, the pity it came at; after it, the pity so far
    pity5: Option<u32>,
    pity4: Option<u32>,
    /// After the pull: whether the next 5 (4) star is guaranteed to be featured
    guarantee5: Option<bool>,
    guarantee4: Option<bool>,
    /// At a 4 or 5 star: how its 50/50 went
    outcome: Option<OutcomeRequest>,
}

/// Where a correction sits against the pull it's pinned to
#[cfg(feature = "warps")]
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum PlaceRequest {
    /// What the pull itself came at: its pity, and how its 50/50 went
    At,
    /// The counters once the pull was made, which the pulls after it count on from
    After,
}

/// How a 50/50 went, in the words the record serves it
#[cfg(feature = "warps")]
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum OutcomeRequest {
    Won,
    Lost,
    Guaranteed,
}

/// Pins a correction to the record: to the pull in row `anchor` of the pool, or, `0` for anchor,
/// to before the pool's first pull. An all-null correction removes the one there, exactly like
/// the command. The answer is the account's `/gacha` answer, since a correction moves pity around
#[cfg(feature = "warps")]
async fn corrections_handler(
    Path(uid): Path<u32>,
    Extension(state): Extension<Arc<WebSocketServerState>>,
    Json(request): Json<CorrectionRequest>,
) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    let Some(pool) = Pool::from_gacha_type(request.gacha_type) else {
        return error(StatusCode::BAD_REQUEST, format!("{} isn't a warp type", request.gacha_type));
    };
    if request.anchor < 0 {
        return error(
            StatusCode::BAD_REQUEST,
            "a correction is pinned to a pull's row, or 0 for before the pool's first pull",
        );
    }
    let correction = Correction {
        pity5: request.pity5,
        pity4: request.pity4,
        guarantee5: request.guarantee5,
        guarantee4: request.guarantee4,
        outcome: request.outcome.map(|outcome| match outcome {
            OutcomeRequest::Won => Outcome::Won,
            OutcomeRequest::Lost => Outcome::Lost,
            OutcomeRequest::Guaranteed => Outcome::Guaranteed,
        }),
    };
    let place = match request.place {
        PlaceRequest::At => Place::At,
        PlaceRequest::After => Place::After,
    };
    if let Err(e) = service.correct(uid, pool, request.anchor, place, &correction).await {
        return error(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    match gacha_answer(&service, &state, uid).await {
        Ok(answer) => Json(answer).into_response(),
        Err(reason) => error(StatusCode::INTERNAL_SERVER_ERROR, reason),
    }
}

/// Imports a warp history, as a multipart upload: a file named `*.csv` is a warp history CSV, a
/// file named `starrailstation-backup_YYYY-MM-DD.dat` a Star Rail Station backup. The upload is
/// tried and aborted as one: every file part is read and classified before anything is queued, so
/// a body without one or with a file neither import reads imports nothing, and `201` answers only
/// when every file was accepted
#[cfg(feature = "warps")]
async fn pulls_upload_handler(
    Path(uid): Path<u32>,
    Extension(state): Extension<Arc<WebSocketServerState>>,
    mut multipart: Multipart,
) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };

    #[allow(clippy::upper_case_acronyms)]
    enum FileType {
        CSV,
        SRS,
    }
    use FileType::*;

    let mut uploads = vec![];
    loop {
        let field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Err(err) => {
                return error(StatusCode::BAD_REQUEST, format!("error while reading multipart body: {err}"));
            }
            Ok(None) => break,
        };
        let Some(name) = field.file_name() else { continue };
        let t = if name.ends_with(".csv") {
            CSV
        } else if name.starts_with("starrailstation-backup_") && name.ends_with(".dat") {
            SRS
        } else {
            debug!(file = name, "the upload is not a warp history the imports read");
            return error(StatusCode::BAD_REQUEST, ".csv file or starrailstation-backup_YYYY-MM-DD.dat file");
        };
        // The whole file is read into memory — the imports take the file's bytes — and a read
        // that fails is the error's text, not a panic: a connection that breaks mid-upload
        // shouldn't take the server down
        let content = match field.bytes().await {
            Ok(content) => content,
            Err(err) => {
                return error(StatusCode::BAD_REQUEST, format!("error while reading multipart body: {err}"));
            }
        };
        uploads.push((t, content.to_vec()));
    }
    if uploads.is_empty() {
        return error(StatusCode::BAD_REQUEST, ".csv file or starrailstation-backup_YYYY-MM-DD.dat file");
    }
    let files = uploads.len();
    // Every file is one the imports read, so the whole upload is queued as one
    for (t, content) in uploads {
        match t {
            CSV => {
                service.send(ImportCsv { uid, content });
            }
            SRS => {
                service.send(ImportSrs {
                    uid,
                    content,
                    profile: None,
                });
            }
        };
    }
    // The upload is queued, not done: the imports run through the service's command queue, and
    // the answer says how many files it carries
    (
        StatusCode::CREATED,
        Json(serde_json::json!({ "status": "uploading", "files": files })),
    )
        .into_response()
}

/// What a `GET /accounts/{uid}/gacha/pulls` request may ask to narrow the history by
#[cfg(feature = "warps")]
#[derive(Deserialize)]
struct PullQuery {
    /// Only the pulls of this warp type
    gacha_type: Option<u32>,
    /// Only the pulls of this banner
    gacha_id: Option<u32>,
    /// Only the pulls from this time on, as RFC 3339 or Unix seconds
    since: Option<String>,
    /// At most this many, the first in the order `direction` asks for
    limit: Option<usize>,
    /// Only the pulls still waiting for their id (`unconfirmed`), only those the history has
    /// (`confirmed`), only those a correction is pinned to (`corrected`), comma separated in any
    /// order; all by default
    only: Option<String>,
    /// The order the pulls come in: `asc`, oldest first — the default — or `desc`
    direction: Option<String>,
    /// `json`, the default — or `csv`, the record as CSV, or `uigf`, the record as a UIGF archive
    format: Option<String>,
}

/// Which of the provisional and confirmed pulls a history query keeps
#[cfg(feature = "warps")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Confirmation {
    Both,
    Unconfirmed,
    Confirmed,
}

/// What `only` asked for: which confirmation states, and whether only the corrected
#[cfg(feature = "warps")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Only {
    confirmation: Confirmation,
    corrected: bool,
}

/// What `only` asked for: `unconfirmed`, `confirmed` and `corrected`, comma separated in any
/// order. An empty list, like no list at all, asks for both confirmation states and every pull;
/// `corrected` narrows to the pulls a correction is pinned to, and combines with the rest
#[cfg(feature = "warps")]
fn only_filter(only: Option<&str>) -> Result<Only, String> {
    let mut unconfirmed = false;
    let mut confirmed = false;
    let mut corrected = false;
    for part in only.unwrap_or_default().split(',').map(str::trim) {
        match part.to_ascii_lowercase().as_str() {
            "" => {}
            "unconfirmed" => unconfirmed = true,
            "confirmed" => confirmed = true,
            "corrected" => corrected = true,
            other => return Err(format!("'{other}' isn't unconfirmed, confirmed or corrected")),
        }
    }
    Ok(Only {
        confirmation: match (unconfirmed, confirmed) {
            (true, true) | (false, false) => Confirmation::Both,
            (true, false) => Confirmation::Unconfirmed,
            (false, true) => Confirmation::Confirmed,
        },
        corrected,
    })
}

/// The order the pulls come in, as `direction` asks for it: `asc`, oldest first — the order the
/// pulls were made in — or `desc`, newest first
#[cfg(feature = "warps")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Asc,
    Desc,
}

/// What `direction` asked for: `asc` or `desc`, or nothing and the empty string for the default,
/// `asc`. Anything else is the error's text
#[cfg(feature = "warps")]
fn direction_filter(direction: Option<&str>) -> Result<Direction, String> {
    match direction.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
        None | Some("") | Some("asc") => Ok(Direction::Asc),
        Some("desc") => Ok(Direction::Desc),
        Some(other) => Err(format!("'{other}' isn't asc or desc")),
    }
}

/// The records the query keeps: of its pool, banner and time, and of those only the unconfirmed,
/// confirmed or corrected as `only` asks — in the order `direction` asks for, the first `limit` of
/// those. `Err` for a `since` that isn't a time, an `only` that isn't one of those, or a
/// `direction` that isn't `asc` or `desc`. The outcomes and the pity are worked out over the whole
/// history before this, so what a pull turned out to be doesn't change with what's asked for
#[cfg(feature = "warps")]
fn narrowed(records: Vec<PullJson>, query: &PullQuery) -> Result<Vec<PullJson>, String> {
    let only = only_filter(query.only.as_deref())?;
    let direction = direction_filter(query.direction.as_deref())?;
    let since = match query.since.as_deref() {
        Some(text) => {
            let time = text
                .parse::<Timestamp>()
                .ok()
                .or_else(|| Timestamp::from_second(text.parse().ok()?).ok())
                .ok_or_else(|| format!("'{text}' isn't a time, as RFC 3339 or Unix seconds"))?;
            // The records' times are written the same way, so they compare in order as strings
            Some(time.strftime("%Y-%m-%dT%H:%M:%SZ").to_string())
        }
        None => None,
    };
    let mut kept: Vec<PullJson> = records
        .into_iter()
        .filter(|record| {
            query.gacha_type.is_none_or(|gacha_type| record.gacha_type == gacha_type)
                && query.gacha_id.is_none_or(|gacha_id| record.gacha_id == gacha_id)
                && since.as_deref().is_none_or(|since| record.time.as_str() >= since)
                && match only.confirmation {
                    Confirmation::Both => true,
                    Confirmation::Unconfirmed => record.id.is_none(),
                    Confirmation::Confirmed => record.id.is_some(),
                }
                && (!only.corrected || record.corrected)
        })
        .collect();
    // The order is asked for, not narrowed: `desc` answers newest first, and `limit` keeps the
    // first N in the order asked for — the oldest N for `asc`, the newest N for `desc`
    if direction == Direction::Desc {
        kept.reverse();
    }
    if let Some(limit) = query.limit {
        kept.drain(limit..);
    }
    Ok(kept)
}

/// What `format` asked for: the record as JSON, as CSV or as a UIGF archive
#[cfg(feature = "warps")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PullFormat {
    Json,
    Csv,
    Uigf,
}

/// What `format` asked for: `json`, `csv` or `uigf`, or nothing and the empty string for the
/// default, `json`. Anything else is the error's text
#[cfg(feature = "warps")]
fn format_filter(format: Option<&str>) -> Result<PullFormat, String> {
    match format.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
        None | Some("") | Some("json") => Ok(PullFormat::Json),
        Some("csv") => Ok(PullFormat::Csv),
        Some("uigf") => Ok(PullFormat::Uigf),
        Some(other) => Err(format!("'{other}' isn't json, csv or uigf")),
    }
}

/// The account's pulls: pure ids plus the facts only the server can compute — the outcome, the
/// pity, the row and whether a correction is pinned to the pull. The query narrows them by pool,
/// banner, time, size, which are confirmed and which are corrected, `direction` asks for the
/// order, and `format` answers them as JSON, as CSV or as a UIGF archive
#[cfg(feature = "warps")]
async fn pulls_handler(
    Path(uid): Path<u32>,
    Extension(state): Extension<Arc<WebSocketServerState>>,
    Query(query): Query<PullQuery>,
) -> axum::response::Response {
    let format = match format_filter(query.format.as_deref()) {
        Ok(format) => format,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    let store = service.store.clone();
    let mut pulls = match store.lock().await.pulls(uid) {
        Ok(pulls) => pulls,
        Err(e) => {
            return error(StatusCode::INTERNAL_SERVER_ERROR, e);
        }
    };
    let guard = store.lock().await;
    let records = json_from_pulls(&guard, uid, &mut pulls);
    let records = match narrowed(records, &query) {
        Ok(records) => records,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    match format {
        PullFormat::Json => Json(records).into_response(),
        PullFormat::Csv => {
            tracking::pulls_downloaded(uid, records.len());
            axum::http::Response::builder()
                .header(header::CONTENT_TYPE, "text/csv")
                .body(axum::body::Body::from(csv::write_wire(&records)))
                .expect("that's a valid header")
                .into_response()
        }
        PullFormat::Uigf => Json(uigf::write(uid, &records)).into_response(),
    }
}

/// Whether the archiver is keeping the account up to date: the keys it syncs with — where they came
/// from, whether they still work, when the history was last asked and what went wrong when it
/// wasn't, and when it's next looked at — all belonging to the key. An account it has never heard
/// of answers with an empty `key` rather than a 404, like `/gacha`
#[cfg(feature = "warps")]
async fn status_handler(Path(uid): Path<u32>, Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    // What went wrong on the last sync is the service's memory, not the store's
    let last_error = service.last_error(uid).await;
    let store = service.store.lock().await;
    match status_json(&store, uid, Timestamp::now(), last_error.as_ref()) {
        Ok(status) => Json(status).into_response(),
        Err(err) => error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

/// Fetches the history from the game now. The service handles commands one at a time and a sync
/// walks the game's history API pool by pool, so this answers `202` once queued rather than
/// blocking: the outcome is observable in `/status` as `last_sync`, `last_error` and `next_look`
/// move. A sync needs a working authkey — when there isn't one the queued command fails and
/// `last_error` says why
#[cfg(feature = "warps")]
async fn status_sync_handler(Path(uid): Path<u32>, Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    service.send(Sync(uid));
    StatusCode::ACCEPTED.into_response()
}

/// Every banner the database knows, as JSON: what it features and when it ran. The baked list
/// from Star Rail Station and what the capture has seen are both in the database. The query
/// narrows — the filters combine
#[cfg(feature = "warps")]
async fn banners_handler(
    Query(query): Query<BannersQuery>,
    Extension(state): Extension<Arc<WebSocketServerState>>,
) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    let store = service.store.lock().await;
    match banners_json(&store) {
        Ok(banners) => match narrowed_banners(banners, &query, Timestamp::now()) {
            Ok(banners) => Json(banners).into_response(),
            Err(reason) => error(StatusCode::BAD_REQUEST, reason),
        },
        Err(err) => error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

/// What a `GET /info/banners` request may ask to narrow the banners by
#[cfg(feature = "warps")]
#[derive(Deserialize)]
struct BannersQuery {
    /// Only the banners of these warp types, comma separated
    gacha_type: Option<String>,
    /// Only the banners running now: begun, and not ended — one that doesn't end counts as
    /// running. Any value asks for it; the value itself says nothing
    active: Option<String>,
    /// Only the banners from this time on, as RFC 3339 or Unix seconds
    since: Option<String>,
    /// Only the banners up to this time, as RFC 3339 or Unix seconds
    until: Option<String>,
    /// Only the banners featuring this item, in rate_up or off
    item: Option<String>,
}

/// The banners the query keeps, each filter combining with the next: the warp types `gacha_type`
/// names, the banners running now when `active` asks, the window `since`/`until` sets — begun
/// before it ends and ended after it begins, or never ending — and the banners `item` features,
/// in `rate_up` or `off`. `Err` for a `gacha_type`/`item` that isn't an id or a `since`/`until`
/// that isn't a time
#[cfg(feature = "warps")]
fn narrowed_banners(banners: Vec<BannerJson>, query: &BannersQuery, now: Timestamp) -> Result<Vec<BannerJson>, String> {
    let wanted = gacha_type_filter(query.gacha_type.as_deref())?;
    let since = time_filter(query.since.as_deref())?;
    let until = time_filter(query.until.as_deref())?;
    let item = match query.item.as_deref().map(str::trim).filter(|item| !item.is_empty()) {
        Some(item) => Some(item.parse().map_err(|_| format!("'{item}' isn't an item id"))?),
        None => None,
    };
    let active = query.active.is_some();
    Ok(banners
        .into_iter()
        .filter(|banner| {
            wanted.as_ref().is_none_or(|types| types.contains(&banner.gacha_type))
                && (!active
                    || (banner.begin.is_some_and(|begin| begin <= now) && banner.end.is_none_or(|end| end >= now)))
                // `since` keeps the banners still running from then on — or never ending; `until`
                // the banners that began by then, or whose beginning isn't known. Together they
                // keep the banners overlapping the window they set
                && since.is_none_or(|since| banner.end.is_none_or(|end| end >= since))
                && until.is_none_or(|until| banner.begin.is_none_or(|begin| begin <= until))
                && item.is_none_or(|item| banner.rate_up.contains(&item) || banner.off.contains(&item))
        })
        .collect())
}

/// A time a query asked for, as RFC 3339 or Unix seconds, or nothing when it didn't ask — the
/// empty string asking for nothing too
#[cfg(feature = "warps")]
fn time_filter(text: Option<&str>) -> Result<Option<Timestamp>, String> {
    let Some(text) = text.map(str::trim).filter(|text| !text.is_empty()) else {
        return Ok(None);
    };
    let time = text
        .parse::<Timestamp>()
        .ok()
        .or_else(|| Timestamp::from_second(text.parse().ok()?).ok())
        .ok_or_else(|| format!("'{text}' isn't a time, as RFC 3339 or Unix seconds"))?;
    Ok(Some(time))
}

/// The banner `id`, or 404 when the database doesn't know it
#[cfg(feature = "warps")]
async fn banner_handler(Path(id): Path<u32>, Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    let store = service.store.lock().await;
    match banner_json(&store, id) {
        Ok(Some(banner)) => Json(banner).into_response(),
        Ok(None) => error(StatusCode::NOT_FOUND, "the database doesn't know that banner"),
        Err(err) => error(StatusCode::INTERNAL_SERVER_ERROR, err),
    }
}

/// Why a banner whose art is filed under no item can't have its art served
#[cfg(feature = "art")]
const NO_ART_ITEM: &str = "that banner features no 5 star the game's data rates, so its art is filed under none";

/// A banner's art, as the manifest lays it out: every layer with its file's address at the art's
/// source, and the panel behind them. The files themselves are hsr-warp-art's own — content-
/// addressed and immutable at the source, where the browser and the CDN cache them from there
#[cfg(feature = "art")]
async fn banner_art_handler(Path(id): Path<u32>, Extension(state): Extension<Arc<WebSocketServerState>>) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    let Some(art) = ArtCache::cache() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "there's no cache folder to keep the art in");
    };
    let art_item = match banner_art_item(&service, id).await {
        Ok(Some(art_item)) => art_item,
        Ok(None) => return error(StatusCode::NOT_FOUND, NO_ART_ITEM),
        Err((status, reason)) => return error(status, reason),
    };
    let (manifest, banner) = match banner_art(art, art_item).await {
        Ok(art) => art,
        Err((status, reason)) => return error(status, reason),
    };
    let mut layers = Vec::with_capacity(banner.layers.len());
    for layer in &banner.layers {
        let url = match art.url(&manifest, &layer.file) {
            Ok(url) => url,
            Err(err) => return error(StatusCode::SERVICE_UNAVAILABLE, err),
        };
        layers.push(LayerArtJson {
            url,
            layer: layer.layer,
            canvas: layer.canvas,
            rect: layer.rect,
            on_screen: layer.on_screen,
            weight: layer.weight,
        });
    }
    Json(BannerArtJson {
        build: manifest.build().to_string(),
        layers,
        surface: banner.surface,
    })
    .into_response()
}

/// What an art request may ask: `?cache=true` gets the file's bytes from the archiver instead of
/// the redirect to them at the art's source
#[cfg(feature = "art")]
#[derive(Deserialize)]
struct ArtQuery {
    /// `true` for the archiver's bytes, `false` — and nothing at all — for the redirect
    cache: Option<String>,
}

/// What `cache` asked for: the archiver's bytes, `true`; the redirect, `false` — and nothing at
/// all, and the empty string, for the default. Anything else is the error's text
#[cfg(feature = "art")]
fn cache_filter(cache: Option<&str>) -> Result<bool, String> {
    match cache.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
        None | Some("") | Some("false") => Ok(false),
        Some("true") => Ok(true),
        Some(other) => Err(format!("'{other}' isn't true or false")),
    }
}

/// The content type an art file's bytes go out as, guessed from its extension — the art files are
/// mostly JPEG XL, and anything else goes out as the bytes it is
#[cfg(feature = "art")]
fn art_content_type(file: &str) -> &'static str {
    let extension = file.rsplit_once('.').map(|(_, extension)| extension).unwrap_or_default();
    match extension.to_ascii_lowercase().as_str() {
        "jxl" => "image/jxl",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "svg" => "image/svg+xml",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
}

/// What an art file is answered with: its address at the art's source, or its bytes
#[cfg(feature = "art")]
#[derive(Debug)]
enum ArtAnswer {
    Redirect(String),
    Bytes(Vec<u8>),
}

/// The answer for the art file `file`: the redirect to its address at the art's source —
/// `{source}/{file}?v={version}` — or, when `cache` asked for it, or the source is a folder with
/// no address to redirect to, the file itself: fetched once from the source and kept under the
/// cache folder ever after, so a kept copy can never be stale
#[cfg(feature = "art")]
async fn art_file(art: &ArtCache, file: &str, cache: bool) -> Result<ArtAnswer, (StatusCode, String)> {
    let manifest = art.manifest().await.map_err(|err| (StatusCode::BAD_GATEWAY, err.to_string()))?;
    match art.url(&manifest, file) {
        // A plain redirect only points; whether the file is there is the source's answer
        Ok(url) if !cache => Ok(ArtAnswer::Redirect(url)),
        _ => art
            .file(&manifest, file)
            .await
            .map(ArtAnswer::Bytes)
            .map_err(|err| (StatusCode::BAD_GATEWAY, err.to_string())),
    }
}

/// An art file's answer as the response: the redirect to its address, or its bytes, the content
/// type guessed from the file's extension
#[cfg(feature = "art")]
fn art_answer(answer: ArtAnswer, file: &str) -> axum::response::Response {
    match answer {
        ArtAnswer::Redirect(url) => match HeaderValue::from_str(&url) {
            Ok(location) => axum::response::Response::builder()
                .status(StatusCode::FOUND)
                .header(header::LOCATION, location)
                .body(axum::body::Body::from(""))
                .expect("a location is a valid header value")
                .into_response(),
            Err(err) => error(
                StatusCode::BAD_GATEWAY,
                format!("the file's address at the art's source isn't usable: {err}"),
            ),
        },
        ArtAnswer::Bytes(bytes) => ([(header::CONTENT_TYPE, art_content_type(file))], bytes).into_response(),
    }
}

/// An art file, by the path the manifest files it under — `characters/1306/avatar.jxl`, say: a
/// redirect to its address at the art's source by default, its bytes when `?cache=true` asks, or
/// when the source is a folder with no address to redirect to
#[cfg(feature = "art")]
async fn art_file_handler(Path(file): Path<String>, Query(query): Query<ArtQuery>) -> axum::response::Response {
    let cache = match cache_filter(query.cache.as_deref()) {
        Ok(cache) => cache,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    // The file is the ask's, not the manifest's: nothing may reach outside the source
    if file.is_empty() || file.starts_with('/') || file.split('/').any(|part| part == "..") {
        return error(StatusCode::BAD_REQUEST, "that isn't a path under the art");
    }
    let Some(art) = ArtCache::cache() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "there's no cache folder to keep the art in");
    };
    match art_file(art, &file, cache).await {
        Ok(answer) => art_answer(answer, &file),
        Err((status, reason)) => error(status, reason),
    }
}

/// An item's icon: a redirect to the icon's address at the art's source, or its bytes when
/// `?cache=true` asks. An item's icon isn't enumerated in any manifest, so this route is the
/// directory that maps an id to a link — and a redirect is transparent to the `<img>` that
/// consumes it. This is what pairs with the `item_id` the JSON history gives each pull
#[cfg(feature = "art")]
async fn item_icon_handler(Path(item): Path<u32>, Query(query): Query<ArtQuery>) -> axum::response::Response {
    let cache = match cache_filter(query.cache.as_deref()) {
        Ok(cache) => cache,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    let Some(art) = ArtCache::cache() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "there's no cache folder to keep the art in");
    };
    let manifest = match art.manifest().await {
        Ok(manifest) => manifest,
        Err(err) => return error(StatusCode::BAD_GATEWAY, err),
    };
    let Some(file) = manifest.item_icon(item) else {
        return error(StatusCode::NOT_FOUND, "the art has no icon for that item");
    };
    let file = file.to_string();
    match art_file(art, &file, cache).await {
        Ok(answer) => art_answer(answer, &file),
        Err((status, reason)) => error(status, reason),
    }
}

/// The item the banner `id`'s art is filed under, from the database: `None` when the banner
/// features no 5 star the game's data rates
#[cfg(feature = "art")]
async fn banner_art_item(service: &Arc<WarpService>, id: u32) -> Result<Option<u32>, (StatusCode, String)> {
    let store = service.store.lock().await;
    match banner_json(&store, id) {
        Ok(Some(banner)) => Ok(banner.art_item),
        Ok(None) => Err((StatusCode::NOT_FOUND, "the database doesn't know that banner".into())),
        Err(err) => Err((StatusCode::INTERNAL_SERVER_ERROR, err.to_string())),
    }
}

/// The manifest's entry for the art filed under `art_item`, and the manifest it's from
#[cfg(feature = "art")]
async fn banner_art(art: &ArtCache, art_item: u32) -> Result<(Arc<Manifest>, BannerArt), (StatusCode, String)> {
    let manifest = art.manifest().await.map_err(|err| (StatusCode::BAD_GATEWAY, err.to_string()))?;
    let banner = manifest
        .banner(art_item)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "the art has none of that banner".to_string()))?
        .clone();
    Ok((manifest, banner))
}

/// A banner's art as [`banner_art_handler`] serves it
#[cfg(feature = "art")]
#[derive(Serialize)]
struct BannerArtJson {
    /// The game build the art is from
    build: String,
    layers: Vec<LayerArtJson>,
    /// What the game puts behind the art, when it's more than the art's own back layer
    surface: Option<Surface>,
}

/// One layer of a banner's art, with its file's address at the art's source: the layer's own
/// placement on the canvas and the figure's weight on it, and nothing that duplicates the address
#[cfg(feature = "art")]
#[derive(Serialize)]
struct LayerArtJson {
    url: String,
    layer: Layer,
    /// The canvas the banner's layers are cut from
    canvas: [f32; 2],
    /// This layer's piece of it: x, y, width, height from the top left
    rect: [f32; 4],
    /// Where the game draws the canvas on its 1920x1080 reference screen
    on_screen: Option<[f32; 4]>,
    weight: Option<Weight>,
}

async fn send_serialized_message<T: Serialize>(sender: &mut SplitSink<WebSocket, Message>, message: T) -> Result<(), Box<dyn Error>> {
    let message = serde_json::to_string(&message)?;
    sender.send(Message::Text(Utf8Bytes::from(message))).await?;

    Ok(())
}

async fn handle_socket(socket: WebSocket, state: Arc<WebSocketServerState>) {
    let client_count = state.count_clients(1);
    info!("New client connected, total clients: {}", client_count);

    let (mut sender, mut receiver) = socket.split();

    let mut captures = state.captures.subscribe();
    // The history's half of the story, from the warp service when the capture is keeping it
    #[cfg(feature = "warps")]
    let mut warps = state.warp_service().map(|service| service.subscribe());
    let mut account_rx = state.selected_account_rx.clone();

    // Sync with GUI's current selection
    let mut selected_uid = *account_rx.borrow();

    // Send initial state if an account is already selected
    if let Some(uid) = selected_uid
        && let Err(e) = state.send_initial_scan(uid, &mut sender).await
    {
        warn!("Failed to send initial state: {}", e);
    }

    // Main loop: filter events by selected account and track GUI selection changes
    loop {
        tokio::select! {
            // Events from manager
            captured = captures.recv() => {
                match captured {
                    Ok(Captured { uid, event, live }) => {
                        // Only the selected account's, and nothing before its initial scan, which has
                        // it all
                        let sent = Some(uid) == selected_uid && (live || matches!(event, CaptureEvent::Initialized(_)));
                        if let Some(message) = OptimizerEvent::project(&event).filter(|_| sent)
                            && let Err(e) = send_serialized_message(&mut sender, message).await
                        {
                            warn!("Failed to send event to client: {}", e);
                            break;
                        }
                    }
                    // The client missed updates, the whole state brings it up to date again
                    Err(RecvError::Lagged(skipped)) => {
                        warn!(skipped, "WebSocket client fell behind, sending the whole state again");
                        if let Some(uid) = selected_uid
                            && let Err(e) = state.send_initial_scan(uid, &mut sender).await
                        {
                            warn!("Failed to send initial state after falling behind: {}", e);
                            break;
                        }
                    }
                    Err(RecvError::Closed) => break,
                }
            }
            // The history's half of the story: live pulls the history confirmed, and corrections
            // landing. Only the selected account's, the way the capture's are
            #[cfg(feature = "warps")]
            warp_event = async {
                match warps.as_mut() {
                    Some(receiver) => receiver.recv().await,
                    // Nothing keeps warps, so no warp events ever come
                    None => std::future::pending().await,
                }
            } => match warp_event {
                Ok(WarpEvent::PullsConfirmed { uid, pulls }) => {
                    if Some(uid) == selected_uid
                        && let Err(e) = send_serialized_message(&mut sender, WarpEvent::PullsConfirmed { uid, pulls }).await
                    {
                        warn!("Failed to send a warp event to client: {}", e);
                        break;
                    }
                }
                // The client missed events; the pulls endpoint brings it up to date again
                Err(RecvError::Lagged(skipped)) => warn!(skipped, "WebSocket client fell behind on the warp events"),
                Err(RecvError::Closed) => break,
            },
            // GUI selection changed
            result = account_rx.changed() => {
                if result.is_err() {
                    break;
                }
                let new_uid = *account_rx.borrow_and_update();
                if new_uid != selected_uid {
                    selected_uid = new_uid;
                    info!("WebSocket switched to account {:?}", selected_uid);

                    // Send initial state for newly selected account
                    if let Some(uid) = selected_uid
                        && let Err(e) = state.send_initial_scan(uid, &mut sender).await
                    {
                        warn!("Failed to send initial state after selection: {}", e);
                        break;
                    }
                }
            }
            // Client messages (for future account selection or keepalive)
            msg = receiver.next() => {
                if msg.is_none() {
                    // Client disconnected
                    info!("WebSocket client disconnected");
                    break;
                }
            }
        }
    }

    let client_count = state.count_clients(-1);
    info!("Client disconnected, total clients: {}", client_count);
}

#[cfg(all(test, feature = "warps"))]
mod tests {
    use super::*;
    use crate::accounts::MultiAccountManager;
    // The item ids the tests seed the bags with
    use crate::warps::item;

    /// One GET of the server's `path`, answering with the response's headers, lowercased, and its
    /// body
    async fn fetch(port: u16, path: &str, accept_encoding: &str) -> (String, Vec<u8>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut request = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n");
        if !accept_encoding.is_empty() {
            request.push_str("Accept-Encoding: ");
            request.push_str(accept_encoding);
            request.push_str("\r\n");
        }
        request.push_str("\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();

        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let head = response
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("the response has no headers");
        let headers = String::from_utf8_lossy(&response[..head]).to_lowercase();
        (headers, response[head + 4..].to_vec())
    }

    /// One PUT of `body` to the server's `path`, answering with the response's headers,
    /// lowercased, and its body
    async fn put(port: u16, path: &str, body: &str) -> (String, Vec<u8>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut request = format!(
            "PUT {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        request.push_str(body);
        stream.write_all(request.as_bytes()).await.unwrap();

        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let head = response
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("the response has no headers");
        let headers = String::from_utf8_lossy(&response[..head]).to_lowercase();
        (headers, response[head + 4..].to_vec())
    }

    /// One POST of the server's `path` without a body, answering with the response's headers,
    /// lowercased, and its body
    async fn post(port: u16, path: &str) -> (String, Vec<u8>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let request = format!("POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();

        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let head = response
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("the response has no headers");
        let headers = String::from_utf8_lossy(&response[..head]).to_lowercase();
        (headers, response[head + 4..].to_vec())
    }

    /// One POST of the server's `path` with a multipart body carrying the files, as
    /// `POST /accounts/{uid}/gacha/pulls` takes its imports
    async fn post_multipart(port: u16, path: &str, files: &[(&str, &[u8])]) -> (String, Vec<u8>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let boundary = "reliquaryArchiverTestBoundary";
        let mut body = Vec::new();
        for (name, file) in files {
            body.extend_from_slice(
                format!(
                    "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{name}\"\r\nContent-Type: text/csv\r\n\r\n"
                )
                .as_bytes(),
            );
            body.extend_from_slice(file);
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let mut request = format!(
            "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: multipart/form-data; boundary={boundary}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(&body);
        stream.write_all(&request).await.unwrap();

        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        let head = response
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("the response has no headers");
        let headers = String::from_utf8_lossy(&response[..head]).to_lowercase();
        (headers, response[head + 4..].to_vec())
    }

    #[tokio::test]
    async fn the_inventory_serves_the_saved_export_s_bag() {
        use reliquary_archiver::export::fribbels::{Export, GachaFunds, Material, Metadata};

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-inventory-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        let export = Export {
            source: "reliquary_archiver",
            build: "test",
            version: 4,
            metadata: Metadata {
                uid: Some(UID),
                trailblazer: Some("Destruction"),
            },
            gacha: GachaFunds {
                stellar_jade: 100,
                oneric_shards: 5,
            },
            // Credit rides in the bag as one stack among the rest, as the export keeps it
            materials: vec![
                Material {
                    id: 102,
                    name: "Pass Ticket".into(),
                    count: 12,
                    expire_time: None,
                },
                Material {
                    id: 1,
                    name: "Credit".into(),
                    count: 5000,
                    expire_time: None,
                },
            ],
            light_cones: vec![],
            relics: vec![],
            characters: vec![],
            recon_relics: vec![],
            trailblazer_id: None,
        };
        service
            .store
            .lock()
            .await
            .save_export(UID, &export, crate::warps::from_second(1_700_000_000))
            .unwrap();

        // No capture is connected, so the saved export is what there is to serve
        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        let (headers, body) = fetch(port, &format!("/accounts/{UID}/inventory"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["uid"], serde_json::json!(UID));
        assert_eq!(
            body["materials"],
            serde_json::json!([
                { "id": 102, "count": 12 },
                { "id": 1, "count": 5000 }
            ])
        );
        assert_eq!(body["updated"], serde_json::json!("2023-11-14T22:13:20Z"));

        // The query narrows the bag to the stacks it asks for, in the bag's own order
        let (headers, body) = fetch(port, &format!("/accounts/{UID}/inventory?items=102"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["materials"], serde_json::json!([ { "id": 102, "count": 12 } ]));

        // A list asks for several; an id the bag doesn't hold simply doesn't appear
        let (headers, body) = fetch(port, &format!("/accounts/{UID}/inventory?items=88888,1,2"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["materials"], serde_json::json!([ { "id": 1, "count": 5000 } ]));

        // A value that isn't ids is the error's text
        let (headers, body) = fetch(port, &format!("/accounts/{UID}/inventory?items=many"), "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!("'many' isn't an item id"));

        // An account no export was saved of serves nothing
        let (headers, _) = fetch(port, &format!("/accounts/{}/inventory", UID + 1), "").await;
        assert!(headers.starts_with("http/1.1 404"), "{headers}");

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_accounts_list_serves_who_has_history_and_how_fresh() {
        use reliquary_archiver::export::fribbels::{AccountInfo, Export, GachaFunds, Material, Metadata};

        use crate::warps::api::HistoryKey;
        use crate::warps::store::KeyOrigin;
        use crate::warps::{Pool, Pull, Sources};

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-accounts-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        let pull = |uid: u32, id: i64, time: i64| Pull {
            id: Some(id),
            uid,
            pool: Pool::Standard,
            gacha_id: 1001,
            item_id: 20000,
            rarity: 3,
            time: crate::warps::from_second(time),
            request_no: None,
            batch_index: 0,
            sources: Sources::API,
            row: None,
        };
        {
            let mut store = service.store.lock().await;
            store
                .merge_history(UID, &[pull(UID, 1700000000000000067, 1000)], Sources::API)
                .unwrap();
            // Another account with a newer pull, and one only a key makes known
            store
                .merge_history(UID + 1, &[pull(UID + 1, 1700000000000000068, 2000)], Sources::API)
                .unwrap();
            store
                .set_authkey(
                    UID + 2,
                    &HistoryKey::for_account(UID + 2, "secret".into()),
                    KeyOrigin::Link,
                    crate::warps::from_second(3000),
                )
                .unwrap();
            // A login makes the account's identity known to the list
            store
                .set_account_info(UID, &AccountInfo {
                    nickname: "Amejonah".into(),
                    level: 65,
                    world_level: 6,
                })
                .unwrap();
            // A capture's Trailblazer id is the account's own, not the export's name
            store.set_trailblazer_id(UID + 1, 8005).unwrap();
            // And a saved export's bag is what the account was bought with
            store
                .save_export(
                    UID,
                    &Export {
                        source: "reliquary_archiver",
                        build: "test",
                        version: 4,
                        metadata: Metadata {
                            uid: Some(UID),
                            trailblazer: Some("Stelle"),
                        },
                        gacha: GachaFunds {
                            stellar_jade: 100,
                            oneric_shards: 5,
                        },
                        materials: vec![
                            Material {
                                id: item::PASS,
                                name: "Pass".into(),
                                count: 7,
                                expire_time: None,
                            },
                            Material {
                                id: item::SPECIAL_PASS,
                                name: "Special Pass".into(),
                                count: 12,
                                expire_time: None,
                            },
                            Material {
                                id: item::UNDYING_STARLIGHT,
                                name: "Undying Starlight".into(),
                                count: 41,
                                expire_time: None,
                            },
                        ],
                        light_cones: vec![],
                        relics: vec![],
                        characters: vec![],
                        recon_relics: vec![],
                        trailblazer_id: None,
                    },
                    crate::warps::from_second(1500),
                )
                .unwrap();
        }

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        let (headers, body) = fetch(port, "/accounts", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        // Those with pulls first, the newest pull's first; the key-known account last
        assert_eq!(
            body.as_array()
                .unwrap()
                .iter()
                .map(|account| account["uid"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [UID as u64 + 1, UID as u64, UID as u64 + 2]
        );
        // The identity fields ride along, null where nothing has said them, and the trailblazer is
        // the capture's character id — the export's name stays out of the wire
        assert_eq!(
            (
                &body[1]["nickname"],
                &body[1]["level"],
                &body[1]["world_level"],
                &body[1]["trailblazer"],
            ),
            (
                &serde_json::json!("Amejonah"),
                &serde_json::json!(65),
                &serde_json::json!(6),
                &serde_json::json!(null),
            )
        );
        assert_eq!(body[0]["trailblazer"], serde_json::json!(8005));
        // The funds are the currencies as they are and the passes and starlight the saved bag
        // holds; an account with no export was bought with nothing the archiver can see
        assert_eq!(
            body[1]["funds"],
            serde_json::json!({
                "stellar_jade": 100,
                "oneric_shards": 5,
                "standard_passes": 7,
                "special_passes": 12,
                "starlight": 41,
            })
        );
        assert_eq!(
            body[0]["funds"],
            serde_json::json!({
                "stellar_jade": 0,
                "oneric_shards": 0,
                "standard_passes": 0,
                "special_passes": 0,
                "starlight": 0,
            })
        );
        // The counts, and the times as RFC 3339 in UTC: the newest pull's account, and the one
        // whose only record is a key
        assert_eq!(
            (
                &body[0]["pulls"],
                &body[0]["newest_pull"],
                &body[0]["last_seen"],
                &body[0]["last_export"],
            ),
            (
                &serde_json::json!(1),
                &serde_json::json!("1970-01-01T00:33:20Z"),
                &serde_json::json!("1970-01-01T00:33:20Z"),
                &serde_json::json!(null),
            )
        );
        assert_eq!(body[2]["last_seen"], serde_json::json!("1970-01-01T00:50:00Z"));
        // The uid is a number
        assert_eq!(body[0]["uid"], serde_json::json!(UID + 1));

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_account_serves_its_profile_and_how_fresh_it_is() {
        use reliquary_archiver::export::fribbels::{AccountInfo, Export, GachaFunds, Material, Metadata};

        use crate::warps::{Pool, Pull, Sources};

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-account-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        {
            let mut store = service.store.lock().await;
            let pull = |id: i64, time: i64| Pull {
                id: Some(id),
                uid: UID,
                pool: Pool::Standard,
                gacha_id: 1001,
                item_id: 20000,
                rarity: 3,
                time: crate::warps::from_second(time),
                request_no: None,
                batch_index: 0,
                sources: Sources::API,
                row: None,
            };
            store
                .merge_history(
                    UID,
                    &[pull(1700000000000000067, 1000), pull(1700000000000000167, 1001)],
                    Sources::API,
                )
                .unwrap();
            store
                .set_account_info(UID, &AccountInfo {
                    nickname: "Trailblazer".into(),
                    level: 60,
                    world_level: 6,
                })
                .unwrap();
            store.set_synced(UID, crate::warps::from_second(2000)).unwrap();
            store.set_trailblazer_id(UID, 8001).unwrap();
            store
                .save_export(
                    UID,
                    &Export {
                        source: "reliquary_archiver",
                        build: "test",
                        version: 4,
                        metadata: Metadata {
                            uid: Some(UID),
                            trailblazer: Some("Stelle"),
                        },
                        gacha: GachaFunds {
                            stellar_jade: 100,
                            oneric_shards: 5,
                        },
                        materials: vec![
                            Material {
                                id: item::SPECIAL_PASS,
                                name: "Special Pass".into(),
                                count: 12,
                                expire_time: None,
                            },
                            Material {
                                id: item::UNDYING_STARLIGHT,
                                name: "Undying Starlight".into(),
                                count: 41,
                                expire_time: None,
                            },
                        ],
                        light_cones: vec![],
                        relics: vec![],
                        characters: vec![],
                        recon_relics: vec![],
                        trailblazer_id: None,
                    },
                    crate::warps::from_second(1500),
                )
                .unwrap();
        }

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        let (headers, body) = fetch(port, &format!("/accounts/{UID}"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["uid"], serde_json::json!(UID));
        assert_eq!(body["nickname"], serde_json::json!("Trailblazer"));
        assert_eq!(body["level"], serde_json::json!(60));
        assert_eq!(body["world_level"], serde_json::json!(6));
        // The trailblazer is the capture's character id, not the export's name
        assert_eq!(body["trailblazer"], serde_json::json!(8001));
        assert_eq!(body["pulls"], serde_json::json!(2));
        assert_eq!(body["newest_pull"], serde_json::json!("1970-01-01T00:16:41Z"));
        assert_eq!(
            body["funds"],
            serde_json::json!({
                "stellar_jade": 100,
                "oneric_shards": 5,
                "standard_passes": 0,
                "special_passes": 12,
                "starlight": 41,
            })
        );
        // The newest time anything was received of it — the sync, newer than the pulls and the
        // export the balance moved after
        assert_eq!(body["last_seen"], serde_json::json!("1970-01-01T00:33:20Z"));
        assert_eq!(body["last_export"], serde_json::json!("1970-01-01T00:25:00Z"));

        // An account the database holds nothing of serves nothing
        let (headers, body) = fetch(port, &format!("/accounts/{}", UID + 3), "").await;
        assert!(headers.starts_with("http/1.1 404"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!("the archiver holds nothing of that account"));

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_endpoints_answer_503_while_no_history_is_open() {
        // A recording keeps no warp history, the GUI's server is up before its database has
        // opened, and a database that failed to open never opens one: until one does, the
        // accounts' endpoints answer 503 rather than serve nothing
        let (warps, warps_rx) = watch::channel(None);
        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: warps_rx,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        for path in [
            "/accounts",
            "/accounts/1",
            "/accounts/1/export",
            "/accounts/1/inventory",
            "/accounts/1/accounting",
            "/accounts/1/gacha",
            "/accounts/1/gacha/pulls",
            "/accounts/1/status",
            "/info/banners",
            "/info/banners/2900",
        ] {
            let (headers, body) = fetch(port, path, "").await;
            assert!(headers.starts_with("http/1.1 503"), "{path}: {headers}");
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"], serde_json::json!(NO_WARP_HISTORY), "{path}");
        }

        // The banner's art route looks up the item its art is filed under in the database, so
        // with no history open it answers 503 before it touches the art at all
        #[cfg(feature = "art")]
        {
            let (headers, body) = fetch(port, "/info/banners/2900/art", "").await;
            assert!(headers.starts_with("http/1.1 503"), "{headers}");
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"], serde_json::json!(NO_WARP_HISTORY));
        }

        // The corrections endpoint takes a PUT, and answers 503 before it reads the body
        let (headers, body) = put(
            port,
            "/accounts/1/gacha/corrections",
            r#"{"gacha_type": 11, "anchor": 0, "place": "after"}"#,
        )
        .await;
        assert!(headers.starts_with("http/1.1 503"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!(NO_WARP_HISTORY));

        // So does the sync, which takes a POST and queues a command rather than reading a body
        let (headers, body) = post(port, "/accounts/1/status/sync").await;
        assert!(headers.starts_with("http/1.1 503"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!(NO_WARP_HISTORY));

        // A history opening later is served by the same addresses: the list starts empty, and an
        // account nothing was saved of still serves nothing
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-no-history-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        warps.send(Some(service.clone())).unwrap();

        let (headers, body) = fetch(port, "/accounts", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap(), serde_json::json!([]));

        let (headers, body) = fetch(port, "/accounts/1/inventory", "").await;
        assert!(headers.starts_with("http/1.1 404"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!("the archiver holds no export of that account"));

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn the_answers_are_compressed_only_for_the_clients_that_accept_them() {
        use crate::accounts::MultiAccountManager;

        // Give the metrics answer something to say, so it's big enough to be worth compressing
        metrics::install();
        ::metrics::counter!("reliquary_packets_total").increment(1);

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(None).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        // A client that accepts gzip gets the answer compressed with it
        let (headers, body) = fetch(port, "/metrics", "gzip").await;
        assert!(headers.contains("content-encoding: gzip"), "{headers}");
        assert!(!String::from_utf8_lossy(&body).contains("reliquary_packets_total"));

        // A client that accepts deflate gets the answer compressed with that instead
        let (headers, body) = fetch(port, "/metrics", "deflate").await;
        assert!(headers.contains("content-encoding: deflate"), "{headers}");
        assert!(!String::from_utf8_lossy(&body).contains("reliquary_packets_total"));

        // A client that accepts neither gets the answer as it is
        let (headers, body) = fetch(port, "/metrics", "").await;
        assert!(!headers.contains("content-encoding"), "{headers}");
        assert!(String::from_utf8_lossy(&body).contains("reliquary_packets_total"));

        stop.abort();
    }

    #[tokio::test]
    async fn the_root_answers_a_liveness_of_which_build_this_is() {
        use crate::accounts::MultiAccountManager;

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(None).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        let (headers, body) = fetch(port, "/", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["status"], serde_json::json!("ok"));
        assert_eq!(body["version"], serde_json::json!(env!("CARGO_PKG_VERSION")));
        assert!(body["uptime_seconds"].as_u64().is_some(), "{body}");
        assert_eq!(body["features"]["warps"], serde_json::json!(cfg!(feature = "warps")));
        assert_eq!(body["features"]["art"], serde_json::json!(cfg!(feature = "art")));
        assert_eq!(body["features"]["metrics"], serde_json::json!(cfg!(feature = "metrics")));
        assert_eq!(body["features"]["stream"], serde_json::json!(true));

        stop.abort();
    }

    #[tokio::test]
    async fn every_error_answers_with_a_json_body_saying_why() {
        use crate::accounts::MultiAccountManager;

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(None).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        // An address no route answers with is a JSON 404, like every other error
        let (headers, body) = fetch(port, "/nothing-here", "").await;
        assert!(headers.starts_with("http/1.1 404"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(body["error"].as_str().is_some_and(|error| error.contains("no route")), "{body}");

        // A path parameter that isn't a number is refused by axum's extractor before the handler
        // runs, and its rejection is wrapped into the same JSON error
        let (headers, body) = fetch(port, "/accounts/not-a-number", "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(body["error"].as_str().is_some(), "{body}");

        // The wrap happens before the compression layer, so a client that accepts gzip gets the
        // JSON error compressed — the body is gzip, not the wrapped text
        let (headers, body) = fetch(port, "/nothing-here", "gzip").await;
        assert!(headers.contains("content-encoding: gzip"), "{headers}");
        assert!(
            body.windows(2).any(|window| window == [0x1f, 0x8b]),
            "the error body isn't compressed: {body:?}"
        );

        stop.abort();
    }

    /// One pull as the history query sees it, for the filter tests
    fn record(gacha_type: u32, gacha_id: u32, time: &str) -> PullJson {
        PullJson {
            id: Some("1700000000000000067".into()),
            uid: 801234567,
            gacha_type,
            gacha_id,
            item_id: 20000,
            time: time.to_string(),
            request_no: None,
            batch_index: 0,
            pity: 1,
            row: Some(1),
            result: None,
            corrected: false,
        }
    }

    #[test]
    fn the_history_query_narrows_by_pool_banner_time_and_size() {
        let records = vec![
            record(11, 2142, "2023-11-14T22:13:20Z"),
            record(12, 3142, "2023-11-14T22:14:20Z"),
            record(11, 2142, "2023-11-14T22:15:20Z"),
            record(11, 2143, "2023-11-14T22:16:20Z"),
        ];
        let query = |gacha_type: Option<u32>, gacha_id: Option<u32>, since: Option<&str>, limit: Option<usize>| PullQuery {
            gacha_type,
            gacha_id,
            since: since.map(str::to_string),
            limit,
            only: None,
            direction: None,
            format: None,
        };
        let times = |records: Vec<PullJson>| records.into_iter().map(|record| record.time).collect::<Vec<_>>();

        // All of them, in the order they were made
        assert_eq!(narrowed(records.clone(), &query(None, None, None, None)).unwrap().len(), 4);
        // One warp type
        let kept = narrowed(records.clone(), &query(Some(11), None, None, None)).unwrap();
        assert_eq!(times(kept), [
            "2023-11-14T22:13:20Z",
            "2023-11-14T22:15:20Z",
            "2023-11-14T22:16:20Z"
        ]);
        // One banner
        let kept = narrowed(records.clone(), &query(None, Some(2142), None, None)).unwrap();
        assert_eq!(times(kept), ["2023-11-14T22:13:20Z", "2023-11-14T22:15:20Z"]);
        // From a time on, as RFC 3339 or as Unix seconds
        let kept = narrowed(records.clone(), &query(None, None, Some("2023-11-14T22:15:20Z".into()), None)).unwrap();
        assert_eq!(times(kept), ["2023-11-14T22:15:20Z", "2023-11-14T22:16:20Z"]);
        assert_eq!(
            narrowed(records.clone(), &query(None, None, Some("1700000000".into()), None))
                .unwrap()
                .len(),
            4
        );
        // The oldest few — the default direction keeps the first N in the order it asks for
        let kept = narrowed(records.clone(), &query(None, None, None, Some(2))).unwrap();
        assert_eq!(times(kept), ["2023-11-14T22:13:20Z", "2023-11-14T22:14:20Z"]);
        // A time that isn't a time is refused
        assert!(narrowed(records.clone(), &query(None, None, Some("yesterday".into()), None)).is_err());

        // The order is asked for: `desc` answers newest first, and the limit keeps the first N in
        // that order — the newest N
        let order = |direction: Option<&str>, limit: Option<usize>| PullQuery {
            direction: direction.map(str::to_string),
            limit,
            ..query(None, None, None, None)
        };
        let kept = narrowed(records.clone(), &order(None, None)).unwrap();
        assert_eq!(times(kept), [
            "2023-11-14T22:13:20Z",
            "2023-11-14T22:14:20Z",
            "2023-11-14T22:15:20Z",
            "2023-11-14T22:16:20Z"
        ]);
        let kept = narrowed(records.clone(), &order(Some("desc"), None)).unwrap();
        assert_eq!(times(kept), [
            "2023-11-14T22:16:20Z",
            "2023-11-14T22:15:20Z",
            "2023-11-14T22:14:20Z",
            "2023-11-14T22:13:20Z"
        ]);
        let kept = narrowed(records.clone(), &order(Some("desc"), Some(2))).unwrap();
        assert_eq!(times(kept), ["2023-11-14T22:16:20Z", "2023-11-14T22:15:20Z"]);
        // A direction that isn't asc or desc is refused
        assert!(narrowed(records, &order(Some("sideways"), None)).is_err());
    }

    #[test]
    fn the_history_query_narrows_by_which_pulls_are_confirmed_and_corrected() {
        let records = vec![
            record(11, 2142, "2023-11-14T22:13:20Z"),
            PullJson {
                id: None,
                ..record(11, 2142, "2023-11-14T22:14:20Z")
            },
            PullJson {
                corrected: true,
                ..record(12, 3142, "2023-11-14T22:15:20Z")
            },
            PullJson {
                id: None,
                corrected: true,
                ..record(12, 3142, "2023-11-14T22:16:20Z")
            },
        ];
        let query = |only: Option<&str>| PullQuery {
            gacha_type: None,
            gacha_id: None,
            since: None,
            limit: None,
            only: only.map(str::to_string),
            direction: None,
            format: None,
        };
        let times = |records: Vec<PullJson>| records.into_iter().map(|record| record.time).collect::<Vec<_>>();

        // Both by default, and when asked for both
        assert_eq!(narrowed(records.clone(), &query(None)).unwrap().len(), 4);
        assert_eq!(narrowed(records.clone(), &query(Some("unconfirmed,confirmed"))).unwrap().len(), 4);
        // Only the ones waiting for their id
        let kept = narrowed(records.clone(), &query(Some("unconfirmed"))).unwrap();
        assert_eq!(times(kept), ["2023-11-14T22:14:20Z", "2023-11-14T22:16:20Z"]);
        // Only the ones the history has
        let kept = narrowed(records.clone(), &query(Some("confirmed"))).unwrap();
        assert_eq!(times(kept), ["2023-11-14T22:13:20Z", "2023-11-14T22:15:20Z"]);
        // Only the ones a correction is pinned to
        let kept = narrowed(records.clone(), &query(Some("corrected"))).unwrap();
        assert_eq!(times(kept), ["2023-11-14T22:15:20Z", "2023-11-14T22:16:20Z"]);
        // The corrected ones combine with the confirmation states
        let kept = narrowed(records.clone(), &query(Some("unconfirmed,corrected"))).unwrap();
        assert_eq!(times(kept), ["2023-11-14T22:16:20Z"]);
        // None of those is refused
        assert!(narrowed(records, &query(Some("maybe"))).is_err());
    }

    #[tokio::test]
    async fn the_gacha_serves_its_standing_and_what_warps_are_bought_with() {
        use reliquary_archiver::export::fribbels::{Export, GachaFunds, Material, Metadata};

        use crate::accounts::MultiAccountManager;

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-gacha-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        let export = Export {
            source: "reliquary_archiver",
            build: "test",
            version: 4,
            metadata: Metadata {
                uid: Some(UID),
                trailblazer: Some("Destruction"),
            },
            gacha: GachaFunds {
                stellar_jade: 1234,
                oneric_shards: 56,
            },
            // The passes and the starlight ride in the bag as stacks among the rest
            materials: vec![
                Material {
                    id: item::SPECIAL_PASS,
                    name: "Pass Ticket".into(),
                    count: 12,
                    expire_time: None,
                },
                Material {
                    id: item::UNDYING_STARLIGHT,
                    name: "Undying Starlight".into(),
                    count: 41,
                    expire_time: None,
                },
            ],
            light_cones: vec![],
            relics: vec![],
            characters: vec![],
            recon_relics: vec![],
            trailblazer_id: None,
        };
        service
            .store
            .lock()
            .await
            .save_export(UID, &export, crate::warps::from_second(1_700_000_000))
            .unwrap();

        // No capture is connected, so the saved export is what there is to serve
        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        let (headers, body) = fetch(port, &format!("/accounts/{UID}/gacha"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["uid"], serde_json::json!(UID));
        // The currencies as they are, and the passes and starlight the saved bag holds as stacks
        assert_eq!(
            body["funds"],
            serde_json::json!({
                "stellar_jade": 1234,
                "oneric_shards": 56,
                "standard_passes": 0,
                "special_passes": 12,
                "starlight": 41,
            })
        );
        // Character, light cone and standard stand whether they've been pulled on or not
        assert_eq!(
            body["pools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|pool| pool["gacha_type"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [11, 12, 1]
        );
        assert_eq!(body["unconfirmed"], serde_json::json!(0));
        assert_eq!(body["request_counter"], serde_json::Value::Null);

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_gacha_carries_the_record_beside_the_standing() {
        use crate::accounts::MultiAccountManager;
        use crate::warps::stats::POOL_START;
        use crate::warps::{Pool, Pull, Sources};

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-gacha-record-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        {
            let mut store = service.store.lock().await;
            store
                .merge_history(
                    UID,
                    &[Pull {
                        id: Some(1_700_000_000_000_000_067),
                        uid: UID,
                        pool: Pool::Character,
                        gacha_id: 2142,
                        item_id: 1006,
                        rarity: 5,
                        time: crate::warps::from_second(1_700_000_000),
                        request_no: None,
                        batch_index: 0,
                        sources: Sources::API,
                        row: None,
                    }],
                    Sources::API,
                )
                .unwrap();
            let row = store.pulls(UID).unwrap()[0].row.unwrap();
            // The user said the counters were adjusted to before the pool's first pull, and how
            // the 5 star's 50/50 went
            store
                .set_correction(UID, Pool::Character, POOL_START, Place::After, &Correction {
                    pity5: Some(30),
                    ..Default::default()
                })
                .unwrap();
            store
                .set_correction(UID, Pool::Character, row, Place::At, &Correction {
                    outcome: Some(Outcome::Won),
                    ..Default::default()
                })
                .unwrap();
        }

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        let (headers, body) = fetch(port, &format!("/accounts/{UID}/gacha"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["uid"], serde_json::json!(UID));
        // Character, light cone and standard stand whether they've been pulled on or not
        assert_eq!(
            body["pools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|pool| pool["gacha_type"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [11, 12, 1]
        );
        // The record rides each pool's standing: the one pull was a 5 star at pity 31, the
        // user's adjusted start counting towards it, and the correction says the 50/50 was won
        let character = &body["pools"][0];
        assert_eq!(character["avg_pity5"], serde_json::json!(31.0));
        assert_eq!(character["won5"], serde_json::json!(1));
        assert_eq!(character["lost5"], serde_json::json!(0));
        assert_eq!(character["won4"], serde_json::json!(0));
        assert_eq!(character["lost4"], serde_json::json!(0));
        assert_eq!(character["avg_pity4"], serde_json::Value::Null);
        assert_eq!(
            character["carried_in"],
            serde_json::json!({ "pity5": 30, "pity4": null, "guarantee5": null, "guarantee4": null, "outcome": null })
        );
        assert_eq!(character["starts_unknown"], serde_json::json!(false));

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_gacha_narrows_its_pools_by_warp_type() {
        use crate::accounts::MultiAccountManager;
        use crate::warps::{Pool, Pull, Sources};

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-gacha-query-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        service
            .store
            .lock()
            .await
            .merge_history(
                UID,
                &[Pull {
                    id: Some(1_700_000_000_000_000_067),
                    uid: UID,
                    pool: Pool::Standard,
                    gacha_id: 1001,
                    item_id: 20000,
                    rarity: 3,
                    time: crate::warps::from_second(1_700_000_000),
                    request_no: None,
                    batch_index: 0,
                    sources: Sources::API,
                    row: None,
                }],
                Sources::API,
            )
            .unwrap();

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();
        let gacha = format!("/accounts/{UID}/gacha");

        // The query narrows the pools, and the account's own funds, unconfirmed count and request
        // counter stand whole whatever it narrows
        let (headers, body) = fetch(port, &format!("{gacha}?gacha_type=1,11"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body["pools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|pool| pool["gacha_type"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [11, 1]
        );
        assert!(body["funds"].is_object());
        assert_eq!(body["unconfirmed"], serde_json::json!(0));
        assert_eq!(body["request_counter"], serde_json::Value::Null);

        // A warp type the game doesn't number, and one that isn't a number, are refused
        let (headers, body) = fetch(port, &format!("{gacha}?gacha_type=99"), "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!("99 isn't a warp type"));
        let (headers, _) = fetch(port, &format!("{gacha}?gacha_type=many"), "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_pulls_answer_as_json_csv_or_uigf_and_in_the_order_asked() {
        use crate::accounts::MultiAccountManager;
        use crate::warps::{Pool, Pull, Sources};

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-pulls-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        {
            let mut store = service.store.lock().await;
            let pull = |id: i64, item_id: u32, time: i64| Pull {
                id: Some(id),
                uid: UID,
                pool: Pool::Character,
                gacha_id: 2142,
                item_id,
                rarity: 3,
                time: crate::warps::from_second(time),
                request_no: None,
                batch_index: 0,
                sources: Sources::API,
                row: None,
            };
            store
                .merge_history(
                    UID,
                    &[
                        pull(1_700_000_000_000_000_067, 20000, 1_700_000_000),
                        pull(1_700_000_000_000_001_067, 20001, 1_700_000_060),
                        pull(1_700_000_000_000_002_067, 20002, 1_700_000_120),
                    ],
                    Sources::API,
                )
                .unwrap();
            // A pull the capture saw and the game's history hasn't confirmed yet: no id, and the
            // JSON and CSV still show it, while the UIGF archive leaves it out
            store
                .record_live(UID, &reliquary_archiver::export::fribbels::Pull {
                    gacha_id: 2142,
                    request_no: None,
                    captured_at: crate::warps::from_second(1_700_000_180),
                    banner: None,
                    items: vec![reliquary_archiver::export::fribbels::PulledItem {
                        item_id: 20003,
                        rarity: Some(3),
                    }],
                })
                .unwrap();
        }

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();
        let pulls = format!("/accounts/{UID}/gacha/pulls");
        let item_ids = |body: &serde_json::Value| {
            body.as_array()
                .unwrap()
                .iter()
                .map(|pull| pull["item_id"].as_u64().unwrap())
                .collect::<Vec<_>>()
        };

        // The JSON, oldest first, by default — the unconfirmed pull among the rest
        let (headers, body) = fetch(port, &pulls, "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(item_ids(&body), [20000, 20001, 20002, 20003]);
        // The order is asked for: `desc` answers newest first, and the limit keeps the first N in
        // that order — the oldest N for the default, the newest N for `desc`
        let (headers, body) = fetch(port, &format!("{pulls}?direction=desc"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(item_ids(&body), [20003, 20002, 20001, 20000]);
        let (headers, body) = fetch(port, &format!("{pulls}?direction=desc&limit=2"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(item_ids(&body), [20003, 20002]);
        let (headers, body) = fetch(port, &format!("{pulls}?limit=2"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(item_ids(&body), [20000, 20001]);

        // The record as CSV: the spec's nine columns, in the order asked for, with the deducible
        // fields off and the nulls empty — the unconfirmed pull's id is empty
        let (headers, body) = fetch(port, &format!("{pulls}?format=csv"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        assert!(headers.contains("content-type: text/csv"), "{headers}");
        let text = String::from_utf8(body).unwrap();
        assert_eq!(text.lines().collect::<Vec<_>>(), [
            "id,uid,gacha_type,gacha_id,item_id,time,request_no,batch_index,result",
            "1700000000000000067,801234567,11,2142,20000,2023-11-14T22:13:20Z,,0,",
            "1700000000000001067,801234567,11,2142,20001,2023-11-14T22:14:20Z,,0,",
            "1700000000000002067,801234567,11,2142,20002,2023-11-14T22:15:20Z,,0,",
            ",801234567,11,2142,20003,2023-11-14T22:16:20Z,,0,",
        ]);
        let (headers, body) = fetch(port, &format!("{pulls}?direction=desc&format=csv&limit=2"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let text = String::from_utf8(body).unwrap();
        assert!(
            text.starts_with("id,uid,gacha_type,gacha_id,item_id,time,request_no,batch_index,result\n,801234567,11,2142,20003,"),
            "{text}"
        );

        // The same records as a UIGF archive: the info says who exported it, the account stands in
        // the hkrpg list declaring UTC, and the list holds the records the schema asks for — the
        // unconfirmed pull has no id, and the schema requires one, so it stays out
        let (headers, body) = fetch(port, &format!("{pulls}?format=uigf"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["info"]["version"], serde_json::json!("v4.2"));
        assert_eq!(body["info"]["export_app"], serde_json::json!("reliquary-archiver"));
        assert_eq!(body["info"]["export_app_version"], serde_json::json!(env!("CARGO_PKG_VERSION")));
        assert!(body["info"]["export_timestamp"].as_i64().is_some(), "{body}");
        assert_eq!(body["hkrpg"][0]["uid"], serde_json::json!(UID.to_string()));
        assert_eq!(body["hkrpg"][0]["timezone"], serde_json::json!(0));
        assert_eq!(
            body["hkrpg"][0]["list"],
            serde_json::json!([
                { "gacha_type": "11", "gacha_id": "2142", "time": "2023-11-14 22:13:20", "item_id": "20000", "id": "1700000000000000067" },
                { "gacha_type": "11", "gacha_id": "2142", "time": "2023-11-14 22:14:20", "item_id": "20001", "id": "1700000000000001067" },
                { "gacha_type": "11", "gacha_id": "2142", "time": "2023-11-14 22:15:20", "item_id": "20002", "id": "1700000000000002067" },
            ])
        );

        // A format that isn't json, csv or uigf, and a direction that isn't asc or desc, are
        // refused
        let (headers, body) = fetch(port, &format!("{pulls}?format=pdf"), "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!("'pdf' isn't json, csv or uigf"));
        let (headers, body) = fetch(port, &format!("{pulls}?direction=sideways"), "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!("'sideways' isn't asc or desc"));

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_accounting_serves_what_changed_and_its_filters() {
        use crate::accounts::MultiAccountManager;

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-accounting-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        {
            let store = service.store.lock().await;
            // A currency that moves, a pull between the moves, and a relic lost after them
            store
                .record_accounting(
                    UID,
                    crate::warps::from_second(1_700_000_000),
                    "currency",
                    &serde_json::json!({"name": "stellar jade", "balance": 4000}),
                )
                .unwrap();
            store
                .record_accounting(
                    UID,
                    crate::warps::from_second(1_700_000_060),
                    "pull",
                    &serde_json::json!({"gacha_id": 2142, "num": 10, "request_no": 12}),
                )
                .unwrap();
            store
                .record_accounting(
                    UID,
                    crate::warps::from_second(1_700_000_120),
                    "currency",
                    &serde_json::json!({"name": "stellar jade", "balance": 2400}),
                )
                .unwrap();
            store
                .record_accounting(
                    UID,
                    crate::warps::from_second(1_700_000_180),
                    "relic",
                    &serde_json::json!({"id": 7}),
                )
                .unwrap();
        }

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();
        let accounting = format!("/accounts/{UID}/accounting");

        // The whole record, oldest first: a currency's delta is read off the lines around it, and
        // nothing else carries one
        let (headers, body) = fetch(port, &accounting, "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body,
            serde_json::json!([
                {
                    "time": "2023-11-14T22:13:20Z",
                    "kind": "currency",
                    "detail": {"name": "stellar jade", "balance": 4000},
                    "delta": null
                },
                {
                    "time": "2023-11-14T22:14:20Z",
                    "kind": "pull",
                    "detail": {"gacha_id": 2142, "num": 10, "request_no": 12},
                    "delta": null
                },
                {
                    "time": "2023-11-14T22:15:20Z",
                    "kind": "currency",
                    "detail": {"name": "stellar jade", "balance": 2400},
                    "delta": -1600
                },
                {
                    "time": "2023-11-14T22:16:20Z",
                    "kind": "relic",
                    "detail": {"id": 7},
                    "delta": null
                }
            ])
        );

        // `kind` keeps one kind, and `since` the changes from that time on — the first currency
        // line `since` keeps still reads its delta off the line `since` left behind
        let (headers, body) = fetch(port, &format!("{accounting}?kind=currency"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body.as_array().unwrap().len(), 2);
        assert_eq!(body[1]["delta"], serde_json::json!(-1600));
        let (headers, body) = fetch(port, &format!("{accounting}?since=1700000060"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body.as_array().unwrap().len(), 3);
        assert_eq!(body[1]["delta"], serde_json::json!(-1600));

        // `limit` keeps the first of those
        let (headers, body) = fetch(port, &format!("{accounting}?limit=2"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body.as_array().unwrap().len(), 2);

        // A kind that isn't one of the six, and a since that isn't a time, are refused
        let (headers, body) = fetch(port, &format!("{accounting}?kind=light-cones"), "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body["error"],
            serde_json::json!("'light-cones' isn't pull, currency, relic, light cone, character or material")
        );
        let (headers, body) = fetch(port, &format!("{accounting}?since=yesterday"), "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body["error"],
            serde_json::json!("'yesterday' isn't a time, as RFC 3339 or Unix seconds")
        );

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_upload_is_queued_whole_or_not_at_all() {
        use crate::accounts::MultiAccountManager;

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-upload-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();
        let pulls = format!("/accounts/{UID}/gacha/pulls");
        let good = "id,uid,gacha_type,gacha_id,item_id,time\n1700000000000000067,801234567,11,2142,1006,2023-11-14T22:13:20Z\n";

        // A good file and one neither import reads: the upload is tried and aborted as one, so
        // nothing is imported
        let (headers, _) = post_multipart(port, &pulls, &[("history.csv", good.as_bytes()), ("notes.txt", b"hello")]).await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        // Nothing was queued: give any command a chance to run, and the store stays empty
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(service.store.lock().await.pulls(UID).unwrap().is_empty());

        // A body without one is refused as well
        let (headers, _) = post_multipart(port, &pulls, &[]).await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");

        // Every file is one the imports read, so the whole upload is queued: the imports run
        // through the service's command queue, and the pulls arrive as it works through it
        let (headers, body) = post_multipart(port, &pulls, &[("history.csv", good.as_bytes())]).await;
        assert!(headers.starts_with("http/1.1 201"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body, serde_json::json!({ "status": "uploading", "files": 1 }));
        let mut kept = vec![];
        for _ in 0..100 {
            kept = service.store.lock().await.pulls(UID).unwrap();
            if !kept.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].id, Some(1_700_000_000_000_000_067));

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_correction_is_kept_and_the_answer_is_the_updated_gacha() {
        use crate::accounts::MultiAccountManager;
        use crate::warps::{Pool, Pull, Sources};

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-corrections-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        let row = {
            let mut store = service.store.lock().await;
            store
                .merge_history(
                    UID,
                    &[Pull {
                        id: Some(1_700_000_000_000_000_067),
                        uid: UID,
                        pool: Pool::Character,
                        gacha_id: 2142,
                        item_id: 1006,
                        rarity: 5,
                        time: crate::warps::from_second(1_700_000_000),
                        request_no: None,
                        batch_index: 0,
                        sources: Sources::API,
                        row: None,
                    }],
                    Sources::API,
                )
                .unwrap();
            store.pulls(UID).unwrap()[0].row.unwrap()
        };

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();
        let corrections = format!("/accounts/{UID}/gacha/corrections");
        let pulls = format!("/accounts/{UID}/gacha/pulls");

        // The counters after the 5 star are said to be 50, and the answer is the updated /gacha
        let body = format!(r#"{{"gacha_type": 11, "anchor": {row}, "place": "after", "pity5": 50}}"#);
        let (headers, body) = put(port, &corrections, &body).await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["uid"], serde_json::json!(UID));
        assert_eq!(body["pools"][0]["pity5"], serde_json::json!(50));

        // The pull's record says a correction is pinned to it; the pull itself was still made at
        // its own pity
        let (_, body) = fetch(port, &pulls, "").await;
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body[0]["corrected"], serde_json::json!(true));
        assert_eq!(body[0]["pity"], serde_json::json!(1));

        // An all-null correction removes it, and the standing counts from the pulls again
        let body = format!(r#"{{"gacha_type": 11, "anchor": {row}, "place": "after"}}"#);
        let (headers, body) = put(port, &corrections, &body).await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["pools"][0]["pity5"], serde_json::json!(0));
        let (_, body) = fetch(port, &pulls, "").await;
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body[0]["corrected"], serde_json::json!(false));

        // A warp type the game doesn't number is refused
        let (headers, _) = put(port, &corrections, r#"{"gacha_type": 99, "anchor": 0, "place": "after"}"#).await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "art")]
    #[tokio::test]
    async fn a_banners_art_is_found_by_the_item_its_history_points_at() {
        use reliquary_archiver::export::database::get_database;
        use reliquary_archiver::export::gacha::Banner;

        use crate::warps::art::Source;
        use crate::warps::store::Store;

        // A 5 star the baked game data rates, wherever this build's data holds it
        let five = (1001..2000).find(|id| get_database().warp_item_rarity(*id) == Some(5)).unwrap();
        let mut store = Store::open_in_memory().unwrap();
        store
            .add_known_banners(&[Banner {
                gacha_id: 2142,
                begin: crate::warps::from_second(1_790_000_000),
                end: None,
                rate_up: vec![five],
            }])
            .unwrap();
        // The art is filed under the banner's 5 star, as the database points at it
        let art_item = banner_json(&store, 2142).unwrap().unwrap().art_item.unwrap();
        assert_eq!(art_item, five);

        // A folder standing in for the art's source, with the manifest keyed by that 5 star
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-art-route-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("index.json"),
            serde_json::json!({
                "game": {"build": "20261029-0524"},
                "banners": {
                    "character": {
                        five.to_string(): {"layers": [{"layer": "avatar", "file": format!("characters/{five}/avatar.jxl")}]}
                    }
                },
                "files": {},
            })
            .to_string(),
        )
        .unwrap();
        let art = ArtCache::new(Source::Folder(dir.clone()), dir.join("cache"));

        let (manifest, banner) = banner_art(&art, art_item).await.expect("the art has the banner");
        assert_eq!(manifest.build(), "20261029-0524");
        assert_eq!(banner.layers[0].file, format!("characters/{five}/avatar.jxl"));
        // The layers are linked to at their source, not served from here: a folder source has
        // files to read, but no URL to link to
        assert!(art.url(&manifest, &banner.layers[0].file).is_err());
        let url_art = ArtCache::new(Source::Url("https://example.com/art".into()), dir.join("cache"));
        // A URL source's files are addressed at it, versioned by the manifest's hash of them —
        // or the build, when it has none
        assert_eq!(
            url_art.url(&manifest, &banner.layers[0].file).unwrap(),
            format!("https://example.com/art/characters/{five}/avatar.jxl?v=20261029-0524")
        );
        // An item no art was made for has none
        let (status, _) = banner_art(&art, art_item + 1).await.unwrap_err();
        assert_eq!(status, StatusCode::NOT_FOUND);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "art")]
    #[tokio::test]
    async fn the_art_file_redirects_by_default_and_serves_its_bytes_when_asked() {
        use crate::warps::art::Source;

        let dir = std::env::temp_dir().join(format!("reliquary-archiver-art-file-test-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("characters/1006")).unwrap();
        let manifest = serde_json::json!({
            "game": {"build": "20261029-0524"},
            "banners": {},
            "art": {"item": {"1506": {"icon": "items/1506/icon.jxl"}}},
            "files": {
                "characters/1006/avatar.jxl": {"sha256": "a".repeat(64)},
            },
        });
        std::fs::write(dir.join("index.json"), manifest.to_string()).unwrap();
        std::fs::write(dir.join("characters/1006/avatar.jxl"), b"the file's own bytes").unwrap();

        // A folder source has files to read but no address to redirect to: it serves the bytes,
        // whether asked or not, and keeps its copy under the cache folder
        let folder = ArtCache::new(Source::Folder(dir.clone()), dir.join("cache"));
        for cache in [false, true] {
            match art_file(&folder, "characters/1006/avatar.jxl", cache)
                .await
                .expect("the folder has the file")
            {
                ArtAnswer::Bytes(bytes) => assert_eq!(bytes, b"the file's own bytes"),
                ArtAnswer::Redirect(url) => panic!("a folder source can't redirect to {url}"),
            }
        }
        assert!(dir.join("cache").join("warp-aaaaaaaaaaaaaaaa-characters-1006-avatar.jxl").is_file());

        // A URL source's files are addressed at it, versioned by the manifest's hash — the
        // redirect is the default, and only points: whether the file is there is the source's
        // answer
        let url_cache = dir.join("url-cache");
        std::fs::create_dir_all(&url_cache).unwrap();
        std::fs::write(url_cache.join("warp-index.json"), manifest.to_string()).unwrap();
        let url = ArtCache::new(Source::Url("https://example.com/art".into()), url_cache.clone());
        match art_file(&url, "characters/1006/avatar.jxl", false).await.unwrap() {
            ArtAnswer::Redirect(url) => {
                assert_eq!(url, "https://example.com/art/characters/1006/avatar.jxl?v=aaaaaaaaaaaaaaaa")
            }
            ArtAnswer::Bytes(bytes) => panic!("the redirect came as {} bytes", bytes.len()),
        }

        // ?cache=true gets the bytes: fetched once and kept, so a kept copy answers without the
        // source — here kept under its version, exactly as the fetch would have kept it
        std::fs::write(url_cache.join("warp-aaaaaaaaaaaaaaaa-characters-1006-avatar.jxl"), b"the kept copy").unwrap();
        match art_file(&url, "characters/1006/avatar.jxl", true).await.unwrap() {
            ArtAnswer::Bytes(bytes) => assert_eq!(bytes, b"the kept copy"),
            ArtAnswer::Redirect(url) => panic!("the cached ask came as a redirect to {url}"),
        }

        // A source that can't give the file, in cache mode, is a 502 — the manifest is there to
        // read, but no copy of the file to fall back on. A folder whose file is missing is such a
        // source, and fails without any network at all
        let missing = dir.join("missing-source");
        std::fs::create_dir_all(&missing).unwrap();
        std::fs::write(missing.join("index.json"), manifest.to_string()).unwrap();
        let missing = ArtCache::new(Source::Folder(missing), dir.join("missing-cache"));
        let (status, _) = art_file(&missing, "characters/1006/avatar.jxl", true).await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_GATEWAY);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "art")]
    #[test]
    fn the_cache_ask_and_the_content_type_read_their_files() {
        // Nothing at all, and the empty string, ask for the redirect; only true asks for the bytes
        assert_eq!(cache_filter(None).unwrap(), false);
        assert_eq!(cache_filter(Some("")).unwrap(), false);
        assert_eq!(cache_filter(Some(" false ")).unwrap(), false);
        assert_eq!(cache_filter(Some("true")).unwrap(), true);
        assert_eq!(cache_filter(Some("TRUE")).unwrap(), true);
        assert_eq!(cache_filter(Some("pdf")).err().unwrap(), "'pdf' isn't true or false");

        // The content type is guessed from the extension, the files being mostly JPEG XL
        assert_eq!(art_content_type("characters/1006/avatar.jxl"), "image/jxl");
        assert_eq!(art_content_type("icon.PNG"), "image/png");
        assert_eq!(art_content_type("icon.jpg"), "image/jpeg");
        assert_eq!(art_content_type("no-extension"), "application/octet-stream");
    }

    /// axum matches the static `items` segment over the `{*file}` catch-all, and the catch-all
    /// captures the file's path under `/info/art` without a leading slash: the item icon's route
    /// keeps its own answer with the file route registered beside it
    #[tokio::test]
    async fn the_item_icon_route_wins_over_the_catch_all_art_route() {
        let router = Router::new()
            .route("/info/art/{*file}", get(|Path(file): Path<String>| async move { file }))
            .route("/info/art/items/{item}", get(|| async { "item" }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move { axum::serve(listener, router.into_make_service()).await.unwrap() });

        let (headers, body) = fetch(port, "/info/art/items/1506", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        assert_eq!(body, b"item");
        let (headers, body) = fetch(port, "/info/art/characters/1006/avatar.jxl", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        assert_eq!(body, b"characters/1006/avatar.jxl");

        task.abort();
    }

    #[tokio::test]
    async fn the_banners_narrow_by_type_window_item_and_active() {
        use reliquary_archiver::export::gacha::Banner;

        use crate::accounts::MultiAccountManager;

        let dir = std::env::temp_dir().join(format!("reliquary-archiver-banners-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        // A character banner running now and never ending, a light cone banner that ended, and a
        // collab character banner that hasn't begun. The baked banners are in the database too,
        // so each answer is checked against the whole list, and the seeded ones checked to be
        // where they should be
        let now = Timestamp::now();
        let at = |seconds: i64| crate::warps::from_second(now.as_second() + seconds);
        {
            let mut store = service.store.lock().await;
            store
                .save_banners(&[
                    Banner {
                        gacha_id: 2900,
                        begin: at(-100_000),
                        end: None,
                        rate_up: vec![1506],
                    },
                    Banner {
                        gacha_id: 3900,
                        begin: at(-1_000_000),
                        end: Some(at(-100_000)),
                        rate_up: vec![12002],
                    },
                    Banner {
                        gacha_id: 5900,
                        begin: at(100_000),
                        end: None,
                        rate_up: vec![1506],
                    },
                ])
                .unwrap();
        }

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();
        let parse = |body: Vec<u8>| -> Vec<serde_json::Value> { serde_json::from_slice(&body).unwrap() };
        let ids =
            |banners: &[serde_json::Value]| -> Vec<u64> { banners.iter().map(|banner| banner["gacha_id"].as_u64().unwrap()).collect() };
        let bound = |time: Timestamp| time.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();

        // Every banner as the database holds it, the seeded ones among them
        let (headers, body) = fetch(port, "/info/banners", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let all = parse(body);
        assert!(ids(&all).contains(&2900), "{:?}", ids(&all));

        // By warp type: exactly the list's banners of those types, the seeded running one among
        // them. Unix seconds here, comma separated
        let (_, body) = fetch(port, "/info/banners?gacha_type=11", "").await;
        let narrowed = parse(body);
        assert!(ids(&narrowed).contains(&2900), "{:?}", ids(&narrowed));
        assert!(narrowed.iter().all(|banner| banner["gacha_type"] == 11), "{narrowed:?}");
        let expected: Vec<u64> = all
            .iter()
            .filter(|banner| banner["gacha_type"] == 11)
            .map(|banner| banner["gacha_id"].as_u64().unwrap())
            .collect();
        assert_eq!(ids(&narrowed), expected);

        // Running now: begun and not ended — the seeded running one among them, the ended and
        // the not-yet-begun ones out
        let (_, body) = fetch(port, "/info/banners?active", "").await;
        let narrowed = parse(body);
        let narrowed_ids = ids(&narrowed);
        assert!(narrowed_ids.contains(&2900), "{narrowed_ids:?}");
        assert!(!narrowed_ids.contains(&3900), "{narrowed_ids:?}");
        assert!(!narrowed_ids.contains(&5900), "{narrowed_ids:?}");
        let now_bound = bound(now);
        assert!(narrowed.iter().all(|banner| {
            banner["begin"].as_str().is_some_and(|begin| begin <= now_bound.as_str())
                && banner["end"].as_str().is_none_or(|end| end >= now_bound.as_str())
        }));

        // From a time on: the ones still running then, or never ending — the seeded never-ending
        // one among them, the ended one out. Up to a time: the ones begun by then, the seeded
        // not-yet-begun one out
        let since = at(-50_000);
        let (_, body) = fetch(port, &format!("/info/banners?since={}", since.as_second()), "").await;
        let narrowed = parse(body);
        let narrowed_ids = ids(&narrowed);
        assert!(narrowed_ids.contains(&5900), "{narrowed_ids:?}");
        assert!(!narrowed_ids.contains(&3900), "{narrowed_ids:?}");
        assert!(
            narrowed
                .iter()
                .all(|banner| banner["end"].is_null() || banner["end"].as_str().unwrap() >= bound(since).as_str())
        );
        let until = at(-50_000);
        let (_, body) = fetch(port, &format!("/info/banners?until={}", until.strftime("%Y-%m-%dT%H:%M:%SZ")), "").await;
        let narrowed = parse(body);
        let narrowed_ids = ids(&narrowed);
        assert!(narrowed_ids.contains(&3900) && narrowed_ids.contains(&2900), "{narrowed_ids:?}");
        assert!(!narrowed_ids.contains(&5900), "{narrowed_ids:?}");
        assert!(
            narrowed
                .iter()
                .all(|banner| banner["begin"].is_null() || banner["begin"].as_str().unwrap() <= bound(until).as_str())
        );

        // Together they keep the banners overlapping the window: the running one overlaps it,
        // the ended one ended before it began, the not-yet-begun one begins after it ends
        let (_, body) = fetch(
            port,
            &format!("/info/banners?since={}&until={}", at(-50_000).as_second(), at(50_000).as_second()),
            "",
        )
        .await;
        let narrowed = parse(body);
        let narrowed_ids = ids(&narrowed);
        assert!(narrowed_ids.contains(&2900), "{narrowed_ids:?}");
        assert!(!narrowed_ids.contains(&3900), "{narrowed_ids:?}");
        assert!(!narrowed_ids.contains(&5900), "{narrowed_ids:?}");

        // Featuring an item, in rate_up or off: the seeded ones featuring it among them, and
        // nothing that doesn't
        let (_, body) = fetch(port, "/info/banners?item=1506", "").await;
        let narrowed = parse(body);
        let narrowed_ids = ids(&narrowed);
        assert!(narrowed_ids.contains(&2900) && narrowed_ids.contains(&5900), "{narrowed_ids:?}");
        assert!(!narrowed_ids.contains(&3900), "{narrowed_ids:?}");
        let want = serde_json::json!(1506);
        assert!(
            narrowed.iter().all(|banner| {
                banner["rate_up"].as_array().unwrap().contains(&want) || banner["off"].as_array().unwrap().contains(&want)
            })
        );

        // What isn't an id or a time is refused
        let (headers, body) = fetch(port, "/info/banners?gacha_type=99", "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!("99 isn't a warp type"));
        let (headers, body) = fetch(port, "/info/banners?item=many", "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], serde_json::json!("'many' isn't an item id"));
        let (headers, body) = fetch(port, "/info/banners?since=yesterday", "").await;
        assert!(headers.starts_with("http/1.1 400"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body["error"],
            serde_json::json!("'yesterday' isn't a time, as RFC 3339 or Unix seconds")
        );

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn the_status_serves_the_sync_machinery_and_a_sync_can_be_asked_for() {
        use crate::accounts::MultiAccountManager;
        use crate::warps::api::HistoryKey;
        use crate::warps::store::KeyOrigin;

        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-status-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );
        let pulled = crate::warps::from_second(Timestamp::now().as_second() - 60);
        {
            let mut store = service.store.lock().await;
            store
                .set_authkey(UID, &HistoryKey::for_region(false, "authkey".into()), KeyOrigin::Capture, pulled)
                .unwrap();
            store.set_synced(UID, pulled).unwrap();
            store
                .record_live(UID, &reliquary_archiver::export::fribbels::Pull {
                    gacha_id: 2142,
                    request_no: Some(1576),
                    captured_at: pulled,
                    banner: None,
                    items: vec![reliquary_archiver::export::fribbels::PulledItem {
                        item_id: 20011,
                        rarity: Some(3),
                    }],
                })
                .unwrap();
        }

        let state = Arc::new(WebSocketServerState {
            manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
            captures: broadcast::channel(16).0,
            selected_account_rx: watch::channel(None).1,
            client_count: watch::channel(0).0,
            started: std::time::Instant::now(),
            warps: watch::channel(Some(service.clone())).1,
        });
        let (port, stop) = serve(0, &state, &[]).await.unwrap();

        let (headers, body) = fetch(port, &format!("/accounts/{UID}/status"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["uid"], serde_json::json!(UID));
        let key = &body["key"]["authkey"];
        assert_eq!(key["origin"], serde_json::json!("capture"));
        assert_eq!(serde_json::from_value::<Timestamp>(key["obtained_at"].clone()).unwrap(), pulled);
        // A minute old, inside its window, and the game hasn't refused it
        assert_eq!(key["valid"], serde_json::json!(true));
        assert_eq!(serde_json::from_value::<Timestamp>(key["last_sync"].clone()).unwrap(), pulled);
        assert_eq!(key["last_error"], serde_json::Value::Null);
        // The live pull is looked for once its hour is published, which is after it was made
        let look: Timestamp = serde_json::from_value(key["next_look"].clone()).unwrap();
        assert!(look > pulled, "{look} is not after the pull it looks for");

        // The game refuses the key: it stays here, marked — not worth asking the history with, and
        // no next look planned, but the sync record stays with it
        service.store.lock().await.refuse_authkey(UID, Timestamp::now()).unwrap();
        let (headers, body) = fetch(port, &format!("/accounts/{UID}/status"), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let key = &body["key"]["authkey"];
        assert_eq!(key["valid"], serde_json::json!(false));
        assert_eq!(key["next_look"], serde_json::Value::Null);
        assert_eq!(serde_json::from_value::<Timestamp>(key["last_sync"].clone()).unwrap(), pulled);

        // An account never heard of answers with an empty key rather than a 404
        let (headers, body) = fetch(port, &format!("/accounts/{}/status", UID + 1), "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body,
            serde_json::json!({
                "uid": UID + 1,
                "key": {},
            })
        );

        // A sync is queued rather than waited on: the answer is 202, and the outcome lands in
        // /status. The key is refused by now, so the queued sync ends without asking the history,
        // which keeps this test off the network
        let (headers, _) = post(port, &format!("/accounts/{UID}/status/sync")).await;
        assert!(headers.starts_with("http/1.1 202"), "{headers}");

        stop.abort();
        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

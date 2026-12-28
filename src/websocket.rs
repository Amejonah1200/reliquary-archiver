use std::error::Error;
use std::fmt::{self, Display};
use std::io;
use std::sync::Arc;

use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
#[cfg(feature = "warps")]
use axum::extract::{Path, Query};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Extension, Json, Router};
use futures::sink::SinkExt;
use futures::stream::{SplitSink, StreamExt};
#[cfg(feature = "warps")]
use jiff::Timestamp;
use reliquary_archiver::export::fribbels::{CaptureEvent, OptimizerEvent};
#[cfg(feature = "warps")]
use reliquary_archiver::export::fribbels::{GachaFunds, Material};
#[cfg(feature = "warps")]
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tokio::task::AbortHandle;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info, warn};

use crate::accounts::{Captured, SharedManager};
#[cfg(feature = "warps")]
use crate::warps::{
    service::{AccountJson, FundsJson, WarpEvent, WarpService},
    store::HeldAccount,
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
    // The accounts' endpoints, while the build keeps warp histories
    #[cfg(feature = "warps")]
    let service = service
        .route("/accounts", get(accounts_handler))
        .route("/accounts/{uid}", get(account_handler))
        .route("/accounts/{uid}/export", get(export_handler))
        .route("/accounts/{uid}/inventory", get(inventory_handler));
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
            stream: true,
        },
    })
    .into_response()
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

        for path in ["/accounts", "/accounts/1", "/accounts/1/export", "/accounts/1/inventory"] {
            let (headers, body) = fetch(port, path, "").await;
            assert!(headers.starts_with("http/1.1 503"), "{path}: {headers}");
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["error"], serde_json::json!(NO_WARP_HISTORY), "{path}");
        }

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
}

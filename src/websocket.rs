use std::error::Error;
use std::fmt::{self, Display};
use std::io;
use std::sync::Arc;

use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Extension, Json, Router};
use futures::sink::SinkExt;
use futures::stream::{SplitSink, StreamExt};
use reliquary_archiver::export::fribbels::{CaptureEvent, OptimizerEvent};
use serde::Serialize;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, watch};
use tokio::task::AbortHandle;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info, warn};

use crate::accounts::{Captured, SharedManager};
#[cfg(feature = "warps")]
use crate::warps::service::{WarpEvent, WarpService};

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

    let service = Router::new()
        .route("/", get(liveness_handler))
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

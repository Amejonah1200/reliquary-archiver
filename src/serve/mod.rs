use std::error::Error;
use std::fmt::{self, Display};
use std::io;
use std::sync::Arc;

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::get;
#[cfg(all(feature = "warps", feature = "server"))]
use axum::routing::{post, put};
use axum::{Extension, Json, Router};
// The dynamic server's command stream, which only the GUI drives
#[cfg(feature = "gui")]
use futures::stream::StreamExt;
#[cfg(all(feature = "metrics", feature = "server"))]
use reliquary_archiver::metrics;
use serde::Serialize;
use tokio::sync::{broadcast, watch};
use tokio::task::AbortHandle;
use tower_http::compression::CompressionLayer;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info, warn};

use crate::accounts::{Captured, SharedManager};
#[cfg(feature = "warps")]
use crate::warps::service::WarpService;

// The API's handler modules ride the `server` feature: without it, the server answers only the
// liveness `/` and the websocket `/ws` that `stream` carries
#[cfg(all(feature = "warps", feature = "server"))]
mod accounting;
#[cfg(all(feature = "warps", feature = "server"))]
mod accounts;
#[cfg(all(feature = "art", feature = "server"))]
mod art;
#[cfg(all(feature = "warps", feature = "server"))]
mod banners;
#[cfg(all(feature = "warps", feature = "server"))]
mod gacha;
#[cfg(all(test, feature = "warps", feature = "server"))]
mod testkit;
mod ws;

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

struct ServerState {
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
    /// Commands are queued by the service itself, so nothing here holds a lock while it waits.
    /// The websocket's history events read it too, so it rides `warps` alone, not the API's
    /// `server`
    #[cfg(feature = "warps")]
    warps: watch::Receiver<Option<Arc<WarpService>>>,
}

impl ServerState {
    /// Who keeps the warp history, once the database has opened: `None` until it has, and when it
    /// failed to open
    #[cfg(feature = "warps")]
    fn warp_service(&self) -> Option<Arc<WarpService>> {
        self.warps.borrow().clone()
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
pub async fn start_server(
    port: u16,
    manager: SharedManager,
    captures: broadcast::Sender<Captured>,
    selected_account_rx: watch::Receiver<Option<u32>>,
    #[cfg(feature = "warps")] warp_service: Option<Arc<WarpService>>,
    cors_origins: Vec<String>,
) -> Result<(), ServerError> {
    let state = Arc::new(ServerState {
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
pub fn start_dynamic_server(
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

    let state = Arc::new(ServerState {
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
        info!("Terminating server on 0.0.0.0:{}", port);
        handle.abort();
    }
}

/// Starts serving on `port` (any free one for 0). Returns the port and what stops the server.
async fn serve(port: u16, state: &Arc<ServerState>, cors_origins: &[String]) -> Result<(u16, AbortHandle), ServerError> {
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));

    let listener = tokio::net::TcpListener::bind(addr).await.map_err(|e| match e.kind() {
        io::ErrorKind::AddrInUse => ServerError::PortInUse(port),
        _ => ServerError::Other(e.to_string()),
    })?;
    let local_addr = listener.local_addr().map_err(|e| ServerError::Other(e.to_string()))?;

    let service = Router::new().route("/", get(liveness_handler));
    // The counted metrics as Prometheus text, while the build counts them
    #[cfg(all(feature = "metrics", feature = "server"))]
    let service = service.route("/metrics", get(metrics_handler));
    // The accounts' endpoints, while the build keeps warp histories
    #[cfg(all(feature = "warps", feature = "server"))]
    let service = service
        .route("/accounts", get(accounts::accounts_handler))
        .route("/accounts/{uid}", get(accounts::account_handler))
        .route("/accounts/{uid}/export", get(accounts::export_handler))
        .route("/accounts/{uid}/inventory", get(accounts::inventory_handler))
        .route("/accounts/{uid}/accounting", get(accounting::accounting_handler))
        .route("/accounts/{uid}/gacha", get(gacha::gacha_handler))
        .route(
            "/accounts/{uid}/gacha/pulls",
            get(gacha::pulls_handler).post(gacha::pulls_upload_handler),
        )
        .route("/accounts/{uid}/gacha/corrections", put(gacha::corrections_handler))
        .route("/accounts/{uid}/status", get(gacha::status_handler))
        .route("/accounts/{uid}/status/sync", post(gacha::status_sync_handler))
        .route("/info/banners", get(banners::banners_handler))
        .route("/info/banners/{id}", get(banners::banner_handler));
    // The art's routes, while the build serves hsr-warp-art's files through it
    #[cfg(all(feature = "art", feature = "server"))]
    let service = service
        .route("/info/banners/{id}/art", get(art::banner_art_handler))
        .route("/info/art/{*file}", get(art::art_file_handler))
        .route("/info/art/items/{item}", get(art::item_icon_handler));
    let service = service
        .route("/ws", get(ws::ws_handler))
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
        info!("Starting server on {}", local_addr);
        if let Err(e) = axum::serve(listener, service).await {
            error!("Server on {} stopped: {}", local_addr, e);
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
    /// The HTTP API's routes — everything but the liveness `/` and the websocket `/ws`
    server: bool,
    /// The capture the server rides on: this module only exists with it, so it's always true
    stream: bool,
}

/// A liveness answer, as JSON
async fn liveness_handler(Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
    Json(LivenessJson {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
        uptime_seconds: state.started.elapsed().as_secs(),
        features: LivenessFeatures {
            warps: cfg!(feature = "warps"),
            art: cfg!(feature = "art"),
            metrics: cfg!(feature = "metrics"),
            server: cfg!(feature = "server"),
            stream: true,
        },
    })
    .into_response()
}

/// Everything counted so far, in the text format Prometheus scrapes. The route is only there when
/// the `metrics` feature is built in, since without it nothing is counted to serve.
#[cfg(all(feature = "metrics", feature = "server"))]
async fn metrics_handler() -> axum::http::Response<String> {
    axum::http::Response::builder()
        .header(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")
        .body(metrics::render())
        .unwrap()
}

#[cfg(all(test, feature = "warps", feature = "server"))]
mod tests {
    use super::*;
    use crate::serve::testkit::{fetch, test_server};

    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn the_answers_are_compressed_only_for_the_clients_that_accept_them() {
        // Give the metrics answer something to say, so it's big enough to be worth compressing
        metrics::install();
        ::metrics::counter!("reliquary_packets_total").increment(1);

        let (port, stop) = test_server(None).await;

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
        let (port, stop) = test_server(None).await;

        let (headers, body) = fetch(port, "/", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["status"], serde_json::json!("ok"));
        assert_eq!(body["version"], serde_json::json!(env!("CARGO_PKG_VERSION")));
        assert!(body["uptime_seconds"].as_u64().is_some(), "{body}");
        assert_eq!(body["features"]["warps"], serde_json::json!(cfg!(feature = "warps")));
        assert_eq!(body["features"]["art"], serde_json::json!(cfg!(feature = "art")));
        assert_eq!(body["features"]["metrics"], serde_json::json!(cfg!(feature = "metrics")));
        assert_eq!(body["features"]["server"], serde_json::json!(cfg!(feature = "server")));
        assert_eq!(body["features"]["stream"], serde_json::json!(true));

        stop.abort();
    }

    #[tokio::test]
    async fn every_error_answers_with_a_json_body_saying_why() {
        let (port, stop) = test_server(None).await;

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

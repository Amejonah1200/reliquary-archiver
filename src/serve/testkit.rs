use std::sync::Arc;

use tokio::sync::{broadcast, watch};

use super::{ServerState, serve};
use crate::accounts::MultiAccountManager;
#[cfg(feature = "warps")]
use crate::warps::service::WarpService;

/// One GET of the server's `path`, answering with the response's headers, lowercased, and its
/// body
pub(super) async fn fetch(port: u16, path: &str, accept_encoding: &str) -> (String, Vec<u8>) {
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
pub(super) async fn put(port: u16, path: &str, body: &str) -> (String, Vec<u8>) {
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
pub(super) async fn post(port: u16, path: &str) -> (String, Vec<u8>) {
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
pub(super) async fn post_multipart(port: u16, path: &str, files: &[(&str, &[u8])]) -> (String, Vec<u8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let boundary = "reliquaryArchiverTestBoundary";
    let mut body = Vec::new();
    for (name, file) in files {
        body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{name}\"\r\nContent-Type: text/csv\r\n\r\n")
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

/// The state a test's server runs with: an empty manager, and the warp history the test gives it
pub(crate) async fn test_server(warps: Option<Arc<WarpService>>) -> (u16, tokio::task::AbortHandle) {
    let state = Arc::new(ServerState {
        manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
        captures: broadcast::channel(16).0,
        selected_account_rx: watch::channel(None).1,
        client_count: watch::channel(0).0,
        started: std::time::Instant::now(),
        warps: watch::channel(warps).1,
    });
    let (port, stop) = serve(0, &state, &[]).await.unwrap();
    (port, stop)
}

/// A server with no warp history open yet, and the sender that opens one later: what the endpoints
/// answer 503 until, and serve once a database has opened
pub(crate) async fn test_server_opening() -> (u16, tokio::task::AbortHandle, watch::Sender<Option<Arc<WarpService>>>) {
    let (warps, warps_rx) = watch::channel(None);
    let state = Arc::new(ServerState {
        manager: Arc::new(std::sync::Mutex::new(MultiAccountManager::new())),
        captures: broadcast::channel(16).0,
        selected_account_rx: watch::channel(None).1,
        client_count: watch::channel(0).0,
        started: std::time::Instant::now(),
        warps: warps_rx,
    });
    let (port, stop) = serve(0, &state, &[]).await.unwrap();
    (port, stop, warps)
}

use std::error::Error;
use std::sync::Arc;

use axum::Extension;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use futures::sink::SinkExt;
use futures::stream::{SplitSink, StreamExt};
use reliquary_archiver::export::fribbels::{CaptureEvent, OptimizerEvent};
#[cfg(feature = "metrics")]
use reliquary_archiver::metrics;
use serde::Serialize;
use tokio::sync::broadcast::error::RecvError;
use tracing::{info, warn};

use super::ServerState;
use crate::accounts::Captured;
#[cfg(feature = "warps")]
use crate::warps::service::WarpEvent;

pub(super) async fn ws_handler(ws: WebSocketUpgrade, Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

impl ServerState {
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

async fn send_serialized_message<T: Serialize>(sender: &mut SplitSink<WebSocket, Message>, message: T) -> Result<(), Box<dyn Error>> {
    let message = serde_json::to_string(&message)?;
    sender.send(Message::Text(Utf8Bytes::from(message))).await?;

    Ok(())
}

async fn handle_socket(socket: WebSocket, state: Arc<ServerState>) {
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

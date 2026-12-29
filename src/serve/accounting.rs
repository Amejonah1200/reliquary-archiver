use std::sync::Arc;

#[cfg(feature = "warps")]
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};
#[cfg(feature = "warps")]
use jiff::Timestamp;
#[cfg(feature = "warps")]
use serde::Deserialize;
use serde::Serialize;

use super::accounts::NO_WARP_HISTORY;
use super::{ServerState, error};
#[cfg(feature = "warps")]
use crate::warps::store::AccountingRow;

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
pub(super) struct AccountingQuery {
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
pub(super) async fn accounting_handler(
    Path(uid): Path<u32>,
    Extension(state): Extension<Arc<ServerState>>,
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

#[cfg(all(test, feature = "warps"))]
mod tests {
    use super::*;
    use crate::serve::testkit::{fetch, test_server};
    use crate::warps::service::WarpService;

    #[tokio::test]
    async fn the_accounting_serves_what_changed_and_its_filters() {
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

        let (port, stop) = test_server(Some(service.clone())).await;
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
}

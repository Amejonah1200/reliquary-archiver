use std::fmt::{self, Display};
use std::sync::Arc;

#[cfg(feature = "warps")]
use axum::extract::{Path, Query};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::{Extension, Json};
#[cfg(feature = "warps")]
use jiff::Timestamp;
#[cfg(feature = "warps")]
use reliquary_archiver::export::fribbels::{GachaFunds, Material};
#[cfg(feature = "warps")]
use serde::Deserialize;
use serde::Serialize;

use super::{ServerState, error};
#[cfg(feature = "warps")]
use crate::warps::{
    service::{AccountJson, FundsJson},
    store::HeldAccount,
};

/// What the answers say while the archiver isn't keeping a warp history: a recording keeps none,
/// the GUI's server is up before its database has opened, and a database that failed to open never
/// opens one
#[cfg(feature = "warps")]
pub(super) const NO_WARP_HISTORY: &str = "the archiver isn't keeping a warp history";

/// Why the account's saved holdings couldn't be read: the warp history isn't open, so there's no
/// saved export to read, or the saved export itself can't be read
#[cfg(feature = "warps")]
pub(super) enum HoldingsError {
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
pub(super) async fn accounts_handler(Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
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
pub(super) async fn account_handler(Path(uid): Path<u32>, Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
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
pub(super) async fn export_handler(Path(uid): Path<u32>, Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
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
async fn holdings(state: &ServerState, uid: u32) -> Result<Option<Holdings>, HoldingsError> {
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
pub(super) async fn funds_of(state: &ServerState, uid: u32) -> Result<FundsJson, HoldingsError> {
    Ok(match holdings(state, uid).await? {
        Some(holdings) => FundsJson::from_holdings(holdings.funds, &holdings.materials),
        None => FundsJson::default(),
    })
}

/// What a `GET /accounts/{uid}/inventory` request may ask to narrow the bag by
#[cfg(feature = "warps")]
#[derive(Deserialize)]
pub(super) struct InventoryQuery {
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
pub(super) async fn inventory_handler(
    Path(uid): Path<u32>,
    Query(query): Query<InventoryQuery>,
    Extension(state): Extension<Arc<ServerState>>,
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

#[cfg(all(test, feature = "warps"))]
mod tests {
    use super::*;
    use crate::serve::testkit::{fetch, post, put, test_server, test_server_opening};
    use crate::warps::item;
    use crate::warps::service::WarpService;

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
        let (port, stop) = test_server(Some(service.clone())).await;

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

        let (port, stop) = test_server(Some(service.clone())).await;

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

        let (port, stop) = test_server(Some(service.clone())).await;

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
        let (port, stop, warps) = test_server_opening().await;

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
}

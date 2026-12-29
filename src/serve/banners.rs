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

use super::accounts::NO_WARP_HISTORY;
use super::gacha::gacha_type_filter;
use super::{ServerState, error};
#[cfg(feature = "warps")]
use crate::warps::service::{BannerJson, banner_json, banners_json};

/// Every banner the database knows, as JSON: what it features and when it ran. The baked list
/// from Star Rail Station and what the capture has seen are both in the database. The query
/// narrows — the filters combine
#[cfg(feature = "warps")]
pub(super) async fn banners_handler(
    Query(query): Query<BannersQuery>,
    Extension(state): Extension<Arc<ServerState>>,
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
pub(super) struct BannersQuery {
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
pub(super) async fn banner_handler(Path(id): Path<u32>, Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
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

#[cfg(all(test, feature = "warps"))]
mod tests {
    use super::*;
    use crate::serve::testkit::{fetch, test_server};
    use crate::warps::service::WarpService;

    #[tokio::test]
    async fn the_banners_narrow_by_type_window_item_and_active() {
        use reliquary_archiver::export::gacha::Banner;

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

        let (port, stop) = test_server(Some(service.clone())).await;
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
}

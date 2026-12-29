use std::sync::Arc;

#[cfg(feature = "warps")]
use axum::extract::{Multipart, Path, Query};
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::{Extension, Json};
#[cfg(feature = "warps")]
use jiff::Timestamp;
#[cfg(feature = "warps")]
use reliquary_archiver::export::tracking;
#[cfg(feature = "warps")]
use serde::Deserialize;
use serde::Serialize;
#[cfg(feature = "warps")]
use tracing::debug;

use super::accounts::{NO_WARP_HISTORY, funds_of};
use super::{ServerState, error};
#[cfg(feature = "warps")]
use crate::warps::{
    Pool, csv,
    service::Command::{ImportCsv, ImportSrs, Sync},
    service::{FundsJson, GachaStandingJson, PullJson, WarpService, gacha_json, json_from_pulls, status_json},
    stats::{Correction, Outcome, Place},
    uigf,
};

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
pub(super) struct GachaQuery {
    /// Only the warps of these warp types, comma separated
    gacha_type: Option<String>,
}

/// What `gacha_type` asked for: the warp types to keep, or `None` for no narrowing. An empty list,
/// like no list at all, asks for no narrowing; a type the game doesn't number is the error's text
#[cfg(feature = "warps")]
pub(super) fn gacha_type_filter(gacha_type: Option<&str>) -> Result<Option<Vec<u32>>, String> {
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
pub(super) async fn gacha_handler(
    Path(uid): Path<u32>,
    Query(query): Query<GachaQuery>,
    Extension(state): Extension<Arc<ServerState>>,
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
async fn gacha_answer(service: &WarpService, state: &ServerState, uid: u32) -> Result<GachaJson, String> {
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
pub(super) struct CorrectionRequest {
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
pub(super) async fn corrections_handler(
    Path(uid): Path<u32>,
    Extension(state): Extension<Arc<ServerState>>,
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
pub(super) async fn pulls_upload_handler(
    Path(uid): Path<u32>,
    Extension(state): Extension<Arc<ServerState>>,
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
pub(super) struct PullQuery {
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
pub(super) async fn pulls_handler(
    Path(uid): Path<u32>,
    Extension(state): Extension<Arc<ServerState>>,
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
pub(super) async fn status_handler(Path(uid): Path<u32>, Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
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
pub(super) async fn status_sync_handler(Path(uid): Path<u32>, Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    service.send(Sync(uid));
    StatusCode::ACCEPTED.into_response()
}

#[cfg(all(test, feature = "warps"))]
mod tests {
    use super::*;
    use crate::serve::testkit::{fetch, post, post_multipart, put, test_server};
    use crate::warps::item;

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
        let (port, stop) = test_server(Some(service.clone())).await;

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

        let (port, stop) = test_server(Some(service.clone())).await;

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

        let (port, stop) = test_server(Some(service.clone())).await;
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

        let (port, stop) = test_server(Some(service.clone())).await;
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
    async fn the_upload_is_queued_whole_or_not_at_all() {
        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-upload-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = Arc::new(
            WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
                .await
                .expect("the service starts"),
        );

        let (port, stop) = test_server(Some(service.clone())).await;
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

        let (port, stop) = test_server(Some(service.clone())).await;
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

    #[tokio::test]
    async fn the_status_serves_the_sync_machinery_and_a_sync_can_be_asked_for() {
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

        let (port, stop) = test_server(Some(service.clone())).await;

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

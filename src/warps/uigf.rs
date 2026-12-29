//! The warp history as a UIGF archive — the Uniformed Interchangeable GachaLog Format, the
//! standard gacha logs exchange in between tools — written the way its v4.2 schema asks for the
//! Star Rail section, `hkrpg`.
//!
//! [`write`] is what `?format=uigf` on the pull history answers with: the records it's given, as
//! the schema's `hkrpg` list holds them. Two things set the archive apart from the JSON record:
//!
//! - The schema requires an id on every record, and the pulls the game's history hasn't confirmed
//!   yet have none, so they stay out — an archive is a log of what the game's history holds, and
//!   the JSON and CSV forms still show every pull.
//! - The archive declares the zone its times are written in, and declares UTC: `timezone` 0, the
//!   times `YYYY-MM-DD HH:MM:SS` in UTC, the same instants the JSON record's RFC 3339 times name.
//!   The archive is then deterministic, the same from any host, and consumers convert to their own
//!   zone.
//!
//! Only the schema's required fields ride — `gacha_type`, `gacha_id`, `time`, `item_id` and `id`,
//! as the strings UIGF writes them. The optional ones are left off, the way the wire CSV leaves
//! off the deducible ones: `count` is always 1, and `name`, `item_type` and `rank_type` are
//! resolved from the game data clients bundle.

use serde::Serialize;

use super::service::PullJson;

/// The UIGF version the archive writes, formatted as the schema's `version` asks,
/// `v{major}.{minor}`
const VERSION: &str = "v4.2";

/// What the archive's `info` says: who exported it, when, and which UIGF version it is
#[derive(Serialize)]
struct InfoJson {
    /// When the archive was made, in whole seconds since the epoch
    export_timestamp: i64,
    export_app: &'static str,
    export_app_version: &'static str,
    version: &'static str,
}

/// One account's records, as the archive's `hkrpg` list holds them
#[derive(Serialize)]
struct AccountJson {
    /// The account's uid, as the game's own records write it
    uid: String,
    /// The zone the records' times are written in. The archive declares UTC — 0 — and the times
    /// are the same instants the JSON record's RFC 3339 times name, so the archive is the same
    /// from any host and consumers convert to their own zone
    timezone: i32,
    list: Vec<RecordJson>,
}

/// One pull, as the archive's list holds it: the schema's required fields, in the order it lists
/// them, as the strings UIGF writes
#[derive(Serialize)]
struct RecordJson {
    /// The game's warp type number, as the history numbers it
    gacha_type: String,
    /// The banner the pull was made on
    gacha_id: String,
    /// `YYYY-MM-DD HH:MM:SS`, in the zone the archive declares — UTC
    time: String,
    item_id: String,
    /// The game's own record id
    id: String,
}

/// The whole archive: what the `info` says, and the account's records under `hkrpg`
#[derive(Serialize)]
pub struct UigfArchive {
    info: InfoJson,
    hkrpg: Vec<AccountJson>,
}

/// The records as a UIGF v4.2 archive, what `?format=uigf` on the pull history answers with: the
/// account stands in the `hkrpg` list with the records it's given, in their order. The pulls the
/// game's history hasn't confirmed yet have no id, and the schema requires one, so they stay out
/// — the JSON and CSV forms still show them
pub fn write(uid: u32, records: &[PullJson]) -> UigfArchive {
    UigfArchive {
        info: InfoJson {
            export_timestamp: jiff::Timestamp::now().as_second(),
            export_app: "reliquary-archiver",
            export_app_version: env!("CARGO_PKG_VERSION"),
            version: VERSION,
        },
        hkrpg: vec![AccountJson {
            uid: uid.to_string(),
            timezone: 0,
            list: records
                .iter()
                .filter_map(|record| {
                    // The schema requires an id, and only the pulls the game's history has
                    // confirmed have one
                    let id = record.id.as_ref()?;
                    Some(RecordJson {
                        gacha_type: record.gacha_type.to_string(),
                        gacha_id: record.gacha_id.to_string(),
                        time: utc_time(&record.time),
                        item_id: record.item_id.to_string(),
                        id: id.clone(),
                    })
                })
                .collect(),
        }],
    }
}

/// A record's time as the archive writes it: the JSON record's time is always RFC 3339 in UTC —
/// `YYYY-MM-DDTHH:MM:SSZ` — and the schema asks for `YYYY-MM-DD HH:MM:SS`, the same instant with
/// the T a space and the zone marker off, the archive's `timezone` saying the times are UTC
fn utc_time(rfc3339: &str) -> String {
    rfc3339.replace('T', " ").trim_end_matches('Z').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: Option<&str>, time: &str) -> PullJson {
        PullJson {
            id: id.map(str::to_string),
            uid: 801234567,
            gacha_type: 11,
            gacha_id: 2142,
            item_id: 1006,
            time: time.to_string(),
            request_no: Some(12),
            batch_index: 0,
            pity: 74,
            row: Some(1),
            result: Some("won"),
            corrected: false,
        }
    }

    #[test]
    fn the_archive_says_who_exported_it_and_when() {
        let archive = serde_json::to_value(write(801234567, &[])).unwrap();
        assert_eq!(archive["info"]["version"], serde_json::json!("v4.2"));
        assert_eq!(archive["info"]["export_app"], serde_json::json!("reliquary-archiver"));
        assert_eq!(archive["info"]["export_app_version"], serde_json::json!(env!("CARGO_PKG_VERSION")));
        assert!(archive["info"]["export_timestamp"].as_i64().is_some(), "{archive}");
        // The account stands in the hkrpg list even with no records to show, the way /gacha never
        // 404s: an archive says whose log it is
        assert_eq!(archive["hkrpg"].as_array().unwrap().len(), 1);
        assert_eq!(archive["hkrpg"][0]["uid"], serde_json::json!("801234567"));
        assert_eq!(archive["hkrpg"][0]["timezone"], serde_json::json!(0));
        assert_eq!(archive["hkrpg"][0]["list"], serde_json::json!([]));
    }

    #[test]
    fn the_records_are_the_required_fields_and_only_the_confirmed_ones() {
        let records = [
            record(Some("1700000000000000067"), "2023-11-14T22:13:20Z"),
            // A pull the game's history hasn't confirmed has no id, and the schema requires one
            record(None, "2023-11-14T22:14:20Z"),
            record(Some("1700000000000001067"), "2023-11-14T22:15:20Z"),
        ];
        let archive = serde_json::to_value(write(801234567, &records)).unwrap();
        // The required fields only, as strings, the times in the zone the archive declares, in
        // the records' order
        assert_eq!(
            archive["hkrpg"][0]["list"],
            serde_json::json!([
                {
                    "gacha_type": "11",
                    "gacha_id": "2142",
                    "time": "2023-11-14 22:13:20",
                    "item_id": "1006",
                    "id": "1700000000000000067",
                },
                {
                    "gacha_type": "11",
                    "gacha_id": "2142",
                    "time": "2023-11-14 22:15:20",
                    "item_id": "1006",
                    "id": "1700000000000001067",
                },
            ])
        );
    }
}

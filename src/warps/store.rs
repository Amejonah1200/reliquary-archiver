//! The warp database: an SQLite file in the app's data folder.
//!
//! SQLite because the history is a few thousand rows per account that change a few at a time (a
//! live pull, a sync that gives live pulls their ids), and every change has to land whole: a
//! crash halfway through a sync must not leave pulls counted twice. A transaction gives that,
//! where a JSON file would be rewritten in full for every pull.
//!
//! The same file also keeps what an account's export says about it: the whole export the capture
//! made, and what its login said, saved whenever the account changes. A saved account is known even
//! after a restart, when the live capture no longer holds it.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use jiff::{SignedDuration, Timestamp};
use reliquary_archiver::export::fribbels::{self, AccountInfo, Export, ExportState, GachaFunds};
use reliquary_archiver::export::gacha::Banner;
use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde::Serialize;

use super::api::HistoryKey;
use super::reconcile::{self, LiveRow};
use super::stats::{Correction, Corrections, Featured, Outcome, POOL_START, Place, RateUps};
use super::{Pool, Pull, Sources, from_second};

/// Where the database lives
pub fn default_path() -> Option<PathBuf> {
    crate::dirs::data_dir().map(|dir| dir.join("warps.sqlite3"))
}

const SCHEMA_VERSION: i64 = 6;

const SCHEMA: &str = r#"
CREATE TABLE pulls (
    uid         INTEGER NOT NULL,
    -- The game's id, null until the history has the pull. Ids end in the uid's last two digits,
    -- so two accounts can share one
    id          INTEGER,
    pool        INTEGER NOT NULL,
    gacha_id    INTEGER NOT NULL,
    item_id     INTEGER NOT NULL,
    rarity      INTEGER NOT NULL,
    -- Unix seconds
    time        INTEGER NOT NULL,
    -- The account's warp request counter, for pulls seen live
    request_no  INTEGER,
    -- Where it came in its request, 0 for a single pull
    batch_index INTEGER NOT NULL DEFAULT 0,
    sources     INTEGER NOT NULL,
    UNIQUE (uid, id),
    UNIQUE (uid, request_no, batch_index)
);
CREATE INDEX pulls_by_account ON pulls (uid, pool, time);

CREATE TABLE accounts (
    uid             INTEGER PRIMARY KEY,
    -- The latest warp request counter seen
    request_counter INTEGER,
    -- Unix seconds
    last_sync       INTEGER,
    -- Unused. v0.21.0 kept the last sync error here, and still reads it
    last_error      TEXT
);

CREATE TABLE authkeys (
    uid         INTEGER PRIMARY KEY,
    authkey     TEXT NOT NULL,
    game_biz    TEXT NOT NULL,
    -- capture, cache or link
    origin      TEXT NOT NULL,
    -- Unix seconds
    obtained_at INTEGER NOT NULL
);

CREATE TABLE banners (
    gacha_id INTEGER PRIMARY KEY,
    -- JSON arrays of item ids: what it features, and what it gives on a lost 50/50
    rate_up  TEXT NOT NULL,
    off      TEXT NOT NULL DEFAULT '[]',
    -- From the game, null when pieced together from outcomes
    begin    INTEGER,
    end      INTEGER
);
"#;

/// What version 2 adds: the user's corrections to the pity and 50/50s
const CORRECTIONS: &str = r#"
CREATE TABLE corrections (
    uid        INTEGER NOT NULL,
    pool       INTEGER NOT NULL,
    -- The rowid of the pull it's pinned to, 0 for before the pool's first pull
    anchor     INTEGER NOT NULL,
    -- 'at' the pull, or 'after' it
    place      TEXT NOT NULL,
    pity5      INTEGER,
    pity4      INTEGER,
    guarantee5 INTEGER,
    guarantee4 INTEGER,
    -- 'won', 'lost' or 'guaranteed'
    outcome    TEXT,
    PRIMARY KEY (uid, pool, anchor, place)
);
"#;

/// What version 3 adds: each account's export — its whole state as the optimizer's JSON, and what
/// its login says about who plays it. `accounts` gains columns so what an export says is queryable
/// without reading the whole JSON back
const EXPORTS: &str = r#"
CREATE TABLE exports (
    uid     INTEGER PRIMARY KEY,
    -- The whole export, as the optimizer's JSON
    export  TEXT NOT NULL,
    -- Unix seconds
    updated INTEGER NOT NULL
);
ALTER TABLE accounts ADD COLUMN nickname      TEXT;
ALTER TABLE accounts ADD COLUMN level         INTEGER;
ALTER TABLE accounts ADD COLUMN world_level   INTEGER;
ALTER TABLE accounts ADD COLUMN trailblazer   TEXT;
ALTER TABLE accounts ADD COLUMN stellar_jade  INTEGER;
ALTER TABLE accounts ADD COLUMN oneric_shard  INTEGER;
-- Credits, which the export keeps among the materials but which are the account's money
ALTER TABLE accounts ADD COLUMN credit        INTEGER;
ALTER TABLE accounts ADD COLUMN relics        INTEGER;
ALTER TABLE accounts ADD COLUMN light_cones   INTEGER;
ALTER TABLE accounts ADD COLUMN characters    INTEGER;
ALTER TABLE accounts ADD COLUMN materials     INTEGER;
-- When the account's export was last saved
ALTER TABLE accounts ADD COLUMN last_export   INTEGER;
"#;

/// What version 4 adds: the Trailblazer's character id — 8000 and up, one per path and gender —
/// which clients resolve from their game data. The export's `metadata.trailblazer` stays the name;
/// the id is its own column, filled in on the account's next capture
const TRAILBLAZER_ID: &str = r#"
ALTER TABLE accounts ADD COLUMN trailblazer_id INTEGER;
"#;

/// What version 5 adds: when the game refused the account's key, if it did. A key the game has
/// refused stops working, but it stays in the database — the status keeps showing it, marked —
/// until a new one replaces it
const REFUSED_AT: &str = r#"
ALTER TABLE authkeys ADD COLUMN refused_at INTEGER;
"#;

/// What version 6 adds: the account's accounting — one row per change worth keeping, kept whether
/// `--log-tracking` asked for it or not. A pull (its gacha_id, num and request_no), a currency's
/// new balance (only the balance — the delta is derived from the rows around it), a relic or light
/// cone the account lost (its id — the held-items tables keep the whole item), or a character or
/// material that changed (the whole item). Append-only: nothing updates or deletes a row, so a
/// change still reads back after the account has moved on from it
const ACCOUNTING: &str = r#"
CREATE TABLE accounting (
    uid    INTEGER NOT NULL,
    -- Unix seconds
    time   INTEGER NOT NULL,
    -- What changed: 'pull', 'currency', 'relic', 'light cone', 'character' or 'material'
    kind   TEXT NOT NULL,
    -- The change as JSON: a pull's gacha_id, num and request_no; a currency's name and current
    -- balance; a lost relic's or light cone's id; a character's or material's whole self
    detail TEXT NOT NULL
);
-- No `source` column on purpose: every row here is learned from the capture, so `source` would
-- say `live` on all of them. A future writer that records changes learned elsewhere should bring
-- the column back and backfill the rows this table already holds with `live`
CREATE INDEX accounting_by_account ON accounting (uid, time);
"#;

/// What version 6 also adds: the account's relics and light cones, one row each — the whole item
/// as JSON, sub stats and all — with a flag saying whether the account still holds it. Rows are
/// never removed: a relic the account deleted stays, flagged, so a later export can still rebuild
/// what was lost. The accounting marks the deletions; these tables hold what was lost
const HELD_ITEMS: &str = r#"
CREATE TABLE relics (
    uid      INTEGER NOT NULL,
    -- The relic's unique id in the game
    relic_id INTEGER NOT NULL,
    -- The whole relic as JSON, sub stats and all
    data     TEXT    NOT NULL,
    -- 1 once the account has lost the relic; the row stays either way
    deleted  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (uid, relic_id)
);

CREATE TABLE light_cones (
    uid           INTEGER NOT NULL,
    -- The light cone's unique id in the game
    light_cone_id INTEGER NOT NULL,
    -- The whole light cone as JSON, sub stats and all
    data          TEXT    NOT NULL,
    -- 1 once the account has lost the light cone; the row stays either way
    deleted       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (uid, light_cone_id)
);
"#;

/// How far apart in time the same live request can be seen twice. A counter that comes again
/// further apart than this is the counter starting over, not the same request
const SAME_REQUEST_WITHIN: SignedDuration = SignedDuration::from_hours(24);

/// Where an authkey came from
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum KeyOrigin {
    /// The capture saw the game ask for it
    Capture,
    /// The game's web cache
    Cache,
    /// A link the user pasted
    Link,
}

impl KeyOrigin {
    /// As the database keeps it
    pub fn as_str(self) -> &'static str {
        match self {
            KeyOrigin::Capture => "capture",
            KeyOrigin::Cache => "cache",
            KeyOrigin::Link => "link",
        }
    }
}

impl FromStr for KeyOrigin {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        Ok(match text {
            "capture" => KeyOrigin::Capture,
            "cache" => KeyOrigin::Cache,
            "link" => KeyOrigin::Link,
            _ => return Err(format!("no authkey origin is called {text:?}")),
        })
    }
}

/// An authkey, where it came from, and when the game refused it, if it did
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredKey {
    pub key: HistoryKey,
    pub origin: KeyOrigin,
    pub obtained_at: Timestamp,
    /// When the game refused the key — expired or rejected — or `None` while it hasn't
    pub refused_at: Option<Timestamp>,
}

/// What syncing knows about an account
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AccountState {
    pub request_counter: Option<u32>,
    pub last_sync: Option<Timestamp>,
}

/// What the database holds of an account: who plays it, how many pulls of the warp types this
/// version knows it has, when the newest was made, and when anything else was received of it — a
/// sync, a saved export, a key
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeldAccount {
    pub uid: u32,
    /// Who plays it, as its last login says; null until a login has been seen
    pub nickname: Option<String>,
    pub level: Option<u32>,
    pub world_level: Option<u32>,
    /// The path it plays, as its last export says
    pub trailblazer: Option<String>,
    /// The Trailblazer's character id — 8000 and up — filled in on the account's next capture;
    /// null until one has said it
    pub trailblazer_id: Option<u32>,
    pub pulls: usize,
    pub newest_pull: Option<Timestamp>,
    pub last_sync: Option<Timestamp>,
    pub last_export: Option<Timestamp>,
    pub key_obtained_at: Option<Timestamp>,
}

impl HeldAccount {
    /// The newest time anything was received of the account — a pull, a sync, a saved export, a
    /// key — when anything records one
    pub fn last_seen(&self) -> Option<Timestamp> {
        [self.newest_pull, self.last_sync, self.last_export, self.key_obtained_at]
            .into_iter()
            .flatten()
            .max()
    }
}

/// A banner as the database knows it: what it features, what it gives on a lost 50/50, and when
/// it ran. `begin` is `None` for a banner pieced together from outcomes alone
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredBanner {
    pub gacha_id: u32,
    pub rate_up: Vec<u32>,
    pub off: Vec<u32>,
    pub begin: Option<Timestamp>,
    pub end: Option<Timestamp>,
}

/// What a merge did
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Merged {
    /// Pulls that weren't known at all
    pub added: usize,
    /// Live pulls that got their ids
    pub confirmed: usize,
    /// The confirmed pulls, as the history has them: the records the merge rewrote
    pub confirmed_pulls: Vec<Pull>,
}

/// One change the accounting holds of an account: what changed, when, and the change itself as
/// JSON — a pull's gacha_id, num and request_no; a currency's name and balance; a lost relic's or
/// light cone's id; a character's or material's whole self
#[derive(Clone, Debug, PartialEq)]
pub struct AccountingRow {
    pub time: Timestamp,
    pub kind: String,
    pub detail: serde_json::Value,
    /// For a currency row, what moved it: this balance minus the one before it. `None` for the
    /// first row of a currency and for every other kind
    pub delta: Option<i64>,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    pub fn open(path: &Path) -> rusqlite::Result<Store> {
        if let Some(dir) = path.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        let conn = Connection::open(path)?;
        // Another copy of the app may hold the file a moment
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        Self::setup(conn)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> rusqlite::Result<Store> {
        Self::setup(Connection::open_in_memory()?)
    }

    fn setup(conn: Connection) -> rusqlite::Result<Store> {
        let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        match version {
            0 => {
                conn.execute_batch(&format!(
                    "BEGIN; {SCHEMA} {CORRECTIONS} {EXPORTS} {TRAILBLAZER_ID} {REFUSED_AT} {ACCOUNTING} {HELD_ITEMS} COMMIT;"
                ))?;
                conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            }
            1 => {
                conn.execute_batch(&format!(
                    "BEGIN; {CORRECTIONS} {EXPORTS} {TRAILBLAZER_ID} {REFUSED_AT} {ACCOUNTING} {HELD_ITEMS} COMMIT;"
                ))?;
                conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            }
            2 => {
                conn.execute_batch(&format!(
                    "BEGIN; {EXPORTS} {TRAILBLAZER_ID} {REFUSED_AT} {ACCOUNTING} {HELD_ITEMS} COMMIT;"
                ))?;
                conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            }
            3 => {
                conn.execute_batch(&format!("BEGIN; {TRAILBLAZER_ID} {REFUSED_AT} {ACCOUNTING} {HELD_ITEMS} COMMIT;"))?;
                conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            }
            4 => {
                conn.execute_batch(&format!("BEGIN; {REFUSED_AT} {ACCOUNTING} {HELD_ITEMS} COMMIT;"))?;
                conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            }
            5 => {
                conn.execute_batch(&format!("BEGIN; {ACCOUNTING} {HELD_ITEMS} COMMIT;"))?;
                conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            }
            SCHEMA_VERSION => {}
            _ => {
                // Writing to it could undo what the newer version keeps
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                    Some("The warp database is from a newer version of the archiver".into()),
                ));
            }
        }
        Ok(Store { conn })
    }

    /// Accounts with anything kept, the one with the newest pull first
    pub fn accounts(&self) -> rusqlite::Result<Vec<u32>> {
        let mut statement = self.conn.prepare(
            "SELECT uid FROM (SELECT uid, MAX(time) AS latest FROM pulls GROUP BY uid
             UNION ALL SELECT uid, 0 FROM accounts UNION ALL SELECT uid, 0 FROM authkeys)
             GROUP BY uid ORDER BY MAX(latest) DESC",
        )?;
        statement.query_map([], |row| row.get(0))?.collect()
    }

    /// Every account the database holds anything of — pulls, a login or an export, a key — with
    /// what it holds of each. Pulls from a warp type this version doesn't know are left out, as
    /// [`Store::pulls`] leaves them out
    pub fn held_accounts(&self) -> rusqlite::Result<Vec<HeldAccount>> {
        let known: Vec<i64> = Pool::ALL.iter().map(|pool| pool.gacha_type() as i64).collect();
        let placeholders = vec!["?"; known.len()].join(", ");
        let mut statement = self.conn.prepare(&format!(
            "WITH uids AS (SELECT uid FROM pulls UNION SELECT uid FROM accounts UNION SELECT uid FROM authkeys)
             SELECT u.uid,
                    a.nickname,
                    a.level,
                    a.world_level,
                    a.trailblazer,
                    (SELECT COUNT(*) FROM pulls WHERE uid = u.uid AND pool IN ({placeholders})) AS pulls,
                    (SELECT MAX(time) FROM pulls WHERE uid = u.uid AND pool IN ({placeholders})) AS newest_pull,
                    a.last_sync,
                    a.last_export,
                    k.obtained_at,
                    a.trailblazer_id
             FROM uids AS u
             LEFT JOIN accounts AS a ON a.uid = u.uid
             LEFT JOIN authkeys AS k ON k.uid = u.uid"
        ))?;
        // The warp types the two subqueries each narrow by
        let mut args = known.clone();
        args.extend_from_slice(&known);
        statement
            .query_map(rusqlite::params_from_iter(args), |row| {
                Ok(HeldAccount {
                    uid: row.get(0)?,
                    nickname: row.get(1)?,
                    level: row.get(2)?,
                    world_level: row.get(3)?,
                    trailblazer: row.get(4)?,
                    pulls: row.get::<_, i64>(5)? as usize,
                    newest_pull: row.get::<_, Option<i64>>(6)?.map(from_second),
                    last_sync: row.get::<_, Option<i64>>(7)?.map(from_second),
                    last_export: row.get::<_, Option<i64>>(8)?.map(from_second),
                    key_obtained_at: row.get::<_, Option<i64>>(9)?.map(from_second),
                    trailblazer_id: row.get(10)?,
                })
            })?
            .collect()
    }

    /// The account's pulls. A pull from a warp type this version doesn't know is left out
    pub fn pulls(&self, uid: u32) -> rusqlite::Result<Vec<Pull>> {
        load_pulls(&self.conn, uid)
    }

    /// How many pulls the account's history holds, whether or not their ids arrived yet
    pub fn pull_count(&self, uid: u32) -> rusqlite::Result<usize> {
        self.conn
            .query_row("SELECT COUNT(*) FROM pulls WHERE uid = ?1", [uid], |row| row.get::<_, i64>(0))
            .map(|count| count as usize)
    }

    /// Ids the game's history already gave, so a sync can stop where it reaches them
    pub fn history_ids(&self, uid: u32) -> rusqlite::Result<HashSet<i64>> {
        let mut statement = self
            .conn
            .prepare("SELECT id FROM pulls WHERE uid = ?1 AND id IS NOT NULL AND sources & ?2 != 0")?;
        statement.query_map(params![uid, Sources::API.bits()], |row| row.get(0))?.collect()
    }

    /// Live pulls still waiting for their ids
    pub fn unconfirmed(&self, uid: u32) -> rusqlite::Result<usize> {
        self.conn
            .query_row("SELECT COUNT(*) FROM pulls WHERE uid = ?1 AND id IS NULL", [uid], |row| {
                row.get::<_, i64>(0)
            })
            .map(|count| count as usize)
    }

    /// When the oldest live pull still waiting for its id was made
    pub fn oldest_unconfirmed(&self, uid: u32) -> rusqlite::Result<Option<Timestamp>> {
        let oldest: Option<i64> = self
            .conn
            .query_row("SELECT MIN(time) FROM pulls WHERE uid = ?1 AND id IS NULL", [uid], |row| row.get(0))?;
        Ok(oldest.map(from_second))
    }

    /// The pools that have live pulls waiting for their ids, of those this version knows
    pub fn unconfirmed_pools(&self, uid: u32) -> rusqlite::Result<Vec<Pool>> {
        let mut statement = self.conn.prepare("SELECT DISTINCT pool FROM pulls WHERE uid = ?1 AND id IS NULL")?;
        let rows = statement.query_map([uid], |row| known_pool(row, 0))?;
        rows.filter_map(Result::transpose).collect()
    }

    /// Keeps a warp request the capture saw the account `uid` make. Seeing the same request again
    /// changes nothing. An item the game data doesn't know is kept as a 3 star until the history
    /// gives its rarity
    pub fn record_live(&mut self, uid: u32, request: &fribbels::Pull) -> rusqlite::Result<bool> {
        let Some(pool) = Pool::from_gacha_id(request.gacha_id) else {
            return Ok(false);
        };
        let tx = self.conn.transaction()?;
        let time = request.captured_at.as_second();
        let first_item = request.items.first().map_or(0, |item| item.item_id);

        // The counter only ever goes up. A request at or below it that isn't one already kept means
        // the counter can't be trusted: it's kept without it, rather than taken for a kept one
        let mut request_no = request.request_no;
        if let Some(n) = request_no {
            let again: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM pulls WHERE uid = ?1 AND request_no = ?2 AND batch_index = 0
                 AND gacha_id = ?3 AND item_id = ?4 AND ABS(time - ?5) < ?6)",
                params![uid, n, request.gacha_id, first_item, time, SAME_REQUEST_WITHIN.as_secs()],
                |row| row.get(0),
            )?;
            if again {
                return Ok(false);
            }
            let counter: Option<u32> = tx
                .query_row("SELECT request_counter FROM accounts WHERE uid = ?1", [uid], |row| row.get(0))
                .optional()?
                .flatten();
            // An imported CSV can have the number too, without the counter having been seen
            let taken: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM pulls WHERE uid = ?1 AND request_no = ?2)",
                params![uid, n],
                |row| row.get(0),
            )?;
            if taken || counter.is_some_and(|counter| n <= counter) {
                tracing::warn!(
                    uid = uid,
                    n,
                    ?counter,
                    taken,
                    "the warp request counter went back, keeping the request without it"
                );
                request_no = None;
            }
        }
        // Without a counter, a request is known by its banner and second, as `LiveKey` tells them
        // apart
        if request_no.is_none() {
            let seen: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM pulls
                 WHERE uid = ?1 AND gacha_id = ?2 AND time = ?3 AND request_no IS NULL AND sources & ?4 != 0)",
                params![uid, request.gacha_id, time, Sources::LIVE.bits()],
                |row| row.get(0),
            )?;
            if seen {
                return Ok(false);
            }
        }
        if let Some(n) = request_no {
            tx.execute(
                "INSERT INTO accounts (uid, request_counter) VALUES (?1, ?2)
                 ON CONFLICT (uid) DO UPDATE SET request_counter = ?2",
                params![uid, n],
            )?;
        }
        for (index, item) in request.items.iter().enumerate() {
            tx.execute(
                "INSERT INTO pulls (uid, pool, gacha_id, item_id, rarity, time, request_no, batch_index, sources)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    uid,
                    pool.gacha_type(),
                    request.gacha_id,
                    item.item_id,
                    item.rarity.unwrap_or(3),
                    time,
                    request_no,
                    index as u8,
                    Sources::LIVE.bits()
                ],
            )?;
        }
        tx.commit()?;
        Ok(true)
    }

    /// Adds pulls from the game's history or a backup. Live pulls they turn out to be get their
    /// ids, pulls already kept only note the new source, and the request they were made in if that
    /// wasn't known (a CSV has it for pulls the capture saw)
    pub fn merge_history(&mut self, uid: u32, pulls: &[Pull], from: Sources) -> rusqlite::Result<Merged> {
        let tx = self.conn.transaction()?;
        let mut merged = Merged::default();

        let mut fresh = Vec::new();
        for pull in pulls {
            let Some(id) = pull.id else { continue };
            // Another account's pull, from a backup profile or history that isn't this account's
            if !super::Uid(uid).owns(id) {
                continue;
            }
            let updated = tx.execute("UPDATE pulls SET sources = sources | ?3 WHERE uid = ?1 AND id = ?2", params![
                uid,
                id,
                from.bits()
            ])?;
            if updated == 0 {
                fresh.push(pull.clone());
            }
        }

        let confirmed = confirm_live(&tx, uid, &mut fresh, from)?;
        merged.confirmed = confirmed.len();
        merged.confirmed_pulls = confirmed;

        for pull in fresh.iter().filter(|p| p.id.is_some()) {
            merged.added += tx.execute(
                "INSERT OR IGNORE INTO pulls (uid, id, pool, gacha_id, item_id, rarity, time, sources)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    uid,
                    pull.id,
                    pull.pool.gacha_type(),
                    pull.gacha_id,
                    pull.item_id,
                    pull.rarity,
                    pull.time.as_second(),
                    from.bits()
                ],
            )?;
        }

        // A number another pull has already can't be this one's, it's left out
        for pull in pulls {
            if let (Some(id), Some(request_no)) = (pull.id, pull.request_no) {
                tx.execute(
                    "UPDATE OR IGNORE pulls SET request_no = ?3, batch_index = ?4
                     WHERE uid = ?1 AND id = ?2 AND request_no IS NULL",
                    params![uid, id, request_no, pull.batch_index],
                )?;
            }
        }
        number_batches(&tx, uid)?;
        tx.commit()?;
        Ok(merged)
    }

    pub fn set_authkey(&self, uid: u32, key: &HistoryKey, origin: KeyOrigin, obtained_at: Timestamp) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO authkeys (uid, authkey, game_biz, origin, obtained_at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![uid, key.authkey, key.game_biz(), origin.as_str(), obtained_at.as_second()],
        )?;
        Ok(())
    }

    pub fn authkey(&self, uid: u32) -> rusqlite::Result<Option<StoredKey>> {
        self.conn
            .query_row(
                "SELECT authkey, game_biz, origin, obtained_at, refused_at FROM authkeys WHERE uid = ?1",
                [uid],
                |row| {
                    Ok(StoredKey {
                        key: HistoryKey::for_region(row.get::<_, String>(1)? == "hkrpg_cn", row.get(0)?),
                        origin: row
                            .get::<_, String>(2)?
                            .parse()
                            .map_err(|e: String| rusqlite::Error::FromSqlConversionFailure(2, Type::Text, e.into()))?,
                        obtained_at: from_second(row.get(3)?),
                        refused_at: row.get::<_, Option<i64>>(4)?.map(from_second),
                    })
                },
            )
            .optional()
    }

    /// Marks the account's key refused at `at`: the game said no — expired or rejected — and the
    /// key stops working, but it stays here, marked, until a new one replaces it
    pub fn refuse_authkey(&self, uid: u32, at: Timestamp) -> rusqlite::Result<()> {
        self.conn
            .execute("UPDATE authkeys SET refused_at = ?2 WHERE uid = ?1", params![uid, at.as_second()])?;
        Ok(())
    }

    /// Drops the account's authkey row: the key is another account's, and never was this account's,
    /// so removing the mis-attributed row is cleanup. A key this account's game refused stays,
    /// marked, for the status to keep showing
    pub fn delete_authkey(&self, uid: u32) -> rusqlite::Result<()> {
        self.conn.execute("DELETE FROM authkeys WHERE uid = ?1", [uid])?;
        Ok(())
    }

    /// Drops the account's live pulls in `pools` that were made before `before` (on the clock that
    /// saw them) and still have no id. A sync after that has the history of then,
    /// so the pull is in it and wasn't recognized (with the clock far off, say): it's been kept
    /// from the history already, and would otherwise count twice. Returns how many were dropped
    ///
    /// A correction after a dropped pull moves to the pull before it, so the pity set there still
    /// holds; one at a dropped pull goes with it
    pub fn drop_stale_live(&mut self, uid: u32, pools: &[Pool], before: Timestamp) -> rusqlite::Result<usize> {
        let tx = self.conn.transaction()?;
        let mut dropped = 0;
        for pool in pools {
            let pool = pool.gacha_type();
            let stale: Vec<(i64, i64)> = tx
                .prepare("SELECT rowid, time FROM pulls WHERE uid = ?1 AND pool = ?2 AND id IS NULL AND time < ?3 ORDER BY time, rowid")?
                .query_map(params![uid, pool, before.as_second()], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            for &(rowid, time) in &stale {
                tx.execute("DELETE FROM pulls WHERE rowid = ?1", [rowid])?;
                tx.execute(
                    "DELETE FROM corrections WHERE uid = ?1 AND pool = ?2 AND anchor = ?3 AND place = 'at'",
                    params![uid, pool, rowid],
                )?;
                let earlier: i64 = tx
                    .query_row(
                        "SELECT rowid FROM pulls WHERE uid = ?1 AND pool = ?2 AND (time < ?3 OR (time = ?3 AND rowid < ?4))
                         ORDER BY time DESC, rowid DESC LIMIT 1",
                        params![uid, pool, time, rowid],
                        |row| row.get(0),
                    )
                    .optional()?
                    .unwrap_or(POOL_START);
                // One already there is the user's own, and newer
                tx.execute(
                    "UPDATE OR IGNORE corrections SET anchor = ?4 WHERE uid = ?1 AND pool = ?2 AND anchor = ?3 AND place = 'after'",
                    params![uid, pool, rowid, earlier],
                )?;
                tx.execute("DELETE FROM corrections WHERE uid = ?1 AND pool = ?2 AND anchor = ?3", params![
                    uid, pool, rowid
                ])?;
            }
            dropped += stale.len();
        }
        tx.commit()?;
        Ok(dropped)
    }

    /// The account's corrections, by pool
    pub fn corrections(&self, uid: u32) -> rusqlite::Result<std::collections::HashMap<Pool, Corrections>> {
        let mut statement = self
            .conn
            .prepare("SELECT pool, anchor, place, pity5, pity4, guarantee5, guarantee4, outcome FROM corrections WHERE uid = ?1")?;
        let rows = statement.query_map([uid], |row| {
            let Some(pool) = known_pool(row, 0)? else {
                return Ok(None);
            };
            let place = match row.get::<_, String>(2)?.as_str() {
                "at" => Place::At,
                _ => Place::After,
            };
            let outcome = row.get::<_, Option<String>>(7)?.and_then(|outcome| match outcome.as_str() {
                "won" => Some(Outcome::Won),
                "lost" => Some(Outcome::Lost),
                "guaranteed" => Some(Outcome::Guaranteed),
                _ => None,
            });
            let correction = Correction {
                pity5: row.get(3)?,
                pity4: row.get(4)?,
                guarantee5: row.get(5)?,
                guarantee4: row.get(6)?,
                outcome,
            };
            Ok(Some((pool, (row.get::<_, i64>(1)?, place), correction)))
        })?;
        let mut corrections: std::collections::HashMap<Pool, Corrections> = Default::default();
        for row in rows {
            if let Some((pool, key, correction)) = row? {
                corrections.entry(pool).or_default().insert(key, correction);
            }
        }
        Ok(corrections)
    }

    /// Keeps a correction pinned to the pull in row `anchor` ([`POOL_START`] for before the first),
    /// in place of any there. An empty one removes it
    pub fn set_correction(&self, uid: u32, pool: Pool, anchor: i64, place: Place, correction: &Correction) -> rusqlite::Result<()> {
        if correction.is_empty() {
            self.conn.execute(
                "DELETE FROM corrections WHERE uid = ?1 AND pool = ?2 AND anchor = ?3 AND place = ?4",
                params![uid, pool.gacha_type(), anchor, place_str(place)],
            )?;
            return Ok(());
        }
        self.conn.execute(
            "INSERT OR REPLACE INTO corrections (uid, pool, anchor, place, pity5, pity4, guarantee5, guarantee4, outcome)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                uid,
                pool.gacha_type(),
                anchor,
                place_str(place),
                correction.pity5,
                correction.pity4,
                correction.guarantee5,
                correction.guarantee4,
                correction.outcome.and_then(outcome_str),
            ],
        )?;
        Ok(())
    }

    /// Keeps corrections pinned to pulls by the game's id, as an import has them. A pull that isn't
    /// kept is passed over, and one the user corrected already keeps the user's. Returns how many
    /// were kept
    pub fn add_corrections_by_id(&mut self, uid: u32, corrections: &[(Pool, i64, Place, Correction)]) -> rusqlite::Result<usize> {
        let tx = self.conn.transaction()?;
        let mut kept = 0;
        for (pool, id, place, correction) in corrections {
            let anchor: Option<i64> = tx
                .query_row("SELECT rowid FROM pulls WHERE uid = ?1 AND id = ?2", params![uid, id], |row| {
                    row.get(0)
                })
                .optional()?;
            let Some(anchor) = anchor else { continue };
            kept += tx.execute(
                "INSERT OR IGNORE INTO corrections (uid, pool, anchor, place, pity5, pity4, guarantee5, guarantee4, outcome)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    uid,
                    pool.gacha_type(),
                    anchor,
                    place_str(*place),
                    correction.pity5,
                    correction.pity4,
                    correction.guarantee5,
                    correction.guarantee4,
                    correction.outcome.and_then(outcome_str),
                ],
            )?;
        }
        tx.commit()?;
        Ok(kept)
    }

    #[cfg(test)]
    pub fn set_request_counter(&self, uid: u32, counter: u32) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT INTO accounts (uid, request_counter) VALUES (?1, ?2) ON CONFLICT (uid) DO UPDATE SET request_counter = ?2",
            params![uid, counter],
        )?;
        Ok(())
    }

    pub fn account(&self, uid: u32) -> rusqlite::Result<AccountState> {
        Ok(self
            .conn
            .query_row("SELECT request_counter, last_sync FROM accounts WHERE uid = ?1", [uid], |row| {
                Ok(AccountState {
                    request_counter: row.get(0)?,
                    last_sync: row.get::<_, Option<i64>>(1)?.map(from_second),
                })
            })
            .optional()?
            .unwrap_or_default())
    }

    pub fn set_synced(&self, uid: u32, at: Timestamp) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT INTO accounts (uid, last_sync) VALUES (?1, ?2) ON CONFLICT (uid) DO UPDATE SET last_sync = ?2",
            params![uid, at.as_second()],
        )?;
        Ok(())
    }

    /// Keeps what an account's login says: who plays it and how far they've reached. It makes the
    /// account known even before any warp of it is kept
    pub fn set_account_info(&self, uid: u32, info: &AccountInfo) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT INTO accounts (uid, nickname, level, world_level) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (uid) DO UPDATE SET nickname = ?2, level = ?3, world_level = ?4",
            params![uid, info.nickname, info.level, info.world_level],
        )?;
        Ok(())
    }

    /// Keeps the account's Trailblazer character id, which the capture has said and clients
    /// resolve from their game data. It's its own column, apart from the export's Trailblazer
    /// name, and only ever written when a capture has said the id
    pub fn set_trailblazer_id(&self, uid: u32, trailblazer_id: u32) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT INTO accounts (uid, trailblazer_id) VALUES (?1, ?2)
             ON CONFLICT (uid) DO UPDATE SET trailblazer_id = ?2",
            params![uid, trailblazer_id],
        )?;
        Ok(())
    }

    /// Keeps the account's whole export, and what it says about the account. The JSON and the
    /// columns it gives land together, so a partial save never leaves the two disagreeing
    pub fn save_export(&mut self, uid: u32, export: &Export, at: Timestamp) -> rusqlite::Result<()> {
        let tx = self.conn.transaction()?;
        let json = serde_json::to_string(export).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
        tx.execute(
            "INSERT INTO exports (uid, export, updated) VALUES (?1, ?2, ?3)
             ON CONFLICT (uid) DO UPDATE SET export = ?2, updated = ?3",
            params![uid, json, at.as_second()],
        )?;
        tx.execute(
            "INSERT INTO accounts (uid, trailblazer, stellar_jade, oneric_shard, credit, relics, light_cones, characters, materials, last_export)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT (uid) DO UPDATE SET trailblazer = ?2, stellar_jade = ?3, oneric_shard = ?4,
                                            credit = ?5, relics = ?6, light_cones = ?7, characters = ?8,
                                            materials = ?9, last_export = ?10",
            params![
                uid,
                export.metadata.trailblazer,
                export.gacha.stellar_jade,
                export.gacha.oneric_shards,
                export.materials.iter().find(|material| material.is_credit()).map(|material| material.count),
                export.relics.len() as i64,
                export.light_cones.len() as i64,
                export.characters.len() as i64,
                export.materials.len() as i64,
                at.as_second(),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Notes the account's gacha currency as it now stands, so a balance that moves after the export
    /// was saved is kept without rewriting it
    pub fn set_currency(&self, uid: u32, funds: GachaFunds, at: Timestamp) -> rusqlite::Result<()> {
        self.conn.execute(
            "INSERT INTO accounts (uid, stellar_jade, oneric_shard, last_export) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (uid) DO UPDATE SET stellar_jade = ?2, oneric_shard = ?3, last_export = ?4",
            params![uid, funds.stellar_jade, funds.oneric_shards, at.as_second()],
        )?;
        Ok(())
    }

    /// The account's saved export, as the optimizer's JSON. None until an export of it has been kept
    pub fn export_json(&self, uid: u32) -> rusqlite::Result<Option<String>> {
        self.conn
            .query_row("SELECT export FROM exports WHERE uid = ?1", [uid], |row| row.get(0))
            .optional()
    }

    /// Every account whose login or saved export has been kept, newest export first. What a previous
    /// run left of an account is read back when this one starts, so an account stands where it last
    /// stood before its login arrives
    pub fn export_states(&self) -> rusqlite::Result<Vec<(u32, ExportState)>> {
        let mut rows = self.conn.prepare(
            "SELECT uid, nickname, level, world_level, trailblazer, stellar_jade, oneric_shard, credit,
                    relics, light_cones, characters, materials, last_export
             FROM accounts WHERE nickname IS NOT NULL OR last_export IS NOT NULL ORDER BY last_export DESC",
        )?;
        Ok(rows
            .query_map([], |row| Ok((row.get::<_, u32>(0)?, export_state_from(row, 1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// What an account's login and saved export say about it, or nothing when neither has been kept
    pub fn export_state(&self, uid: u32) -> rusqlite::Result<Option<ExportState>> {
        Ok(self
            .conn
            .query_row(
                "SELECT nickname, level, world_level, trailblazer, stellar_jade, oneric_shard, credit,
                        relics, light_cones, characters, materials, last_export FROM accounts WHERE uid = ?1",
                [uid],
                |row| export_state_from(row, 0),
            )
            .optional()?)
    }

    /// Keeps what banners feature. A banner's list from the game replaces one pieced together
    pub fn save_banners(&mut self, banners: &[Banner]) -> rusqlite::Result<()> {
        let tx = self.conn.transaction()?;
        for banner in banners {
            tx.execute(
                "INSERT INTO banners (gacha_id, rate_up, begin, end) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (gacha_id) DO UPDATE SET rate_up = ?2, begin = ?3, end = ?4",
                params![
                    banner.gacha_id,
                    serde_json::to_string(&banner.rate_up).unwrap_or_default(),
                    banner.begin.as_second(),
                    // 0 for no end
                    banner.end.map_or(0, |end| end.as_second())
                ],
            )?;
        }
        tx.commit()
    }

    /// Adds banners from a list made elsewhere ([`super::baked`]). They don't replace what the
    /// game described, only banners pieced together from outcomes, keeping what those give on a
    /// lost 50/50
    pub fn add_known_banners(&mut self, banners: &[Banner]) -> rusqlite::Result<()> {
        let tx = self.conn.transaction()?;
        for banner in banners {
            tx.execute(
                "INSERT INTO banners (gacha_id, rate_up, begin, end) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (gacha_id) DO UPDATE SET rate_up = ?2, begin = ?3, end = ?4 WHERE begin IS NULL",
                params![
                    banner.gacha_id,
                    serde_json::to_string(&banner.rate_up).unwrap_or_default(),
                    banner.begin.as_second(),
                    // 0 for no end
                    banner.end.map_or(0, |end| end.as_second())
                ],
            )?;
        }
        tx.commit()
    }

    /// Adds what outcomes in a backup tell about banners. A banner the game described keeps its
    /// own list of what it features, but learns what it gives on a lost 50/50
    pub fn add_rate_ups(&mut self, rate_ups: &RateUps) -> rusqlite::Result<()> {
        let known = self.rate_ups()?;
        let tx = self.conn.transaction()?;
        let json = |items: &mut dyn Iterator<Item = &u32>| {
            let mut all: Vec<u32> = items.copied().collect();
            all.sort_unstable();
            all.dedup();
            serde_json::to_string(&all).unwrap_or_default()
        };
        for (gacha_id, learned) in rate_ups {
            let before = known.get(gacha_id).cloned().unwrap_or_default();
            let items = json(&mut before.items.iter().chain(&learned.items));
            let off = json(&mut before.not.iter().chain(&learned.not));
            tx.execute(
                "INSERT INTO banners (gacha_id, rate_up, off) VALUES (?1, ?2, ?3)
                 ON CONFLICT (gacha_id) DO UPDATE SET off = ?3, rate_up = CASE WHEN begin IS NULL THEN ?2 ELSE rate_up END",
                params![gacha_id, items, off],
            )?;
        }
        tx.commit()
    }

    /// Banners the game or the baked list described that began by `now`, ended or not
    pub fn begun_banners(&self, now: Timestamp) -> rusqlite::Result<Vec<Banner>> {
        let mut statement = self.conn.prepare(
            "SELECT gacha_id, rate_up, begin, end FROM banners
             WHERE begin IS NOT NULL AND begin <= ?1 ORDER BY gacha_id",
        )?;
        statement
            .query_map([now.as_second()], |row| {
                Ok(Banner {
                    gacha_id: row.get(0)?,
                    rate_up: serde_json::from_str(&row.get::<_, String>(1)?).unwrap_or_default(),
                    begin: from_second(row.get(2)?),
                    end: Some(row.get::<_, i64>(3)?).filter(|&end| end != 0).map(from_second),
                })
            })?
            .collect()
    }

    /// Every banner the database knows, begun or not, by gacha id
    pub fn banners(&self) -> rusqlite::Result<Vec<StoredBanner>> {
        let mut statement = self
            .conn
            .prepare("SELECT gacha_id, rate_up, off, begin, end FROM banners ORDER BY gacha_id")?;
        statement
            .query_map([], |row| {
                let list = |column: usize| -> rusqlite::Result<Vec<u32>> {
                    let text: String = row.get(column)?;
                    Ok(serde_json::from_str(&text).unwrap_or_default())
                };
                Ok(StoredBanner {
                    gacha_id: row.get(0)?,
                    rate_up: list(1)?,
                    off: list(2)?,
                    begin: row.get::<_, Option<i64>>(3)?.map(from_second),
                    // 0, or nothing at all, for a banner that doesn't end
                    end: match row.get::<_, Option<i64>>(4)? {
                        Some(end) if end != 0 => Some(from_second(end)),
                        _ => None,
                    },
                })
            })?
            .collect()
    }

    pub fn rate_ups(&self) -> rusqlite::Result<RateUps> {
        let mut statement = self.conn.prepare("SELECT gacha_id, rate_up, off FROM banners")?;
        let list = |text: String| serde_json::from_str::<Vec<u32>>(&text).unwrap_or_default().into_iter().collect();
        statement
            .query_map([], |row| {
                Ok((row.get(0)?, Featured {
                    items: list(row.get(1)?),
                    not: list(row.get(2)?),
                }))
            })?
            .collect()
    }

    /// Records one change to the account's accounting: `kind` says what changed — a pull, a
    /// currency, an item — and `detail` carries the change as JSON. Append-only: the row stays,
    /// so what became of the account can still be read back after it has moved on
    pub fn record_accounting(&self, uid: u32, at: Timestamp, kind: &str, detail: &serde_json::Value) -> rusqlite::Result<()> {
        self.conn
            .execute("INSERT INTO accounting (uid, time, kind, detail) VALUES (?1, ?2, ?3, ?4)", params![
                uid,
                at.as_second(),
                kind,
                detail.to_string()
            ])?;
        Ok(())
    }

    /// What the accounting holds of an account — the changes from `since` on, of one `kind`, or
    /// all of them, oldest first, the first `limit` of those (all of them when `limit` is `None`)
    pub fn accounting(
        &self,
        uid: u32,
        since: Option<Timestamp>,
        kind: Option<&str>,
        limit: Option<usize>,
    ) -> rusqlite::Result<Vec<AccountingRow>> {
        // SQLite reads `LIMIT -1` as no limit, so an absent `limit` asks for every row that matches
        let limit = limit.map_or(-1, |limit| limit as i64);
        // A currency row's delta is what moved it: this balance minus the one before it, read off
        // all the account's rows. The delta is computed in the CTE, before `since` and `kind`
        // narrow what comes back, so the first row `since` keeps still reads its delta off the row
        // `since` left behind
        let mut statement = self.conn.prepare(
            "WITH changes AS (
                 SELECT time, rowid, kind, detail,
                        CASE WHEN kind = 'currency' THEN
                            json_extract(detail, '$.balance')
                                - lag(json_extract(detail, '$.balance'))
                                      over (partition by json_extract(detail, '$.name') order by time, rowid)
                        END AS delta
                 FROM accounting
                 WHERE uid = ?1
             )
             SELECT time, kind, detail, delta
             FROM changes
             WHERE (?2 IS NULL OR time >= ?2) AND (?3 IS NULL OR kind = ?3)
             ORDER BY time, rowid
             LIMIT ?4",
        )?;
        statement
            .query_map(params![uid, since.map(|at| at.as_second()), kind, limit], |row| {
                Ok(AccountingRow {
                    time: from_second(row.get(0)?),
                    kind: row.get(1)?,
                    detail: serde_json::from_str(&row.get::<_, String>(2)?).unwrap_or_default(),
                    delta: row.get(3)?,
                })
            })?
            .collect()
    }

    /// Keeps the account's relics as the capture has seen them: each one's whole self, sub stats
    /// and all. A relic seen again is the account's, even if it was once flagged lost
    pub fn save_relics(&self, uid: u32, relics: &[fribbels::Relic]) -> rusqlite::Result<()> {
        for relic in relics {
            let json = serde_json::to_string(relic).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            self.conn.execute(
                "INSERT INTO relics (uid, relic_id, data, deleted) VALUES (?1, ?2, ?3, 0)
                 ON CONFLICT (uid, relic_id) DO UPDATE SET data = ?3, deleted = 0",
                params![uid, relic._uid, json],
            )?;
        }
        Ok(())
    }

    /// Flags the account's relics as lost. The rows stay, so what was lost can still be rebuilt
    pub fn delete_relics(&self, uid: u32, relic_ids: &[u32]) -> rusqlite::Result<()> {
        let mut statement = self
            .conn
            .prepare("UPDATE relics SET deleted = 1 WHERE uid = ?1 AND relic_id = ?2")?;
        for relic_id in relic_ids {
            statement.execute(params![uid, relic_id])?;
        }
        Ok(())
    }

    /// Keeps the account's light cones as the capture has seen them: each one's whole self, sub
    /// stats and all. A light cone seen again is the account's, even if it was once flagged lost
    pub fn save_light_cones(&self, uid: u32, light_cones: &[fribbels::LightCone]) -> rusqlite::Result<()> {
        for light_cone in light_cones {
            let json = serde_json::to_string(light_cone).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            self.conn.execute(
                "INSERT INTO light_cones (uid, light_cone_id, data, deleted) VALUES (?1, ?2, ?3, 0)
                 ON CONFLICT (uid, light_cone_id) DO UPDATE SET data = ?3, deleted = 0",
                params![uid, light_cone._uid, json],
            )?;
        }
        Ok(())
    }

    /// Flags the account's light cones as lost. The rows stay, so what was lost can still be rebuilt
    pub fn delete_light_cones(&self, uid: u32, light_cone_ids: &[u32]) -> rusqlite::Result<()> {
        let mut statement = self
            .conn
            .prepare("UPDATE light_cones SET deleted = 1 WHERE uid = ?1 AND light_cone_id = ?2")?;
        for light_cone_id in light_cone_ids {
            statement.execute(params![uid, light_cone_id])?;
        }
        Ok(())
    }

    /// Everything the held-items tables keep of an account's relics, lost ones included: each
    /// relic's whole self as JSON, and whether the account has flagged it lost. What a later
    /// export reads to rebuild what the account holds or has lost
    pub fn held_relics(&self, uid: u32) -> rusqlite::Result<Vec<(String, bool)>> {
        let mut statement = self
            .conn
            .prepare("SELECT data, deleted != 0 FROM relics WHERE uid = ?1 ORDER BY relic_id")?;
        statement.query_map([uid], |row| Ok((row.get(0)?, row.get(1)?)))?.collect()
    }

    /// Everything the held-items tables keep of an account's light cones, lost ones included, the
    /// same way the relics' are kept
    pub fn held_light_cones(&self, uid: u32) -> rusqlite::Result<Vec<(String, bool)>> {
        let mut statement = self
            .conn
            .prepare("SELECT data, deleted != 0 FROM light_cones WHERE uid = ?1 ORDER BY light_cone_id")?;
        statement.query_map([uid], |row| Ok((row.get(0)?, row.get(1)?)))?.collect()
    }
}

fn place_str(place: Place) -> &'static str {
    match place {
        Place::At => "at",
        Place::After => "after",
    }
}

fn outcome_str(outcome: Outcome) -> Option<&'static str> {
    match outcome {
        Outcome::Won => Some("won"),
        Outcome::Lost => Some("lost"),
        Outcome::Guaranteed => Some("guaranteed"),
        Outcome::Unknown | Outcome::None => None,
    }
}

/// A column's pool, `None` (with a warning) for a warp type this version doesn't know
fn known_pool(row: &Row, column: usize) -> rusqlite::Result<Option<Pool>> {
    let gacha_type: u32 = row.get(column)?;
    let pool = Pool::from_gacha_type(gacha_type);
    if pool.is_none() {
        tracing::warn!(gacha_type, "left out a pull from a warp type this version doesn't know");
    }
    Ok(pool)
}

fn load_pulls(conn: &Connection, uid: u32) -> rusqlite::Result<Vec<Pull>> {
    let mut statement = conn
        .prepare("SELECT id, pool, gacha_id, item_id, rarity, time, request_no, batch_index, sources, rowid FROM pulls WHERE uid = ?1")?;
    let rows = statement.query_map([uid], |row| {
        let Some(pool) = known_pool(row, 1)? else {
            return Ok(None);
        };
        Ok(Some(Pull {
            id: row.get(0)?,
            uid,
            pool,
            gacha_id: row.get(2)?,
            item_id: row.get(3)?,
            rarity: row.get(4)?,
            time: from_second(row.get(5)?),
            request_no: row.get(6)?,
            batch_index: row.get(7)?,
            sources: Sources::from_bits_retain(row.get(8)?),
            row: Some(row.get(9)?),
        }))
    })?;
    rows.filter_map(Result::transpose).collect()
}

/// Numbers the pulls of each request by their ids, where the capture didn't: neither the game's
/// history nor a backup says where a pull came in its request. All of the account's pulls are
/// looked at, since a request can be split over two imports, and earlier versions left them at 0
fn number_batches(tx: &Transaction, uid: u32) -> rusqlite::Result<()> {
    let pulls = load_pulls(tx, uid)?;
    let mut update = tx.prepare("UPDATE pulls SET batch_index = ?2 WHERE rowid = ?1")?;
    for group in reconcile::group_requests(&pulls) {
        for (index, &i) in group.iter().enumerate() {
            let pull = &pulls[i];
            if pull.request_no.is_none() && pull.batch_index as usize != index {
                update.execute(params![pull.row, index as u8])?;
            }
        }
    }
    Ok(())
}

/// What an `accounts` row says about its export, `first` being the column the first of its export
/// columns sits at
fn export_state_from(row: &Row, first: usize) -> rusqlite::Result<ExportState> {
    Ok(ExportState {
        nickname: row.get(first)?,
        level: row.get(first + 1)?,
        world_level: row.get(first + 2)?,
        trailblazer: row.get(first + 3)?,
        // Funds are only known once both balances have arrived
        funds: match (row.get::<_, Option<u32>>(first + 4)?, row.get::<_, Option<u32>>(first + 5)?) {
            (Some(stellar_jade), Some(oneric_shards)) => Some(GachaFunds {
                stellar_jade,
                oneric_shards,
            }),
            _ => None,
        },
        credit: row.get(first + 6)?,
        relics: row.get::<_, Option<i64>>(first + 7)?.map(|num| num as usize),
        light_cones: row.get::<_, Option<i64>>(first + 8)?.map(|num| num as usize),
        characters: row.get::<_, Option<i64>>(first + 9)?.map(|num| num as usize),
        materials: row.get::<_, Option<i64>>(first + 10)?.map(|num| num as usize),
        last_export: row.get::<_, Option<i64>>(first + 11)?.map(from_second),
    })
}

/// Gives live pulls that `fresh` history pulls turn out to be their ids, and takes those pulls
/// out of `fresh`. Returns the confirmed pulls, as the history has them
fn confirm_live(tx: &Transaction, uid: u32, fresh: &mut Vec<Pull>, from: Sources) -> rusqlite::Result<Vec<Pull>> {
    if fresh.is_empty() {
        return Ok(Vec::new());
    }
    // Live pulls without an id, in the order they were made: by counter, those without one last
    let mut statement = tx.prepare(
        "SELECT rowid, gacha_id, item_id, time, request_no FROM pulls WHERE uid = ?1 AND id IS NULL
         ORDER BY request_no IS NULL, request_no, time, batch_index",
    )?;
    let live: Vec<LiveRow> = statement
        .query_map([uid], |row| {
            Ok(LiveRow {
                rowid: row.get(0)?,
                gacha_id: row.get(1)?,
                item_id: row.get(2)?,
                time: from_second(row.get(3)?),
                request_no: row.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    drop(statement);

    let pairs = reconcile::confirm(&live, fresh);
    let mut used = HashSet::new();
    let mut confirmed = Vec::with_capacity(pairs.len());
    for &(l, h) in &pairs {
        let pull = &fresh[h];
        tx.execute(
            "UPDATE pulls SET id = ?2, time = ?3, rarity = ?4, sources = sources | ?5 WHERE rowid = ?1",
            params![live[l].rowid, pull.id, pull.time.as_second(), pull.rarity, from.bits()],
        )?;
        confirmed.push(pull.clone());
        used.insert(h);
    }
    let mut index = 0;
    fresh.retain(|_| {
        let keep = !used.contains(&index);
        index += 1;
        keep
    });
    Ok(confirmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    const UID: u32 = 602857786;

    fn history(id: i64, gacha_id: u32, item_id: u32, time: i64) -> Pull {
        Pull {
            id: Some(id),
            uid: UID,
            pool: Pool::from_gacha_id(gacha_id).unwrap(),
            gacha_id,
            item_id,
            rarity: 3,
            time: from_second(time),
            request_no: None,
            batch_index: 0,
            sources: Sources::API,
            row: None,
        }
    }

    /// A request the capture saw, of 3 stars
    fn live(request_no: u32, gacha_id: u32, items: Vec<u32>, time: i64) -> fribbels::Pull {
        fribbels::Pull {
            gacha_id,
            request_no: Some(request_no),
            captured_at: from_second(time),
            banner: None,
            items: items
                .into_iter()
                .map(|item_id| fribbels::PulledItem { item_id, rarity: Some(3) })
                .collect(),
        }
    }

    /// Each pull's request number and place in its request, in the order they were made
    fn requests(store: &Store) -> Vec<(Option<u32>, u8)> {
        let mut pulls = store.pulls(UID).unwrap();
        pulls.sort_by_key(Pull::sort_key);
        pulls.iter().map(|p| (p.request_no, p.batch_index)).collect()
    }

    /// `count` pulls of one request, ids following `first`
    fn ten_pull(first: i64, count: i64, time: i64) -> Vec<Pull> {
        (0..count).map(|n| history(first + n * 100, 2005, 20000 + n as u32, time)).collect()
    }

    const FIRST: i64 = 1777245000000100086;

    #[test]
    fn imported_requests_are_numbered_even_when_split_over_imports() {
        let mut store = Store::open_in_memory().unwrap();
        let mut pulls = ten_pull(FIRST, 10, 1_777_245_000);
        // A single pull a minute later
        pulls.push(history(FIRST + 5000, 2005, 20000, 1_777_245_060));
        store.merge_history(UID, &pulls[4..], Sources::API).unwrap();
        store.merge_history(UID, &pulls, Sources::SRS).unwrap();
        let expected: Vec<(Option<u32>, u8)> = (0..10).chain([0]).map(|index| (None, index)).collect();
        assert_eq!(requests(&store), expected);
    }

    #[test]
    fn pulls_kept_by_an_earlier_version_are_numbered_by_the_next_import() {
        let mut store = Store::open_in_memory().unwrap();
        let pulls = ten_pull(FIRST, 3, 1_777_245_000);
        store.merge_history(UID, &pulls, Sources::SRS).unwrap();
        store.conn.execute("UPDATE pulls SET batch_index = 0", []).unwrap();
        store.merge_history(UID, &pulls[..1], Sources::API).unwrap();
        assert_eq!(requests(&store), [(None, 0), (None, 1), (None, 2)]);
    }

    #[test]
    fn an_import_keeps_the_requests_it_knows() {
        let mut pulls = ten_pull(FIRST, 3, 1_777_245_000);
        let without = pulls.clone();
        for (index, pull) in pulls.iter_mut().enumerate() {
            pull.request_no = Some(1576);
            pull.batch_index = index as u8;
        }
        let expected = [(Some(1576), 0), (Some(1576), 1), (Some(1576), 2)];

        let mut empty = Store::open_in_memory().unwrap();
        empty.merge_history(UID, &pulls, Sources::CSV).unwrap();
        assert_eq!(requests(&empty), expected);

        // Pulls the history gave already learn theirs, and a later import without them forgets none
        let mut synced = Store::open_in_memory().unwrap();
        synced.merge_history(UID, &without, Sources::API).unwrap();
        synced.merge_history(UID, &pulls, Sources::CSV).unwrap();
        synced.merge_history(UID, &without, Sources::API).unwrap();
        assert_eq!(requests(&synced), expected);
    }

    #[test]
    fn a_request_number_already_taken_loses_no_pulls() {
        let mut store = Store::open_in_memory().unwrap();
        let mut pulls = ten_pull(FIRST, 3, 1_777_245_000);
        for pull in &mut pulls {
            pull.request_no = Some(1576);
        }
        let merged = store.merge_history(UID, &pulls, Sources::CSV).unwrap();
        assert_eq!(merged.added, 3);
        assert_eq!(requests(&store), [(Some(1576), 0), (None, 1), (None, 2)]);

        // The capture then sees another request with that number
        assert!(store.record_live(UID, &live(1576, 2005, vec![20005], 1_777_300_000)).unwrap());
        assert_eq!(requests(&store).last(), Some(&(None, 0)));
    }

    #[test]
    fn live_pulls_get_their_ids_when_the_history_catches_up() {
        let mut store = Store::open_in_memory().unwrap();
        assert!(store.record_live(UID, &live(1576, 2142, vec![20011], 1000)).unwrap());
        assert!(store.record_live(UID, &live(1577, 1001, vec![20000], 1010)).unwrap());
        // Seeing a request twice keeps it once
        assert!(!store.record_live(UID, &live(1577, 1001, vec![20000], 1010)).unwrap());
        assert_eq!(store.unconfirmed(UID).unwrap(), 2);

        let merged = store
            .merge_history(
                UID,
                &[
                    history(1777245000000100086, 1001, 20005, 900),
                    history(1777245000000200086, 2142, 20011, 1001),
                    history(1777245000000300086, 1001, 20000, 1011),
                ],
                Sources::API,
            )
            .unwrap();
        assert_eq!((merged.added, merged.confirmed), (1, 2));
        // The confirmed pulls come back as the history has them, so the merge can tell of them
        let mut ids: Vec<i64> = merged.confirmed_pulls.iter().filter_map(|pull| pull.id).collect();
        ids.sort_unstable();
        assert_eq!(ids, [1777245000000200086, 1777245000000300086]);
        assert_eq!(store.unconfirmed(UID).unwrap(), 0);

        let pulls = store.pulls(UID).unwrap();
        assert_eq!(pulls.len(), 3);
        let confirmed = pulls.iter().find(|p| p.request_no == Some(1577)).unwrap();
        assert_eq!(confirmed.id, Some(1777245000000300086));
        assert_eq!(confirmed.sources, Sources::LIVE | Sources::API);
        assert_eq!(store.account(UID).unwrap().request_counter, Some(1577));

        // The same history again changes nothing
        let again = store
            .merge_history(UID, &[history(1777245000000300086, 1001, 20000, 1011)], Sources::API)
            .unwrap();
        assert_eq!(again, Merged::default());
    }

    #[test]
    fn a_counter_that_goes_back_is_not_taken_for_a_kept_request() {
        let mut store = Store::open_in_memory().unwrap();
        assert!(store.record_live(UID, &live(1576, 2142, vec![20011], 1000)).unwrap());
        // The same number on another banner, much later: the counter started over
        assert!(
            store
                .record_live(UID, &live(1576, 1001, vec![20000], 1000 + 2 * SAME_REQUEST_WITHIN.as_secs()))
                .unwrap()
        );
        // And lower than the last one
        assert!(
            store
                .record_live(UID, &live(12, 1001, vec![20001], 1000 + 3 * SAME_REQUEST_WITHIN.as_secs()))
                .unwrap()
        );
        assert_eq!(store.unconfirmed(UID).unwrap(), 3);
        // The counter stays where it was
        assert_eq!(store.account(UID).unwrap().request_counter, Some(1576));
        // The first request again is still kept once
        assert!(!store.record_live(UID, &live(1576, 2142, vec![20011], 1005)).unwrap());
    }

    #[test]
    fn two_accounts_can_have_the_same_pull_id() {
        let mut store = Store::open_in_memory().unwrap();
        let other = UID + 100;
        store.merge_history(UID, &[history(100086, 1001, 20000, 5)], Sources::API).unwrap();
        let theirs = Pull {
            uid: other,
            ..history(100086, 1001, 20001, 5)
        };
        assert_eq!(store.merge_history(other, &[theirs], Sources::API).unwrap().added, 1);
        assert_eq!(store.pulls(UID).unwrap()[0].item_id, 20000);
        assert_eq!(store.pulls(other).unwrap()[0].item_id, 20001);
    }

    #[test]
    fn live_pulls_the_history_never_recognized_are_dropped() {
        let mut store = Store::open_in_memory().unwrap();
        store.record_live(UID, &live(1, 1001, vec![20000], 1000)).unwrap();
        store.record_live(UID, &live(2, 2142, vec![20011], 1000)).unwrap();
        store.record_live(UID, &live(3, 1001, vec![20001], 9000)).unwrap();
        // Only the pools synced, and only what's older than the history
        assert_eq!(store.drop_stale_live(UID, &[Pool::Standard], from_second(5000)).unwrap(), 1);
        assert_eq!(store.unconfirmed(UID).unwrap(), 2);
    }

    #[test]
    fn a_version_1_database_gains_corrections() {
        let old = Connection::open_in_memory().unwrap();
        old.execute_batch(SCHEMA).unwrap();
        old.pragma_update(None, "user_version", 1).unwrap();
        let store = Store::setup(old).unwrap();
        let set = Correction {
            pity5: Some(40),
            ..Default::default()
        };
        store.set_correction(UID, Pool::Character, POOL_START, Place::After, &set).unwrap();
        assert_eq!(store.corrections(UID).unwrap()[&Pool::Character][&(POOL_START, Place::After)], set);
        store
            .set_correction(UID, Pool::Character, POOL_START, Place::After, &Correction::default())
            .unwrap();
        assert!(store.corrections(UID).unwrap().is_empty());
    }

    #[test]
    fn a_correction_after_a_dropped_live_pull_moves_to_the_pull_before() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .merge_history(UID, &[history(1777245000000100086, 1001, 20000, 1000)], Sources::API)
            .unwrap();
        store.record_live(UID, &live(7, 1001, vec![20001], 2000)).unwrap();
        let pulls = store.pulls(UID).unwrap();
        let (kept, live) = (
            pulls.iter().find(|p| p.id.is_some()).unwrap(),
            pulls.iter().find(|p| p.id.is_none()).unwrap(),
        );
        let set = Correction {
            pity5: Some(40),
            ..Default::default()
        };
        store
            .set_correction(UID, Pool::Standard, live.row.unwrap(), Place::After, &set)
            .unwrap();
        assert_eq!(store.drop_stale_live(UID, &[Pool::Standard], from_second(5000)).unwrap(), 1);
        let corrections = store.corrections(UID).unwrap();
        assert_eq!(corrections[&Pool::Standard][&(kept.row.unwrap(), Place::After)], set);
    }

    #[test]
    fn corrections_from_an_import_are_pinned_by_id_and_leave_the_users_alone() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .merge_history(UID, &[history(1777245000000100086, 2005, 1006, 1000)], Sources::SRS)
            .unwrap();
        let row = store.pulls(UID).unwrap()[0].row.unwrap();
        let at = |pity5| Correction {
            pity5: Some(pity5),
            ..Default::default()
        };
        store.set_correction(UID, Pool::Character, row, Place::At, &at(80)).unwrap();
        let imported = [
            (Pool::Character, 1777245000000100086, Place::At, at(75)),
            (Pool::Character, 1777245000000200086, Place::At, at(10)),
        ];
        assert_eq!(store.add_corrections_by_id(UID, &imported).unwrap(), 0);
        assert_eq!(store.corrections(UID).unwrap()[&Pool::Character][&(row, Place::At)], at(80));
    }

    #[test]
    fn known_banners_fill_in_but_dont_replace_the_games() {
        let mut store = Store::open_in_memory().unwrap();
        let banner = |gacha_id, rate_up: Vec<u32>| Banner {
            gacha_id,
            begin: from_second(1000),
            end: Some(from_second(2000)),
            rate_up,
        };
        store.save_banners(&[banner(2142, vec![1511])]).unwrap();
        store
            .add_rate_ups(&RateUps::from([(2005, Featured {
                items: [1006].into(),
                not: [1003].into(),
            })]))
            .unwrap();
        store
            .add_known_banners(&[banner(2142, vec![1]), banner(2005, vec![1006, 1002])])
            .unwrap();
        let known = store.rate_ups().unwrap();
        assert_eq!(known[&2142].items, [1511].into());
        assert_eq!(known[&2005].items, [1006, 1002].into());
        assert_eq!(known[&2005].not, [1003].into());
        assert_eq!(store.begun_banners(from_second(1500)).unwrap().len(), 2);
    }

    #[test]
    fn a_database_from_a_newer_version_is_refused() {
        let newer = Connection::open_in_memory().unwrap();
        newer.pragma_update(None, "user_version", SCHEMA_VERSION + 1).unwrap();
        assert!(Store::setup(newer).is_err());
    }

    #[test]
    fn a_backup_marks_pulls_it_also_has() {
        let mut store = Store::open_in_memory().unwrap();
        store.merge_history(UID, &[history(100086, 1001, 20000, 5)], Sources::API).unwrap();
        let merged = store
            .merge_history(
                UID,
                &[history(100086, 1001, 20000, 5), history(99986, 1001, 20001, 4)],
                Sources::SRS,
            )
            .unwrap();
        assert_eq!(merged.added, 1);
        let pulls = store.pulls(UID).unwrap();
        assert!(pulls.iter().any(|p| p.sources == Sources::API | Sources::SRS));
        assert_eq!(store.history_ids(UID).unwrap().len(), 1);
    }

    #[test]
    fn keys_and_banners_are_kept() {
        let mut store = Store::open_in_memory().unwrap();
        let key = HistoryKey::for_account(UID, "secret".into());
        store.set_authkey(UID, &key, KeyOrigin::Link, from_second(100)).unwrap();
        let stored = store.authkey(UID).unwrap().unwrap();
        assert_eq!((stored.key, stored.origin), (key, KeyOrigin::Link));
        // A key alone makes an account
        assert_eq!(store.accounts().unwrap(), vec![UID]);
        store.delete_authkey(UID).unwrap();
        assert_eq!(store.authkey(UID).unwrap(), None);

        let mut from_backup = RateUps::new();
        from_backup.insert(2116, Featured {
            items: HashSet::from([1214]),
            not: HashSet::from([21002]),
        });
        store.add_rate_ups(&from_backup).unwrap();
        store
            .save_banners(&[Banner {
                gacha_id: 2142,
                begin: from_second(1),
                end: Some(from_second(2)),
                rate_up: vec![1506],
            }])
            .unwrap();
        let rate_ups = store.rate_ups().unwrap();
        assert!(rate_ups[&2116].items.contains(&1214));
        assert!(rate_ups[&2116].not.contains(&21002));
        assert!(rate_ups[&2142].items.contains(&1506));
    }

    #[test]
    fn a_refused_key_stays_marked_until_a_new_one_replaces_it() {
        // A database from version 4 — the version before refused_at — migrates forward to it
        let old = Connection::open_in_memory().unwrap();
        old.execute_batch(&format!("{SCHEMA} {CORRECTIONS} {EXPORTS} {TRAILBLAZER_ID}"))
            .unwrap();
        old.pragma_update(None, "user_version", 4).unwrap();
        let store = Store::setup(old).unwrap();

        let key = HistoryKey::for_account(UID, "secret".into());
        store.set_authkey(UID, &key, KeyOrigin::Capture, from_second(100)).unwrap();
        assert_eq!(store.authkey(UID).unwrap().unwrap().refused_at, None);

        // The game refuses it: the key stays, marked, and a new one replaces it unmarked
        store.refuse_authkey(UID, from_second(200)).unwrap();
        let refused = store.authkey(UID).unwrap().unwrap();
        assert_eq!(
            (refused.key, refused.origin, refused.refused_at),
            (key.clone(), KeyOrigin::Capture, Some(from_second(200)))
        );
        store.set_authkey(UID, &key, KeyOrigin::Link, from_second(300)).unwrap();
        let replaced = store.authkey(UID).unwrap().unwrap();
        assert_eq!((replaced.origin, replaced.refused_at), (KeyOrigin::Link, None));
    }

    #[test]
    fn a_version_five_database_gains_the_v6_tables() {
        // A database from version 5 — the version before accounting — migrates forward to it
        let old = Connection::open_in_memory().unwrap();
        old.execute_batch(&format!("{SCHEMA} {CORRECTIONS} {EXPORTS} {TRAILBLAZER_ID} {REFUSED_AT}"))
            .unwrap();
        old.pragma_update(None, "user_version", 5).unwrap();
        let store = Store::setup(old).unwrap();

        // The accounting table takes a row and reads it back
        store
            .record_accounting(UID, from_second(100), "pull", &serde_json::json!({"gacha_id": 3021, "num": 10}))
            .unwrap();
        let rows = store.accounting(UID, None, None, None).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, "pull");
        assert_eq!(rows[0].detail, serde_json::json!({"gacha_id": 3021, "num": 10}));

        // So do the held-items tables
        store
            .save_relics(UID, &[fribbels::Relic {
                _uid: 7,
                ..Default::default()
            }])
            .unwrap();
        store
            .save_light_cones(UID, &[fribbels::LightCone {
                _uid: 9,
                ..Default::default()
            }])
            .unwrap();
    }

    #[test]
    fn the_accounting_is_appended_and_read_back_by_since_kind_and_limit() {
        let store = Store::open_in_memory().unwrap();

        let pull = serde_json::json!({"gacha_id": 3021, "num": 10, "request_no": 1});
        let first_jade = serde_json::json!({"name": "stellar jade", "balance": 4000});
        let spent_jade = serde_json::json!({"name": "stellar jade", "balance": 2400});
        let lost_relic = serde_json::json!({"id": 7});
        store.record_accounting(UID, from_second(100), "currency", &first_jade).unwrap();
        store.record_accounting(UID, from_second(200), "pull", &pull).unwrap();
        store.record_accounting(UID, from_second(300), "currency", &spent_jade).unwrap();
        store.record_accounting(UID, from_second(400), "relic", &lost_relic).unwrap();
        // Another account's change doesn't mix in
        store
            .record_accounting(UID + 1, from_second(500), "pull", &serde_json::json!({"gacha_id": 1, "num": 1}))
            .unwrap();

        let all = store.accounting(UID, None, None, None).unwrap();
        assert_eq!(all.len(), 4);
        assert_eq!(all[0].time, from_second(100));
        assert_eq!(all[0].kind, "currency");
        // The detail reads back as the JSON that went in
        assert_eq!(all[0].detail, first_jade);
        assert_eq!(all[1].detail, pull);
        assert_eq!(all[2].detail, spent_jade);
        assert_eq!(all[3].detail, lost_relic);
        // A currency's delta is the balance it moved from: the first row of a currency has none,
        // the second carries the spend, and nothing else does
        assert_eq!(all[0].delta, None);
        assert_eq!(all[1].delta, None);
        assert_eq!(all[2].delta, Some(-1600));
        assert_eq!(all[3].delta, None);

        // `since` keeps the changes from that time on
        let since = store.accounting(UID, Some(from_second(200)), None, None).unwrap();
        assert_eq!(since.len(), 3);
        // The first currency row `since` keeps still reads its delta off the row `since` left behind
        assert_eq!(since[0].detail, pull);
        assert_eq!(since[1].delta, Some(-1600));

        // `kind` keeps one kind
        let pulls = store.accounting(UID, None, Some("pull"), None).unwrap();
        assert_eq!(pulls.len(), 1);
        assert_eq!(pulls[0].detail, pull);

        // `limit` keeps the first of those
        let first = store.accounting(UID, None, None, Some(2)).unwrap();
        assert_eq!(first.len(), 2);
        assert_eq!(first[1].time, from_second(200));
    }

    #[test]
    fn a_lost_relic_stays_whole_for_a_later_export() {
        let store = Store::open_in_memory().unwrap();
        let relic = fribbels::Relic {
            _uid: 7,
            substats: vec![fribbels::Substat {
                key: "ATK%".into(),
                value: 5.4,
                count: 1,
                step: 0,
            }],
            ..Default::default()
        };
        store.save_relics(UID, &[relic.clone()]).unwrap();

        // The account loses it: the row stays, flagged, holding the relic's whole self
        store.delete_relics(UID, &[7]).unwrap();
        let (data, deleted): (String, i64) = store
            .conn
            .query_row(
                "SELECT data, deleted FROM relics WHERE uid = ?1 AND relic_id = ?2",
                params![UID, 7],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(deleted, 1);
        // The stored row holds the relic whole: its sub stats read straight back out
        let parsed: serde_json::Value = serde_json::from_str(&data).unwrap();
        assert_eq!(
            parsed["substats"],
            serde_json::json!([{"key": "ATK%", "value": 5.4, "count": 1, "step": 0}])
        );

        // Seen again, it's the account's once more
        store.save_relics(UID, &[relic]).unwrap();
        let deleted: i64 = store
            .conn
            .query_row(
                "SELECT deleted FROM relics WHERE uid = ?1 AND relic_id = ?2",
                params![UID, 7],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(deleted, 0);
    }

    #[test]
    fn a_lost_light_cone_stays_whole_too() {
        let store = Store::open_in_memory().unwrap();
        let light_cone = fribbels::LightCone {
            _uid: 9,
            ..Default::default()
        };
        store.save_light_cones(UID, &[light_cone]).unwrap();
        store.delete_light_cones(UID, &[9]).unwrap();

        let deleted: i64 = store
            .conn
            .query_row(
                "SELECT deleted FROM light_cones WHERE uid = ?1 AND light_cone_id = ?2",
                params![UID, 9],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(deleted, 1);
    }

    #[test]
    fn a_request_without_a_counter_is_kept_once() {
        let mut store = Store::open_in_memory().unwrap();
        let request = fribbels::Pull {
            request_no: None,
            ..live(0, 1001, vec![20000, 20001], 1010)
        };
        assert!(store.record_live(UID, &request).unwrap());
        assert!(!store.record_live(UID, &request).unwrap());
        assert_eq!(store.unconfirmed(UID).unwrap(), 2);
    }

    #[test]
    fn pulls_from_an_unknown_warp_type_are_left_out() {
        let mut store = Store::open_in_memory().unwrap();
        store.merge_history(UID, &[history(100086, 1001, 20000, 5)], Sources::API).unwrap();
        store
            .conn
            .execute(
                "INSERT INTO pulls (uid, pool, gacha_id, item_id, rarity, time, sources) VALUES (?1, 99, 9001, 20000, 3, 6, ?2)",
                params![UID, Sources::LIVE.bits()],
            )
            .unwrap();
        let pools: Vec<Pool> = store.pulls(UID).unwrap().iter().map(|p| p.pool).collect();
        assert_eq!(pools, [Pool::Standard]);
        assert!(store.unconfirmed_pools(UID).unwrap().is_empty());
    }

    #[test]
    fn what_is_held_of_each_account_is_counted() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .merge_history(
                UID,
                &[history(100086, 1001, 20000, 1000), history(100186, 1001, 20001, 2000)],
                Sources::API,
            )
            .unwrap();
        // A pull from a warp type this version doesn't know is left out of the count
        store
            .conn
            .execute(
                "INSERT INTO pulls (uid, pool, gacha_id, item_id, rarity, time, sources) VALUES (?1, 99, 9001, 20000, 3, 3000, ?2)",
                params![UID, Sources::LIVE.bits()],
            )
            .unwrap();
        // A key alone makes an account known, without any pull of it
        let other = UID + 1;
        store
            .set_authkey(
                other,
                &HistoryKey::for_account(other, "secret".into()),
                KeyOrigin::Link,
                from_second(500),
            )
            .unwrap();

        let held = store.held_accounts().unwrap();
        assert_eq!(held.len(), 2);
        let mine = held.iter().find(|held| held.uid == UID).unwrap();
        assert_eq!((mine.pulls, mine.newest_pull), (2, Some(from_second(2000))));
        assert_eq!(mine.last_seen(), Some(from_second(2000)));
        let theirs = held.iter().find(|held| held.uid == other).unwrap();
        assert_eq!((theirs.pulls, theirs.newest_pull), (0, None));
        assert_eq!(theirs.last_seen(), Some(from_second(500)));

        // A sync and a saved export are received too, and count as seen when newer than the pulls
        store.set_synced(UID, from_second(4000)).unwrap();
        store
            .set_currency(
                UID,
                GachaFunds {
                    stellar_jade: 1,
                    oneric_shards: 1,
                },
                from_second(5000),
            )
            .unwrap();
        let mine = store.held_accounts().unwrap().into_iter().find(|held| held.uid == UID).unwrap();
        assert_eq!(mine.last_seen(), Some(from_second(5000)));
    }

    #[test]
    fn pulls_are_counted_whether_or_not_their_ids_arrived() {
        let mut store = Store::open_in_memory().unwrap();
        assert_eq!(store.pull_count(UID).unwrap(), 0);
        store.record_live(UID, &live(1576, 2142, vec![20011], 1000)).unwrap();
        assert_eq!(store.pull_count(UID).unwrap(), 1);
        store
            .merge_history(UID, &[history(1777245000000200086, 2142, 20011, 1001)], Sources::API)
            .unwrap();
        // The confirmed pull is still one pull
        assert_eq!(store.pull_count(UID).unwrap(), 1);
    }

    #[test]
    fn the_trailblazer_id_is_kept_in_the_accounts_own_column() {
        let store = Store::open_in_memory().unwrap();
        // A key alone makes the account known, without any trailblazer id of it
        let uid = UID + 5;
        store
            .set_authkey(
                uid,
                &HistoryKey::for_account(uid, "secret".into()),
                KeyOrigin::Link,
                from_second(500),
            )
            .unwrap();
        let held = store.held_accounts().unwrap().into_iter().find(|held| held.uid == uid).unwrap();
        assert_eq!(held.trailblazer_id, None);

        // A capture says the trailblazer's character id, and it's kept in the account's own column
        store.set_trailblazer_id(uid, 8001).unwrap();
        let held = store.held_accounts().unwrap().into_iter().find(|held| held.uid == uid).unwrap();
        assert_eq!(held.trailblazer_id, Some(8001));

        // A later capture replaces it, and the export's trailblazer name is left apart
        store.set_trailblazer_id(uid, 8005).unwrap();
        let held = store.held_accounts().unwrap().into_iter().find(|held| held.uid == uid).unwrap();
        assert_eq!(held.trailblazer_id, Some(8005));
        assert_eq!(held.trailblazer, None);
    }

    #[test]
    fn banners_are_kept_all_or_none() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .conn
            .execute_batch(
                "CREATE TRIGGER refuse BEFORE INSERT ON banners WHEN NEW.gacha_id = 9999
                 BEGIN SELECT RAISE(ABORT, 'refused'); END",
            )
            .unwrap();
        let banner = |gacha_id| Banner {
            gacha_id,
            begin: from_second(1),
            end: Some(from_second(2)),
            rate_up: vec![1506],
        };
        assert!(store.save_banners(&[banner(2142), banner(9999)]).is_err());
        let mut learned = RateUps::new();
        for gacha_id in [2116, 9999] {
            learned.insert(gacha_id, Featured {
                items: HashSet::from([1214]),
                not: HashSet::new(),
            });
        }
        assert!(store.add_rate_ups(&learned).is_err());
        assert!(store.rate_ups().unwrap().is_empty());
    }

    #[test]
    fn every_banner_comes_back_by_gacha_id_begun_or_not() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .save_banners(&[
                Banner {
                    gacha_id: 2142,
                    begin: from_second(1),
                    end: Some(from_second(2)),
                    rate_up: vec![1506],
                },
                Banner {
                    gacha_id: 1001,
                    begin: from_second(3),
                    end: None,
                    rate_up: vec![],
                },
            ])
            .unwrap();
        // A banner pieced together from outcomes, with what a backup tells of it
        let mut learned = RateUps::new();
        learned.insert(2005, Featured {
            items: HashSet::from([1006]),
            not: HashSet::from([1003]),
        });
        store.add_rate_ups(&learned).unwrap();

        let banners = store.banners().unwrap();
        let ids: Vec<u32> = banners.iter().map(|banner| banner.gacha_id).collect();
        assert_eq!(ids, [1001, 2005, 2142]);
        let begun = banners.iter().find(|banner| banner.gacha_id == 2142).unwrap();
        assert_eq!(begun.rate_up, vec![1506]);
        assert_eq!((begun.begin, begun.end), (Some(from_second(1)), Some(from_second(2))));
        // A banner that doesn't end has no end
        let without_end = banners.iter().find(|banner| banner.gacha_id == 1001).unwrap();
        assert_eq!((without_end.begin, without_end.end), (Some(from_second(3)), None));
        // One pieced together from outcomes has no beginning, only what was told of it
        let pieced = banners.iter().find(|banner| banner.gacha_id == 2005).unwrap();
        assert_eq!((pieced.begin, pieced.end), (None, None));
        assert_eq!(pieced.rate_up, vec![1006]);
        assert_eq!(pieced.off, vec![1003]);
    }

    #[test]
    fn live_requests_without_a_counter_on_different_banners_in_one_second_stay_apart() {
        let mut store = Store::open_in_memory().unwrap();
        let unnumbered = |gacha_id, item| fribbels::Pull {
            request_no: None,
            ..live(0, gacha_id, vec![item], 1000)
        };
        assert!(store.record_live(UID, &unnumbered(1001, 20000)).unwrap());
        assert!(store.record_live(UID, &unnumbered(2142, 20000)).unwrap());
        let merged = store
            .merge_history(
                UID,
                &[
                    history(1777245000000100086, 1001, 20000, 1000),
                    history(1777245000000300086, 2142, 20000, 1000),
                ],
                Sources::API,
            )
            .unwrap();
        assert_eq!((merged.added, merged.confirmed), (0, 2));
        let mut ids: Vec<i64> = merged.confirmed_pulls.iter().filter_map(|pull| pull.id).collect();
        ids.sort_unstable();
        assert_eq!(ids, [1777245000000100086, 1777245000000300086]);
    }

    #[test]
    fn an_export_is_kept_with_what_it_says_about_the_account() {
        let mut store = Store::open_in_memory().unwrap();

        // The login alone makes the account known, before any warp of it
        store
            .set_account_info(UID, &AccountInfo {
                nickname: "Trailblazer".into(),
                level: 60,
                world_level: 6,
            })
            .unwrap();
        assert_eq!(store.accounts().unwrap(), vec![UID]);
        let after_login = store.export_state(UID).unwrap().unwrap();
        assert_eq!(
            (after_login.nickname.as_deref(), after_login.level, after_login.world_level),
            (Some("Trailblazer"), Some(60), Some(6))
        );
        assert_eq!(after_login.funds, None);
        assert_eq!(after_login.last_export, None);

        let export = Export {
            source: "reliquary_archiver",
            build: "test",
            version: 4,
            metadata: fribbels::Metadata {
                uid: Some(UID),
                trailblazer: Some("Stelle"),
            },
            gacha: GachaFunds {
                stellar_jade: 100,
                oneric_shards: 5,
            },
            materials: vec![fribbels::Material {
                id: 2,
                name: "Credit".into(),
                count: 50,
                expire_time: None,
            }],
            light_cones: vec![fribbels::LightCone::default(), fribbels::LightCone::default()],
            relics: vec![fribbels::Relic::default()],
            characters: vec![fribbels::Character::default()],
            recon_relics: Vec::new(),
            trailblazer_id: None,
        };
        store.save_export(UID, &export, from_second(100)).unwrap();

        let saved = store.export_state(UID).unwrap().unwrap();
        assert_eq!(saved.trailblazer.as_deref(), Some("Stelle"));
        assert_eq!(
            saved.funds,
            Some(GachaFunds {
                stellar_jade: 100,
                oneric_shards: 5
            })
        );
        assert_eq!(
            (saved.relics, saved.light_cones, saved.characters, saved.materials),
            (Some(1), Some(2), Some(1), Some(1))
        );
        assert_eq!(saved.last_export, Some(from_second(100)));
        // Credits ride among the export's materials, but the state keeps their count apart, as the credit column
        assert_eq!(saved.credit, Some(50));
        assert_eq!(store.export_json(UID).unwrap(), Some(serde_json::to_string(&export).unwrap()));

        // Every account something was kept of comes back, newest export first, the login-known ones
        // last since nothing of theirs was exported
        store.save_export(UID + 1, &export, from_second(300)).unwrap();
        store
            .set_account_info(UID + 2, &AccountInfo {
                nickname: "Another".into(),
                level: 10,
                world_level: 2,
            })
            .unwrap();
        let kept: Vec<u32> = store.export_states().unwrap().into_iter().map(|(uid, _)| uid).collect();
        assert_eq!(kept, vec![UID + 1, UID, UID + 2]);
        assert_eq!(store.export_states().unwrap()[2].1.funds, None);

        // Currency that moves after the export was saved updates the account without rewriting it
        store
            .set_currency(
                UID,
                GachaFunds {
                    stellar_jade: 200,
                    oneric_shards: 30,
                },
                from_second(200),
            )
            .unwrap();
        let moved = store.export_state(UID).unwrap().unwrap();
        assert_eq!(
            moved.funds,
            Some(GachaFunds {
                stellar_jade: 200,
                oneric_shards: 30
            })
        );
        assert_eq!(moved.last_export, Some(from_second(200)));

        // An account neither logged in nor exported has nothing kept
        assert!(store.export_state(UID + 3).unwrap().is_none());
        assert!(store.export_json(UID + 3).unwrap().is_none());
    }

    #[test]
    fn a_version_2_database_gains_the_export_tables() {
        let old = Connection::open_in_memory().unwrap();
        old.execute_batch(&format!("{SCHEMA} {CORRECTIONS}")).unwrap();
        old.pragma_update(None, "user_version", 2).unwrap();
        let store = Store::setup(old).unwrap();
        store
            .set_account_info(UID, &AccountInfo {
                nickname: "a".into(),
                level: 3,
                world_level: 4,
            })
            .unwrap();
        assert_eq!(store.export_state(UID).unwrap().unwrap().nickname.as_deref(), Some("a"));
    }
}

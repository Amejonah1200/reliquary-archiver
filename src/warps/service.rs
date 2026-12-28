//! Runs the warp database as a task of its own: keeps what the capture sees, syncs with the game's
//! history when there's an authkey to do it with, and reports how each account stands.
//!
//! Live pulls only get their ids once the history has them, which can take an hour. While any are
//! waiting and the authkey still works, the service asks the history again every few minutes.
//!
//! Commands are handled one at a time, in the order they're sent. The database's own work is quick
//! and done in place; reading and writing files is handed to tokio's blocking threads.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::{AsyncWrite, AsyncWriteExt};
use jiff::{SignedDuration, Timestamp};
use reliquary_archiver::export::database::get_database;
use reliquary_archiver::export::fribbels::{CaptureEvent, GachaFunds, Material};
use reliquary_archiver::export::tracking;
#[cfg(feature = "metrics")]
use reliquary_archiver::metrics;
use serde::Serialize;
use tokio::sync::{Mutex, broadcast, mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::compat::TokioAsyncReadCompatExt;
use tracing::{debug, error, info, warn};

use super::api::{self, ApiError, Client, HistoryKey};
pub use super::notice::Notice;
use super::notice::{Progress, Unavailable};
use super::reconcile::{LiveKey, group_live, group_requests};
use super::srs::{self, BackupError, Profile};
use super::stats::{
    Correction, Corrections, Outcome, Place, PoolStats, RecentPull, RecordedPull, pool_stats, recorded_outcomes, recorded_pulls,
};
use super::store::{AccountState, KeyOrigin, Store, StoredBanner, StoredKey};
use super::{Pool, Pull, Sources, csv, hour_of, item, shift};
use crate::accounts::Captured;
#[cfg(feature = "gui")]
use crate::i18n::{self, Intl};

/// The game's history is filled in an hour at a time, the hour a pull's id names: its pulls show
/// up once that hour is over and the batch that publishes it ran. This is how long after the hour
/// that takes
const PUBLISH_DELAY: SignedDuration = SignedDuration::from_mins(45);
/// How often to look again for pulls that are later than that
const LATE_RECHECK: SignedDuration = SignedDuration::from_mins(10);
/// How long to keep looking that often, after that it's hourly
const LATE_FOR: SignedDuration = SignedDuration::from_hours(3);
/// How long after it's made the history surely has a pull: published past its hour, and late for
/// as long as it's looked for often. A live pull without an id by then is dropped
const STALE_AFTER: SignedDuration = SignedDuration::from_secs(3600 + PUBLISH_DELAY.as_secs() + LATE_FOR.as_secs());
/// How long to wait after a sync failed before trying again
const RETRY_AFTER_FAILURE: Duration = Duration::from_secs(10 * 60);
/// Authkeys stop working after about a day, there's no use asking with an older one
const KEY_LIFETIME: SignedDuration = SignedDuration::from_hours(24);

/// Who asked for a sync
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SyncKind {
    /// The user: looks at every pool and always says how it went
    Asked,
    /// The schedule: looks only at the pools with live pulls waiting, and says nothing when
    /// nothing changed
    Timed,
}

/// When to look in the history next for a live pull made at `pulled`
fn next_look(pulled: Timestamp, now: Timestamp) -> Timestamp {
    let expected = shift(hour_of(pulled), SignedDuration::from_hours(1) + PUBLISH_DELAY);
    if now < expected {
        expected
    } else if now < shift(expected, LATE_FOR) {
        shift(now, LATE_RECHECK)
    } else {
        shift(now, SignedDuration::from_hours(1))
    }
}

pub enum Command {
    /// What the capture learned about an account. Its warps, the authkey and the banners are kept
    Capture(Captured),
    /// Fetch the account's history now
    Sync(u32),
    /// Look for an authkey in the game's web cache
    FindCachedKey,
    /// An authkey from a link the user pasted
    UseLink(String),
    /// Import a Star Rail Station backup into the account, from the named profile or the one that
    /// fits. The backup's bytes, as the file holds them
    ImportSrs {
        content: Vec<u8>,
        uid: u32,
        profile: Option<String>,
    },
    /// Write the account's whole history to a CSV file
    ExportCsv { path: PathBuf, uid: u32 },
    /// Import the pulls in a CSV file into the account. The file's bytes, as it holds them
    ImportCsv { content: Vec<u8>, uid: u32 },
    /// Report the account
    Show(u32),
    /// Pin a correction to the pull in row `anchor` of the account's `pool` ([`super::stats::POOL_START`]
    /// for before its first), in place of one there. An empty one removes it
    Correct {
        uid: u32,
        pool: Pool,
        anchor: i64,
        place: Place,
        correction: Correction,
    },
}

/// The account the service shows when there's none: no warps, only the running banners
pub const NO_ACCOUNT: u32 = 0;

/// What the service tells the window
#[derive(Clone, Debug)]
pub enum Update {
    /// The database couldn't be opened, nothing is kept this run
    Unavailable(Unavailable),
    /// Accounts with warps kept, the latest first
    Accounts(Vec<u32>),
    Summary(Box<Summary>),
    /// What the command `job` is doing, `None` when it's done. A command's job is what
    /// [`WarpService::send`] returned for it
    Busy {
        job: Job,
        what: Option<Progress>,
    },
    Notice(Notice),
    /// Warps were imported into the account, after its [`Update::Summary`]
    Imported(u32),
    /// The backup has several profiles and none clearly is the account
    ChooseProfile {
        uid: u32,
        profiles: Vec<ProfileChoice>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileChoice {
    pub key: String,
    pub name: String,
    pub pulls: usize,
    /// When its newest pull was made
    pub latest: Option<Timestamp>,
    /// Its pull ids end in the account's uid
    pub fits: bool,
}

/// How an account's warps stand
#[derive(Clone, Debug, PartialEq)]
pub struct Summary {
    pub uid: u32,
    /// Every pool with pulls, and character, light cone and standard always
    pub pools: Vec<PoolStats>,
    pub total: usize,
    /// Live pulls waiting for the history
    pub unconfirmed: usize,
    /// Requests the kept pulls were made in
    pub requests: usize,
    /// The account's warp request counter as of the latest pull seen live
    pub request_counter: Option<u32>,
    pub key: Option<KeyState>,
    pub last_sync: Option<Timestamp>,
    /// Why the latest sync since the app started failed, if it did
    pub last_error: Option<ApiError>,
    /// When the history is next looked at for the live pulls waiting
    pub next_look: Option<Timestamp>,
    /// Names of the items the summary mentions
    pub names: HashMap<u32, String>,
    /// The banners each warp shows, its featured one first ([`featured_first`]): see
    /// [`shown_banners`]
    pub banners: Vec<PoolBanner>,
}

/// A banner a warp shows: running now, or the last it ran
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolBanner {
    pub gacha_id: u32,
    pub pool: Pool,
    /// Its featured 5 and 4 stars
    pub fives: Vec<u32>,
    pub fours: Vec<u32>,
    /// When it started and when it ends, or ended; none when it doesn't end
    pub begin: Timestamp,
    pub end: Option<Timestamp>,
}

impl PoolBanner {
    pub fn ended(&self, now: Timestamp) -> bool {
        self.end.is_some_and(|end| end <= now)
    }
}

impl Summary {
    /// Requests the account made that the history doesn't have, from the request counter. The
    /// counter numbers requests from 0, so the latest one seen is one less than the requests made
    pub fn missing_requests(&self) -> Option<usize> {
        let made = self.request_counter? as usize + 1;
        Some(made.saturating_sub(self.requests))
    }

    pub fn pool(&self, pool: Pool) -> Option<&PoolStats> {
        self.pools.iter().find(|p| p.pool == pool)
    }

    /// The banners a pool shows, the featured one first
    pub fn banners_of(&self, pool: Pool) -> impl Iterator<Item = &PoolBanner> {
        self.banners.iter().filter(move |b| b.pool == pool)
    }

    /// The character's or light cone's name in `intl`'s language, or in English if there's no
    /// translation
    #[cfg(feature = "gui")]
    pub fn name(&self, item_id: u32, intl: &Intl) -> String {
        if let Some(name) = i18n::item_name(intl, item_id) {
            return name.to_string();
        }
        self.names.get(&item_id).cloned().unwrap_or_else(|| item_name(item_id))
    }

    /// The pulls seen live from `since` on, of those each pool keeps in [`PoolStats::recent`]
    pub fn session(&self, since: Timestamp) -> impl Iterator<Item = &RecentPull> {
        self.pools
            .iter()
            .flat_map(|stats| &stats.recent)
            .filter(move |recent| recent.pull.sources.contains(Sources::LIVE) && recent.pull.time >= since)
    }
}

/// What the game's data calls an item, or its id when it doesn't know it
pub fn item_name(item_id: u32) -> String {
    get_database().warp_item_name(item_id).unwrap_or_else(|| format!("#{item_id}"))
}

/// The banners each pool shows of those `begun`: the ones running at `now`, or when none is, the
/// last it ran (companion banners begin together, the run is all of them). The collaborations'
/// don't end: the game lists every one with an end in 2099, whatever end Star Rail Station gives
pub fn shown_banners(begun: Vec<PoolBanner>, now: Timestamp) -> Vec<PoolBanner> {
    let begun: Vec<PoolBanner> = begun
        .into_iter()
        .map(|b| PoolBanner {
            end: if b.pool.is_collab() { None } else { b.end },
            ..b
        })
        .collect();
    let mut shown: Vec<PoolBanner> = begun.iter().filter(|b| !b.ended(now)).cloned().collect();
    for pool in Pool::ALL {
        if shown.iter().any(|b| b.pool == pool) {
            continue;
        }
        let Some(last) = begun.iter().filter(|b| b.pool == pool).map(|b| b.begin).max() else {
            continue;
        };
        shown.extend(begun.iter().filter(|b| b.pool == pool && b.begin == last).cloned());
    }
    shown
}

/// The order running banners are shown in, each warp's featured one first. The game's own list
/// doesn't say which that is. A version's headline banner runs the whole version while each half's
/// reruns end with their half, and among those ending together it has the lowest id: so the one
/// ending last, then the lowest id. Banners that don't end, the collaborations', by the newest
/// collaboration, then the lowest id, as the game lists them
pub fn featured_first(a: &PoolBanner, b: &PoolBanner) -> std::cmp::Ordering {
    match (a.end, b.end) {
        (Some(x), Some(y)) => y.cmp(&x).then(a.gacha_id.cmp(&b.gacha_id)),
        (None, None) => b.begin.cmp(&a.begin).then(a.gacha_id.cmp(&b.gacha_id)),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyState {
    pub origin: KeyOrigin,
    pub obtained_at: Timestamp,
    /// When the game refused the key — expired or rejected — or `None` while it hasn't
    pub refused_at: Option<Timestamp>,
}

impl KeyState {
    /// Whether it's worth asking the history with: the game hasn't refused it, and it's within
    /// its 24-hour window
    pub fn usable(&self, now: Timestamp) -> bool {
        self.refused_at.is_none() && now.duration_since(self.obtained_at) < KEY_LIFETIME
    }
}

/// Which command something is about: each one sent gets the next number
pub type Job = u64;

/// Hears every [`Update`]
type Report = Arc<dyn Fn(Update) + Send + Sync>;

/// What the service tells `/ws` clients of, alongside the capture's events: the history's half of
/// the story, as it lands
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "event")]
pub enum WarpEvent {
    /// Live pulls the history confirmed, rewritten records as `GET /accounts/{uid}/gacha/pulls`
    /// serves them — or, when a correction lands and moves pity around, the account's whole
    /// history, which the correction reaches into
    PullsConfirmed { uid: u32, pulls: Vec<PullJson> },
}

/// How many events a slow subscriber can fall behind before it misses one: the pulls endpoint
/// brings it up to date again
const EVENTS_KEPT: usize = 16;

enum Message {
    Command(Job, Command),
    /// Stop once the commands sent before are done, and say so
    Stop(oneshot::Sender<()>),
}

/// The handle the rest of the app talks to the service through
#[derive(Clone)]
pub struct WarpService {
    tx: mpsc::UnboundedSender<Message>,
    sent: Arc<AtomicU64>,
    pub(crate) store: Arc<Mutex<Store>>,
    /// What the service tells `/ws` clients of, for those connected to subscribe
    events: broadcast::Sender<WarpEvent>,
    /// Why each account's last sync failed, until one works — the store doesn't keep it, and
    /// `/status` reads it back from here
    errors: Arc<Mutex<HashMap<u32, ApiError>>>,
}

impl WarpService {
    /// Starts the service, keeping warps in the database at `path`. `report` hears every [`Update`]
    pub async fn start(path: Option<PathBuf>, report: impl Fn(Update) + Send + Sync + 'static) -> Option<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        let report: Report = Arc::new(report);
        let events = broadcast::channel(EVENTS_KEPT).0;
        // The sync errors live in the service's memory, shared with the worker that records them
        // and with `/status`, which reads them back
        let errors = Arc::new(Mutex::new(HashMap::new()));
        let Some(path) = path else {
            error!("there's no folder to keep the warp database in");
            report(Update::Unavailable(Unavailable::NoFolder));
            return None;
        };
        let opened = {
            let path = path.clone();
            tokio::task::spawn_blocking(move || {
                let mut store = Store::open(&path)?;
                if let Err(e) = store.add_known_banners(&super::baked::banners()) {
                    warn!(%e, "couldn't keep the banners this version knows");
                }
                Ok::<_, rusqlite::Error>(Arc::new(Mutex::new(store)))
            })
            .await
        };
        let (store, worker) = match opened {
            Ok(Ok(store)) => {
                info!(path = %path.display(), "keeping warps");
                // What the last run kept of each account is counted before anything is captured, so
                // `/metrics` starts where the accounts last stood rather than showing nothing until
                // they log in. Only `/metrics` reads what was kept back, so a build without counting
                // reads nothing
                counted!(preload_exports(&store).await);
                counted!(preload_exports(&store).await);
                counted!(preload_pulls(&store).await);
                (store.clone(), Worker::new(store, report, events.clone(), errors.clone()))
            }
            Ok(Err(e)) => {
                error!(%e, path = %path.display(), "couldn't open the warp database");
                report(Update::Unavailable(Unavailable::CantOpen {
                    path,
                    error: e.to_string(),
                }));
                return None;
            }
            Err(e) => {
                error!(%e, "opening the warp database stopped");
                return None;
            }
        };
        tokio::spawn(async move { worker.run(rx).await });

        Some(WarpService {
            tx,
            sent: Arc::default(),
            store,
            events,
            errors,
        })
    }

    /// Subscribes to the events the service tells `/ws` clients of
    pub fn subscribe(&self) -> broadcast::Receiver<WarpEvent> {
        self.events.subscribe()
    }

    /// What went wrong on the account's last failed sync, if the service remembers — `/status`
    /// shows it from here; the store doesn't keep it
    pub async fn last_error(&self, uid: u32) -> Option<ApiError> {
        self.errors.lock().await.get(&uid).cloned()
    }

    /// Pins a correction to the account's record — an empty one removes the correction there —
    /// and tells `/ws` clients the account's whole history, which the correction moves
    pub async fn correct(&self, uid: u32, pool: Pool, anchor: i64, place: Place, correction: &Correction) -> rusqlite::Result<()> {
        self.store.lock().await.set_correction(uid, pool, anchor, place, correction)?;
        let pulls = {
            let store = self.store.lock().await;
            let mut pulls = match store.pulls(uid) {
                Ok(pulls) => pulls,
                Err(e) => {
                    warn!(%e, uid, "couldn't read the pulls back to tell of the correction");
                    return Ok(());
                }
            };
            json_from_pulls(&store, uid, &mut pulls)
        };
        if !pulls.is_empty() {
            let _ = self.events.send(WarpEvent::PullsConfirmed { uid, pulls });
        }
        Ok(())
    }

    /// Queues the command, and returns the job [`Update::Busy`] tells of it by
    pub fn send(&self, command: Command) -> Job {
        let job = self.sent.fetch_add(1, Ordering::Relaxed) + 1;
        self.tx.send(Message::Command(job, command)).ok();
        job
    }

    /// Lets the commands sent so far finish, then stops the service
    pub async fn finish(&self) {
        let (done, finished) = oneshot::channel();
        if self.tx.send(Message::Stop(done)).is_ok() {
            finished.await.ok();
        }
    }
}

/// Counts what the database kept of each account before anything is captured, so `/metrics` starts
/// where the accounts last stood rather than showing nothing until they log in. The live capture
/// replaces these as it learns what an account is now
#[cfg(feature = "metrics")]
async fn preload_exports(store: &Arc<Mutex<Store>>) {
    match store.lock().await.export_states() {
        Ok(states) if !states.is_empty() => {
            debug!(accounts = states.len(), "counting what the last run kept of each account");
            for (uid, state) in &states {
                debug!(
                    uid,
                    funds = ?state.funds,
                    credit = state.credit,
                    relics = state.relics,
                    light_cones = state.light_cones,
                    materials = state.materials,
                    characters = state.characters,
                    "the exposition starts from what this account last stood at"
                );
                metrics::preloaded(*uid, state);
            }
            info!(num = states.len(), "counted what the last run kept of the accounts");
        }
        // Nothing was kept of any account, so there is nothing to start from
        Ok(_) => {}
        Err(e) => warn!(%e, "couldn't read back what the last run kept of the accounts"),
    }
}

/// Counts the pulls the database keeps of each account before anything is captured, so the
/// pulls-kept gauge starts at what the last run kept rather than nothing until the run records
/// a pull. The live capture replaces these as it learns what an account is now
#[cfg(feature = "metrics")]
async fn preload_pulls(store: &Arc<Mutex<Store>>) {
    let store = store.lock().await;
    let accounts = match store.accounts() {
        Ok(accounts) => accounts,
        Err(e) => {
            warn!(%e, "couldn't read back the accounts the last run kept");
            return;
        }
    };
    // Nothing was kept of any account, so there is nothing to start from
    if accounts.is_empty() {
        return;
    }
    debug!(accounts = accounts.len(), "counting the pulls the last run kept of each account");
    for uid in &accounts {
        match store.pull_count(*uid) {
            Ok(total) => {
                debug!(uid, total, "the pulls-kept gauge starts at what the database kept of this account");
                metrics::preloaded_pulls(*uid, total);
            }
            Err(e) => warn!(%e, uid, "couldn't read back how many pulls the last run kept"),
        }
    }
    info!(num = accounts.len(), "counted the pulls the last run kept of the accounts");
}

struct Worker {
    pub(crate) store: Arc<Mutex<Store>>,
    report: Report,
    /// What the service tells `/ws` clients of
    events: broadcast::Sender<WarpEvent>,
    /// When to look for the account's live pulls in the history next
    due: HashMap<u32, Instant>,
    /// Accounts whose last full sync failed, the next one is full again
    full_pending: HashSet<u32>,
    /// Why each account's last sync failed, until one works — the service's memory, shared with
    /// `/status`, which reads it back
    errors: Arc<Mutex<HashMap<u32, ApiError>>>,
    /// The command being handled, 0 for what the worker does on its own
    job: Job,
}

impl Worker {
    fn new(
        store: Arc<Mutex<Store>>,
        report: Report,
        events: broadcast::Sender<WarpEvent>,
        errors: Arc<Mutex<HashMap<u32, ApiError>>>,
    ) -> Self {
        Worker {
            store,
            report,
            events,
            due: HashMap::new(),
            full_pending: HashSet::new(),
            errors,
            job: 0,
        }
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Message>) {
        self.report_accounts().await;
        // Live pulls left waiting last time get looked for again
        let guard = self.store.lock().await;
        if let Ok(accounts) = guard.accounts() {
            drop(guard);
            for uid in accounts {
                self.schedule(uid).await;
            }
        } else {
            drop(guard);
        }

        loop {
            let next = self.due.values().min().copied();
            let message = tokio::select! {
                message = rx.recv() => message,
                () = sleep_until(next) => {
                    let now = Instant::now();
                    let due: Vec<u32> = self.due.iter().filter(|(_, at)| **at <= now).map(|(uid, _)| *uid).collect();
                    for uid in due {
                        self.due.remove(&uid);
                        self.sync(uid, SyncKind::Timed).await;
                    }
                    continue;
                }
            };
            match message {
                Some(Message::Command(job, command)) => {
                    debug!(job, "the warp service is handling a command");
                    self.job = job;
                    self.handle(command).await;
                    self.job = 0;
                }
                Some(Message::Stop(done)) => {
                    done.send(()).ok();
                    return;
                }
                None => return,
            }
        }
    }

    async fn handle(&mut self, command: Command) {
        // The app shows these as busy from the moment it sends them, so however they end (an
        // expired key, no key in the cache, a link without one) it has to hear they're done
        let ends_busy = matches!(command, Command::Sync(_) | Command::FindCachedKey | Command::UseLink(_));
        self.handle_command(command).await;
        if ends_busy {
            self.busy(None);
        }
    }

    async fn handle_command(&mut self, command: Command) {
        match command {
            Command::Capture(Captured { uid, event, .. }) => match event {
                CaptureEvent::Pulled(request) => {
                    debug!(
                        uid,
                        gacha_id = request.gacha_id,
                        items = request.items.len(),
                        "the warp service was told of a pull"
                    );
                    let (res, total) = {
                        let mut write_guard = self.store.lock().await;
                        let res = write_guard.record_live(uid, &request);
                        // A kept pull carries its accounting line — a repeat isn't a change, so
                        // it carries none — timed when the capture saw it
                        if matches!(res, Ok(true)) {
                            let detail = serde_json::json!({
                                "gacha_id": request.gacha_id,
                                "num": request.items.len(),
                                "request_no": request.request_no,
                            });
                            if let Err(e) = write_guard.record_accounting(uid, request.captured_at, "pull", &detail) {
                                warn!(%e, uid, "couldn't keep the accounting line for a warp");
                            }
                        }
                        // Where the account's history stands after it, for the accounting line
                        let total = write_guard.pull_count(uid).unwrap_or(0);
                        drop(write_guard);
                        (res, total)
                    };
                    match (res, total) {
                        (Ok(true), total) => {
                            tracking::pull_recorded(uid, request.gacha_id, request.items.len(), total);
                            info!(uid, gacha_id = request.gacha_id, pulls = request.items.len(), "kept a warp");
                            self.schedule(uid).await;
                            self.report_accounts().await;
                            self.show(uid).await;
                        }
                        (Ok(false), _) => {}
                        (Err(e), _) => error!(%e, uid, "couldn't keep a warp"),
                    }
                }
                CaptureEvent::WarpAuthkey(authkey) => {
                    info!(uid, "the game handed out a warp history authkey");
                    let key = HistoryKey::for_account(uid, authkey.0);
                    self.use_key(uid, &key, KeyOrigin::Capture).await;
                }
                CaptureEvent::Banners(banners) => {
                    debug!(uid, num = banners.len(), "the warp service was told which banners are running");
                    if let Err(e) = self.store.lock().await.save_banners(&banners) {
                        warn!(%e, uid, "couldn't keep the banners");
                    }
                    // They come in after the login, which already had the account shown
                    self.show(uid).await;
                }
                // The export is kept as it arrives, and what a later change says updates what the
                // account stands as, so a saved account is known even after a restart
                CaptureEvent::Initialized(export) => {
                    debug!(
                        uid,
                        materials = export.materials.len(),
                        "the warp service was told the account's export is complete"
                    );
                    let mut store = self.store.lock().await;
                    if let Err(e) = store.save_export(uid, &export, Timestamp::now()) {
                        warn!(%e, uid, "couldn't keep the account's export");
                    }
                    // The held-items tables are seeded from the export, so a relic or light cone
                    // the account loses during this capture still reads back whole
                    if let Err(e) = store.save_relics(uid, &export.relics) {
                        warn!(%e, uid, "couldn't keep the account's relics");
                    }
                    if let Err(e) = store.save_light_cones(uid, &export.light_cones) {
                        warn!(%e, uid, "couldn't keep the account's light cones");
                    }
                    // The Trailblazer's character id rides the export but stays out of its JSON;
                    // the account's own column keeps it, filled in on this capture
                    if let Some(trailblazer_id) = export.trailblazer_id {
                        if let Err(e) = store.set_trailblazer_id(uid, trailblazer_id) {
                            warn!(%e, uid, "couldn't keep the account's trailblazer id");
                        }
                    }
                    drop(store);
                    self.report_accounts().await;
                }
                CaptureEvent::AccountInfo(info) => {
                    debug!(uid, nickname = %info.nickname, level = info.level, "the warp service was told what the login says");
                    if let Err(e) = self.store.lock().await.set_account_info(uid, &info) {
                        warn!(%e, uid, "couldn't keep what the account's login says");
                    }
                    self.report_accounts().await;
                }
                CaptureEvent::FundsChanged(funds) => {
                    debug!(
                        uid,
                        stellar_jade = funds.stellar_jade,
                        oneric_shards = funds.oneric_shards,
                        "keeping the account's currency in the warp database"
                    );
                    let store = self.store.lock().await;
                    let at = Timestamp::now();
                    match store.set_currency(uid, funds, at) {
                        Ok(()) => debug!(uid, "kept the account's currency"),
                        Err(e) => warn!(%e, uid, "couldn't keep the account's currency"),
                    }
                    // Both currencies carry a line, even when a balance didn't move: a currency
                    // row keeps only its balance, and the delta is read off the rows around them
                    for (name, balance) in [("stellar jade", funds.stellar_jade), ("oneiric shard", funds.oneric_shards)] {
                        let detail = serde_json::json!({"name": name, "balance": balance});
                        if let Err(e) = store.record_accounting(uid, at, "currency", &detail) {
                            warn!(%e, uid, "couldn't keep the accounting line for the account's currency");
                        }
                    }
                }
                CaptureEvent::RelicsChanged(relics) => {
                    debug!(uid, count = relics.len(), "the warp service was told which relics changed");
                    if let Err(e) = self.store.lock().await.save_relics(uid, &relics) {
                        warn!(%e, uid, "couldn't keep the changed relics");
                    }
                }
                CaptureEvent::RelicsDeleted(relic_ids) => {
                    debug!(uid, count = relic_ids.len(), "the warp service was told which relics were lost");
                    let store = self.store.lock().await;
                    if let Err(e) = store.delete_relics(uid, &relic_ids) {
                        warn!(%e, uid, "couldn't flag the lost relics");
                    }
                    // The accounting marks a loss by its id: the held-items tables keep the relic
                    // whole, so the line only needs to say which one went
                    let at = Timestamp::now();
                    for relic_id in &relic_ids {
                        let detail = serde_json::json!({"id": relic_id});
                        if let Err(e) = store.record_accounting(uid, at, "relic", &detail) {
                            warn!(%e, uid, "couldn't keep the accounting line for a lost relic");
                        }
                    }
                }
                CaptureEvent::LightConesChanged(light_cones) => {
                    debug!(
                        uid,
                        count = light_cones.len(),
                        "the warp service was told which light cones changed"
                    );
                    if let Err(e) = self.store.lock().await.save_light_cones(uid, &light_cones) {
                        warn!(%e, uid, "couldn't keep the changed light cones");
                    }
                }
                CaptureEvent::LightConesDeleted(light_cone_ids) => {
                    debug!(
                        uid,
                        count = light_cone_ids.len(),
                        "the warp service was told which light cones were lost"
                    );
                    let store = self.store.lock().await;
                    if let Err(e) = store.delete_light_cones(uid, &light_cone_ids) {
                        warn!(%e, uid, "couldn't flag the lost light cones");
                    }
                    let at = Timestamp::now();
                    for light_cone_id in &light_cone_ids {
                        let detail = serde_json::json!({"id": light_cone_id});
                        if let Err(e) = store.record_accounting(uid, at, "light cone", &detail) {
                            warn!(%e, uid, "couldn't keep the accounting line for a lost light cone");
                        }
                    }
                }
                CaptureEvent::CharactersChanged(characters) => {
                    debug!(uid, count = characters.len(), "the warp service was told which characters changed");
                    let store = self.store.lock().await;
                    let at = Timestamp::now();
                    for character in &characters {
                        let detail = serde_json::to_value(character).unwrap_or_default();
                        if let Err(e) = store.record_accounting(uid, at, "character", &detail) {
                            warn!(%e, uid, "couldn't keep the accounting line for a character");
                        }
                    }
                }
                CaptureEvent::MaterialsChanged(materials) => {
                    debug!(uid, count = materials.len(), "the warp service was told which materials changed");
                    let store = self.store.lock().await;
                    let at = Timestamp::now();
                    for material in &materials {
                        let detail = serde_json::to_value(material).unwrap_or_default();
                        if let Err(e) = store.record_accounting(uid, at, "material", &detail) {
                            warn!(%e, uid, "couldn't keep the accounting line for a material");
                        }
                    }
                }
                _ => {}
            },
            Command::Sync(uid) => self.sync(uid, SyncKind::Asked).await,
            Command::FindCachedKey => match blocking(super::authkey::from_game_cache).await {
                Ok(key) => self.adopt_key(key, KeyOrigin::Cache).await,
                Err(e) => self.notice(Notice::NoCachedKey(e)),
            },
            Command::UseLink(link) => match super::authkey::from_url(&link) {
                Some(key) => self.adopt_key(key, KeyOrigin::Link).await,
                None => self.notice(Notice::NotAHistoryLink),
            },
            Command::ImportSrs { content, uid, profile } => self.import_srs(content, uid, profile).await,
            Command::ExportCsv { path, uid } => {
                if let Some(notice) = self.export_csv(path, uid).await {
                    self.notice(notice);
                }
            }
            Command::ImportCsv { content, uid } => self.import_csv(content, uid).await,
            Command::Show(uid) => self.show(uid).await,
            Command::Correct {
                uid,
                pool,
                anchor,
                place,
                correction,
            } => {
                // The correction is kept before the history is read back to tell of it: the same
                // lock can't be taken twice at once
                let kept = self.store.lock().await.set_correction(uid, pool, anchor, place, &correction);
                match kept {
                    Ok(()) => self.history_corrected(uid).await,
                    Err(e) => {
                        error!(%e, uid, "couldn't keep the correction");
                        self.notice(Notice::CorrectionFailed(e.to_string()));
                    }
                }
                self.show(uid).await;
            }
        }
    }

    /// A key whose account isn't known yet: find out whose it is from the history
    async fn adopt_key(&mut self, key: HistoryKey, origin: KeyOrigin) {
        self.busy(Some(Progress::CheckingKey));
        let result = api::probe(&key).await;
        self.busy(None);
        match result {
            Ok(Some(uid)) => self.use_key(uid, &key, origin).await,
            Ok(None) => {
                info!("the authkey works, but its account has never warped");
                self.notice(Notice::NoWarps);
            }
            Err(ApiError::Expired) => self.key_expired(),
            Err(error) => {
                warn!(?error, "the authkey didn't work");
                self.notice(Notice::KeyFailed(error));
            }
        }
    }

    fn key_expired(&self) {
        warn!("the authkey has expired, open Warp → View Details in the game for a new one");
        self.notice(Notice::KeyExpired);
    }

    async fn use_key(&mut self, uid: u32, key: &HistoryKey, origin: KeyOrigin) {
        if let Err(e) = self.store.lock().await.set_authkey(uid, key, origin, Timestamp::now()) {
            error!(%e, "couldn't save the authkey");
            self.notice(Notice::KeySaveFailed(e.to_string()));
            return;
        }
        self.report_accounts().await;
        self.sync(uid, SyncKind::Asked).await;
    }

    /// Plans the next look for the account's live pulls: once the hour of the oldest one waiting
    /// has been published, or not at all when none are waiting or the key no longer works
    async fn schedule(&mut self, uid: u32) {
        let now = Timestamp::now();
        let guard = self.store.lock().await;
        match next_look_for(&guard, uid, now) {
            Ok(Some(at)) => {
                let wait = at.duration_since(now);
                info!(uid, in_minutes = wait.as_mins(), "looking for the live pulls in the history later");
                let wait = Duration::try_from(wait).unwrap_or_default().max(Duration::from_secs(5));
                self.due.insert(uid, Instant::now() + wait);
            }
            Ok(None) => {
                self.due.remove(&uid);
            }
            Err(e) => {
                warn!(%e, uid, "couldn't plan when to look for the live pulls");
                self.due.remove(&uid);
            }
        }
    }

    /// Tries a failed sync again in a while, as long as the key works
    async fn retry_later(&mut self, uid: u32) -> bool {
        let guard = self.store.lock().await;
        if !matches!(key_usable(&guard, uid, Timestamp::now()), Ok(true)) {
            return false;
        }
        let at = Instant::now() + RETRY_AFTER_FAILURE;
        let due = self.due.entry(uid).or_insert(at);
        *due = (*due).min(at);
        info!(uid, within = ?RETRY_AFTER_FAILURE, "will try the sync again");
        true
    }

    /// Brings the account up to date with the game's history
    async fn sync(&mut self, uid: u32, kind: SyncKind) {
        let quiet = kind == SyncKind::Timed;
        // A sync needs a working authkey: one the game has refused, or past its window, doesn't
        // ask the history, however the sync was asked for
        let key = self.store.lock().await.authkey(uid).ok().flatten();
        let Some(key) = key.filter(|key| key_state(key).usable(Timestamp::now())) else {
            if !quiet {
                self.notice(Notice::NoKeyToSync);
            }
            return;
        };
        let full = !quiet || self.full_pending.contains(&uid);
        let pools: Vec<Pool> = if full {
            Pool::ALL.to_vec()
        } else {
            self.store.lock().await.unconfirmed_pools(uid).unwrap_or_else(|e| {
                warn!(%e, uid, "couldn't read which pools have live pulls waiting");
                Vec::new()
            })
        };
        if pools.is_empty() {
            self.schedule(uid).await;
            return;
        }

        let known = self.store.lock().await.history_ids(uid).unwrap_or_else(|e| {
            warn!(%e, uid, "couldn't read the pulls already synced, fetching them all");
            HashSet::new()
        });
        // A timed sync didn't set the busy state, so it isn't its to clear
        let progress = (!quiet).then(|| (self.report.clone(), self.job));
        let (fetched, failure) = fetch(key.key, &pools, &known, progress).await;

        if let Some(other) = fetched.iter().find(|pull| pull.uid != uid) {
            warn!(uid, other = other.uid, "the authkey is another account's");
            self.forget_key(uid).await;
            self.notice(Notice::KeyOfAnotherAccount { other: other.uid });
            self.report_accounts().await;
            self.show(uid).await;
            return;
        }

        match failure {
            Some(error) => self.sync_failed(uid, error, &fetched, full, quiet).await,
            None => self.sync_succeeded(uid, &fetched, &pools, full, quiet).await,
        }
    }

    async fn sync_failed(&mut self, uid: u32, error: ApiError, fetched: &[Pull], full: bool, quiet: bool) {
        warn!(uid, ?error, "couldn't sync warps");
        // The pools fetched before it failed are whole, keep them. The one it failed in isn't:
        // keeping its newest pulls would let the next sync stop at them, short of the rest
        if !fetched.is_empty() {
            let kept = {
                let mut store_write = self.store.lock().await;
                let merged = store_write.merge_history(uid, fetched, Sources::API);
                (merged, store_write.pull_count(uid).unwrap_or(0))
            };
            match kept {
                (Ok(merged), total) => {
                    tracking::pulls_merged(uid, "history", merged.added, merged.confirmed, total);
                    info!(
                        uid,
                        added = merged.added,
                        confirmed = merged.confirmed,
                        "kept what synced before the failure"
                    );
                    self.pulls_confirmed(uid, &merged.confirmed_pulls).await;
                }
                (Err(e), _) => error!(%e, uid, "couldn't keep the synced warps"),
            }
        }
        self.errors.lock().await.insert(uid, error.clone());
        match error {
            // The game said no — the key is dead — but it stays: /status keeps showing it, marked,
            // until a new one replaces it
            ApiError::Expired => {
                self.refuse_key(uid).await;
                self.notice(Notice::KeyExpired);
            }
            ApiError::Rejected(_) => {
                self.refuse_key(uid).await;
                self.notice(Notice::KeyRefused(error));
            }
            _ => {
                // Slowed down or offline: the key still works, try again in a while
                if full {
                    self.full_pending.insert(uid);
                }
                let retrying = self.retry_later(uid).await;
                if !quiet {
                    self.notice(Notice::SyncFailed { error, retrying });
                }
            }
        }
        self.show(uid).await;
    }

    async fn sync_succeeded(&mut self, uid: u32, fetched: &[Pull], pools: &[Pool], full: bool, quiet: bool) {
        let (merged, dropped, total) = {
            let mut store_write = self.store.lock().await;
            let merged = store_write.merge_history(uid, fetched, Sources::API);
            let dropped = store_write
                .drop_stale_live(uid, pools, shift(Timestamp::now(), -STALE_AFTER))
                .unwrap_or_else(|e| {
                    warn!(%e, uid, "couldn't drop stale live pulls");
                    0
                });
            (merged, dropped, store_write.pull_count(uid).unwrap_or(0))
        };
        if dropped > 0 {
            tracking::pulls_dropped(uid, dropped, total);
            warn!(uid, dropped, "dropped live pulls the history never recognized");
        }
        self.errors.lock().await.remove(&uid);
        self.mark_synced(uid).await;
        if full {
            self.full_pending.remove(&uid);
        }
        let waiting = self.store.lock().await.unconfirmed(uid).unwrap_or(0);
        self.schedule(uid).await;
        match merged {
            Ok(merged) => {
                tracking::pulls_merged(uid, "history", merged.added, merged.confirmed, total);
                info!(uid, added = merged.added, confirmed = merged.confirmed, waiting, "synced warps");
                if !quiet || merged.added + merged.confirmed > 0 {
                    self.notice(Notice::Synced {
                        added: merged.added,
                        confirmed: merged.confirmed,
                        waiting,
                    });
                }
                self.pulls_confirmed(uid, &merged.confirmed_pulls).await;
            }
            Err(e) => {
                error!(%e, uid, "couldn't keep the synced warps");
                self.notice(Notice::KeepFailed(e.to_string()));
            }
        }
        self.report_accounts().await;
        self.show(uid).await;
    }

    /// Notes the account's sync as working now
    async fn mark_synced(&mut self, uid: u32) {
        if let Err(e) = self.store.lock().await.set_synced(uid, Timestamp::now()) {
            warn!(%e, uid, "couldn't note the sync");
        }
    }

    /// Marks the account's key refused: the game said no — expired or rejected — and the key stops
    /// working, but it stays in `/status`, marked, until a new one replaces it
    async fn refuse_key(&mut self, uid: u32) {
        if let Err(e) = self.store.lock().await.refuse_authkey(uid, Timestamp::now()) {
            warn!(%e, uid, "couldn't mark the authkey refused");
        }
        self.due.remove(&uid);
        self.full_pending.remove(&uid);
    }

    /// Drops the account's authkey row: the key is another account's, and never was this account's,
    /// so removing the mis-attributed row is cleanup
    async fn forget_key(&mut self, uid: u32) {
        if let Err(e) = self.store.lock().await.delete_authkey(uid) {
            warn!(%e, uid, "couldn't forget the authkey");
        }
        self.due.remove(&uid);
        self.full_pending.remove(&uid);
    }

    pub async fn import_srs(&mut self, content: Vec<u8>, uid: u32, profile: Option<String>) {
        self.busy(Some(Progress::ReadingBackup));
        let profiles = match String::from_utf8(content) {
            Ok(text) => blocking(move || srs::parse(&text)).await,
            Err(error) => Err(BackupError::File(std::io::Error::new(std::io::ErrorKind::InvalidData, error))),
        };
        self.busy(None);
        let profiles = match profiles {
            Ok(profiles) if !profiles.is_empty() => profiles,
            Ok(_) => return self.notice(Notice::BackupEmpty),
            Err(BackupError::NotABackup) => return self.notice(Notice::NotABackup),
            Err(BackupError::File(e)) => {
                return self.notice(Notice::Unreadable {
                    path: None,
                    error: e.to_string(),
                });
            }
        };

        let chosen: Option<&Profile> = match &profile {
            Some(key) => profiles.iter().find(|p| &p.key == key),
            None => {
                let fitting: Vec<&Profile> = profiles.iter().filter(|p| p.fits(uid)).collect();
                match fitting.as_slice() {
                    [only] => Some(*only),
                    _ => None,
                }
            }
        };
        let Some(chosen) = chosen else {
            let profiles = profiles
                .iter()
                .map(|p| ProfileChoice {
                    key: p.key.clone(),
                    name: p.name.clone(),
                    pulls: p.pulls.len(),
                    latest: p.latest(),
                    fits: p.fits(uid),
                })
                .collect();
            (self.report)(Update::ChooseProfile { uid, profiles });
            return;
        };
        if !chosen.fits(uid) {
            return self.notice(Notice::ProfileOfAnotherAccount { uid });
        }

        let mut store_write = self.store.lock().await;
        let merged = store_write.merge_history(uid, &chosen.pulls, Sources::SRS);
        if let Err(e) = store_write.add_rate_ups(&chosen.rate_ups) {
            warn!(%e, uid, "couldn't keep what the backup tells about banners");
        }
        if merged.is_ok() {
            match store_write.add_corrections_by_id(uid, &chosen.corrections) {
                Ok(0) => {}
                Ok(kept) => info!(uid, kept, "kept the pity the backup gives for pulls typed in by hand"),
                Err(e) => warn!(%e, uid, "couldn't keep the pity the backup gives for pulls typed in by hand"),
            }
        }
        let total = store_write.pull_count(uid).unwrap_or(0);
        drop(store_write);
        let imported = merged.is_ok();
        match merged {
            Ok(merged) => {
                let known = chosen.pulls.len() - merged.added - merged.confirmed;
                tracking::pulls_merged(uid, "SRS", merged.added, merged.confirmed, total);
                info!(
                    uid,
                    profile = %chosen.key,
                    added = merged.added,
                    "imported a Star Rail Station backup"
                );
                self.notice(Notice::SrsImported {
                    new: merged.added + merged.confirmed,
                    known,
                });
                self.pulls_confirmed(uid, &merged.confirmed_pulls).await;
            }
            Err(e) => self.notice(Notice::SrsImportFailed(e.to_string())),
        }
        self.report_accounts().await;
        self.show(uid).await;
        if imported {
            (self.report)(Update::Imported(uid));
        }
    }

    async fn export_csv(&self, path: PathBuf, uid: u32) -> Option<Notice> {
        // The pulls are read and let go of the store before the CSV is written, which reads the
        // banners and corrections from it again. The same lock can't be taken twice at once, so
        // holding it across the write waits for a lock this worker itself is holding
        let mut pulls = {
            let store = self.store.lock().await;
            match store.pulls(uid) {
                Ok(pulls) => pulls,
                Err(e) => return Some(Notice::ExportUnreadable(e.to_string())),
            }
        };
        // The file is created rather than opened, so an export to a path that doesn't exist yet
        // works
        let file = match tokio::fs::File::create(path.clone()).await {
            Ok(file) => file,
            Err(e) => return Some(Notice::ExportUnreadable(e.to_string())),
        };
        let mut file = Box::pin(file.compat());
        let written = export_csv_from_pulls(self.store.clone(), &mut file, uid, &mut pulls).await;
        match written {
            Ok(()) => {
                tracking::pulls_exported(uid, pulls.len(), &path);
                info!(uid, pulls = pulls.len(), "exported the warps as CSV");
                Some(Notice::Exported { pulls: pulls.len(), path })
            }
            Err(e) => Some(Notice::ExportFailed {
                path,
                error: e.to_string(),
            }),
        }
    }

    pub async fn import_csv(&mut self, content: Vec<u8>, uid: u32) {
        let text = match String::from_utf8(content) {
            Ok(text) => text,
            Err(e) => {
                return self.notice(Notice::Unreadable {
                    path: None,
                    error: e.to_string(),
                });
            }
        };
        let db = get_database();
        let read = match csv::read(&text, |item| db.warp_item_rarity(item)) {
            Ok(read) => read,
            Err(e) => return self.notice(Notice::NotAHistory(e)),
        };
        if read.pulls.is_empty() {
            return self.notice(Notice::NoPullsWithIds);
        }
        // Ids end in the account's last two digits, a file of another account's pulls is turned away
        if let Some(pull) = read.pulls.iter().find(|p| !super::Uid(uid).owns(p.id.unwrap_or_default())) {
            let pull = pull.id.unwrap_or_default();
            return self.notice(Notice::PullsOfAnotherAccount { pull, uid });
        }
        let mut store_write = self.store.lock().await;
        let merged = store_write.merge_history(uid, &read.pulls, Sources::CSV);
        let imported = merged.is_ok();
        if let Err(e) = store_write.add_rate_ups(&read.rate_ups) {
            warn!(%e, uid, "couldn't keep what the CSV tells about banners");
        }
        let total = store_write.pull_count(uid).unwrap_or(0);
        drop(store_write);
        match merged {
            Ok(merged) => {
                let known = read.pulls.len() - merged.added - merged.confirmed;
                tracking::pulls_merged(uid, "CSV", merged.added, merged.confirmed, total);
                info!(uid, added = merged.added, "imported warps from a CSV");
                self.notice(Notice::CsvImported {
                    new: merged.added + merged.confirmed,
                    known,
                    without_id: read.without_id,
                });
                self.pulls_confirmed(uid, &merged.confirmed_pulls).await;
            }
            Err(e) => self.notice(Notice::CsvImportFailed(e.to_string())),
        }
        self.report_accounts().await;
        self.show(uid).await;
        if imported {
            (self.report)(Update::Imported(uid));
        }
    }

    async fn show(&self, uid: u32) {
        let guard = self.store.lock().await;
        match summary(&guard, uid, Timestamp::now()) {
            Ok(mut summary) => {
                summary.last_error = self.errors.lock().await.get(&uid).cloned();
                (self.report)(Update::Summary(Box::new(summary)));
            }
            Err(e) => error!(%e, "couldn't read the warps"),
        }
    }

    async fn report_accounts(&self) {
        if let Ok(accounts) = self.store.lock().await.accounts() {
            (self.report)(Update::Accounts(accounts));
        }
    }

    fn busy(&self, what: Option<Progress>) {
        (self.report)(Update::Busy { job: self.job, what });
    }

    fn notice(&self, notice: Notice) {
        (self.report)(Update::Notice(notice));
    }

    /// The account's pulls as the JSON history serves them, of those whose id is in `ids`, or the
    /// whole history when `ids` is empty. Outcomes are worked out over the whole history either
    /// way, so a record is the one `GET /accounts/{uid}/gacha/pulls` serves for that pull
    async fn pulls_json(&self, uid: u32, ids: &[i64]) -> Vec<PullJson> {
        let store = self.store.lock().await;
        let mut pulls = match store.pulls(uid) {
            Ok(pulls) => pulls,
            Err(e) => {
                warn!(%e, uid, "couldn't read the pulls back to tell of what changed");
                return Vec::new();
            }
        };
        let records = json_from_pulls(&store, uid, &mut pulls);
        if ids.is_empty() {
            return records;
        }
        let wanted: HashSet<String> = ids.iter().map(|id| id.to_string()).collect();
        records
            .into_iter()
            .filter(|record| record.id.as_deref().is_some_and(|id| wanted.contains(id)))
            .collect()
    }

    /// Tells `/ws` clients the live pulls with the ids in `confirmed` now have the record the
    /// history gave them
    async fn pulls_confirmed(&self, uid: u32, confirmed: &[Pull]) {
        if confirmed.is_empty() {
            return;
        }
        let ids: Vec<i64> = confirmed.iter().filter_map(|pull| pull.id).collect();
        let pulls = self.pulls_json(uid, &ids).await;
        if !pulls.is_empty() {
            self.tell(WarpEvent::PullsConfirmed { uid, pulls });
        }
    }

    /// Tells `/ws` clients the account's whole history, as it stands after a correction moved
    /// pity around
    async fn history_corrected(&self, uid: u32) {
        let pulls = self.pulls_json(uid, &[]).await;
        if !pulls.is_empty() {
            self.tell(WarpEvent::PullsConfirmed { uid, pulls });
        }
    }

    /// Tells the `/ws` clients listening, and nothing to anyone when none are
    fn tell(&self, event: WarpEvent) {
        if let Err(e) = self.events.send(event) {
            debug!(%e, "no WebSocket client is listening for warp events");
        }
    }
}

/// Writes the account's pulls to `path` as the CSV export, in the order they're sorted here, with
/// the outcomes worked out over the whole history
pub async fn export_csv_from_pulls<AW: AsyncWrite + Unpin>(
    store: Arc<Mutex<Store>>,
    path: &mut AW,
    uid: u32,
    pulls: &mut [Pull],
) -> Result<(), tokio::io::Error> {
    let store = store.lock().await;
    pulls.sort_by_key(Pull::sort_key);
    let db = get_database();
    let rate_ups = store.rate_ups().unwrap_or_else(|e| {
        warn!(%e, "couldn't read what banners feature, exporting without outcomes");
        Default::default()
    });
    let complete = store.account(uid).is_ok_and(|account| history_complete(&account, pulls));
    let corrections = store.corrections(uid).unwrap_or_else(|e| {
        warn!(%e, "couldn't read the corrections, exporting without them");
        Default::default()
    });
    let outcomes = recorded_outcomes(pulls, &rate_ups, &corrections, complete, |item| db.warp_item_rarity(item));
    let text = csv::write(pulls, &outcomes, |item| db.warp_item_name(item));
    path.write_all(text.as_bytes()).await?;
    // tokio's File counts a write as done the moment it's handed to a blocking thread, before that thread
    // has run, so without a flush the bytes may not be in the file yet when the caller reads it back — and
    // a write that failed on that thread would go unreported, since the error only surfaces on a later
    // write or flush
    path.flush().await
}

/// Fetches the pools' new pulls, up to the first pool that fails, and why it failed. `progress`
/// is who to tell how far it got, as the busy state of which job, if anyone
async fn fetch(key: HistoryKey, pools: &[Pool], known: &HashSet<i64>, progress: Option<(Report, Job)>) -> (Vec<Pull>, Option<ApiError>) {
    let client = match Client::new(key) {
        Ok(client) => client,
        Err(e) => return (Vec::new(), Some(e)),
    };
    let busy = |what: Option<Progress>| {
        if let Some((report, job)) = &progress {
            report(Update::Busy { job: *job, what });
        }
    };
    let mut fetched: Vec<Pull> = Vec::new();
    let mut failure = None;
    for (i, &pool) in pools.iter().enumerate() {
        if i > 0 {
            client.pause().await;
        }
        let before = fetched.len();
        let result = client
            .pool(
                pool,
                |id| known.contains(&id),
                |count| {
                    busy(Some(Progress::SyncingPool {
                        pool,
                        pulls: before + count,
                    }))
                },
            )
            .await;
        match result {
            Ok(pulls) => fetched.extend(pulls),
            Err(e) => {
                failure = Some(e);
                break;
            }
        }
    }
    busy(None);
    (fetched, failure)
}

/// Runs `f` on tokio's blocking threads. A panic there is passed on
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(f).await {
        Ok(value) => value,
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

/// Waits until `at`, or forever without one
async fn sleep_until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// The requests the account's pulls were made in: the history's, and the live ones still waiting
fn requests_kept(pulls: &[Pull]) -> usize {
    let waiting = group_live(
        pulls
            .iter()
            .filter(|p| p.id.is_none())
            .map(|p| LiveKey::new(p.gacha_id, p.time, p.request_no)),
    );
    group_requests(pulls).len() + waiting.len()
}

/// Whether the pulls reach back to the account's first warp: as many requests as its counter says
/// it made
fn history_complete(account: &AccountState, pulls: &[Pull]) -> bool {
    account
        .request_counter
        .is_some_and(|counter| requests_kept(pulls) > counter as usize)
}

/// How the account stands at `now`. The store doesn't know of sync errors, [`Worker::show`] adds the last
pub(crate) fn summary(store: &Store, uid: u32, now: Timestamp) -> rusqlite::Result<Summary> {
    let pulls = store.pulls(uid)?;
    let rate_ups = store.rate_ups()?;
    let refs: Vec<&Pull> = pulls.iter().collect();
    let db = get_database();
    let account = store.account(uid)?;
    let requests = requests_kept(&pulls);
    let complete = history_complete(&account, &pulls);
    let corrections = store.corrections(uid)?;
    let no_corrections = Corrections::new();

    let pools: Vec<PoolStats> = Pool::ALL
        .iter()
        .filter(|&&pool| matches!(pool, Pool::Character | Pool::LightCone | Pool::Standard) || pulls.iter().any(|p| p.pool == pool))
        .map(|&pool| {
            let corrections = corrections.get(&pool).unwrap_or(&no_corrections);
            pool_stats(pool, &refs, &rate_ups, corrections, complete, |item| db.warp_item_rarity(item))
        })
        .collect();

    let mut names = HashMap::new();
    for stats in &pools {
        let items = stats
            .fives
            .iter()
            .map(|h| h.item_id)
            .chain(stats.recent.iter().map(|recent| recent.pull.item_id));
        for item in items {
            names.entry(item).or_insert_with(|| item_name(item));
        }
    }

    // The banners begun, the standard one aside: it features its whole pool
    let begun: Vec<PoolBanner> = store
        .begun_banners(now)?
        .into_iter()
        .filter_map(|banner| {
            let pool = Pool::from_gacha_id(banner.gacha_id)?;
            if !pool.has_rate_up() {
                return None;
            }
            let rarity = |r: u8| {
                banner
                    .rate_up
                    .iter()
                    .copied()
                    .filter(move |&item| db.warp_item_rarity(item) == Some(r))
            };
            Some(PoolBanner {
                gacha_id: banner.gacha_id,
                pool,
                fives: rarity(5).collect(),
                fours: rarity(4).collect(),
                begin: banner.begin,
                end: banner.end,
            })
        })
        .filter(|banner| !banner.fives.is_empty())
        .collect();
    let mut banners = shown_banners(begun, now);
    banners.sort_by(featured_first);
    for &item in banners.iter().flat_map(|b| b.fives.iter().chain(&b.fours)) {
        names.entry(item).or_insert_with(|| item_name(item));
    }

    let key = store.authkey(uid)?.map(|key| key_state(&key));
    Ok(Summary {
        next_look: next_look_for(store, uid, now)?,
        uid,
        total: pulls.len(),
        unconfirmed: pulls.iter().filter(|p| p.id.is_none()).count(),
        requests,
        request_counter: account.request_counter,
        key,
        last_sync: account.last_sync,
        last_error: None,
        pools,
        names,
        banners,
    })
}

/// When to look in the history next for the account's live pulls, at `now`: none when none are
/// waiting or the key no longer works
fn next_look_for(store: &Store, uid: u32, now: Timestamp) -> rusqlite::Result<Option<Timestamp>> {
    let Some(pulled) = store.oldest_unconfirmed(uid)? else {
        return Ok(None);
    };
    Ok(key_usable(store, uid, now)?.then(|| next_look(pulled, now)))
}

/// Whether the account's key is worth asking the history with at `now`
fn key_usable(store: &Store, uid: u32, now: Timestamp) -> rusqlite::Result<bool> {
    Ok(store.authkey(uid)?.is_some_and(|key| key_state(&key).usable(now)))
}

/// What the window would show for an account of the database at `path`, for snapshots of real data
#[cfg_attr(not(debug_assertions), allow(dead_code))]
pub fn summary_of(path: &std::path::Path, uid: Option<u32>) -> Option<Summary> {
    let store = Store::open(path).ok()?;
    let uid = uid.or_else(|| store.accounts().ok()?.first().copied())?;
    summary(&store, uid, Timestamp::now()).ok()
}

fn key_state(key: &StoredKey) -> KeyState {
    KeyState {
        origin: key.origin,
        obtained_at: key.obtained_at,
        refused_at: key.refused_at,
    }
}

/// One pull as the JSON history serves it: pure ids plus the facts only the server can compute —
/// the outcome, the pity the pull was made at, the row corrections are pinned to, and whether a
/// correction is pinned to it. The pool, the item's name and rarity come off: clients resolve them
/// from `gacha_type` and `item_id` and the game data they bundle. `id` is a string: pull ids are
/// 19-digit numbers that lose their last digits as a JavaScript number, and `time` an RFC 3339
/// time in UTC
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PullJson {
    pub id: Option<String>,
    pub uid: u32,
    /// The game's warp type number, as the history numbers it
    pub gacha_type: u32,
    pub gacha_id: u32,
    pub item_id: u32,
    pub time: String,
    pub request_no: Option<u32>,
    pub batch_index: u8,
    /// The pity counter the pull was made at: the 4 star counter for a 4 star, the 5 star counter
    /// otherwise
    pub pity: u32,
    /// The pull's database rowid, what corrections are pinned to — even for a pull the game's
    /// history doesn't have yet, whose id is still null
    pub row: Option<i64>,
    /// `won`, `lost` or `guaranteed`, `None` when that isn't known from a record of the banner
    pub result: Option<&'static str>,
    /// Whether a correction is pinned to this pull, at or after its row, so the pity and outcome
    /// are the user's. The corrected values are baked into `pity` and `result`; the flag says
    /// *that* these numbers are user-set
    pub corrected: bool,
}

impl PullJson {
    fn from(pull: &Pull, record: &RecordedPull) -> Self {
        Self {
            id: pull.id.map(|id| id.to_string()),
            uid: pull.uid,
            gacha_type: pull.pool.gacha_type(),
            gacha_id: pull.gacha_id,
            item_id: pull.item_id,
            time: pull.time.strftime("%Y-%m-%dT%H:%M:%SZ").to_string(),
            request_no: pull.request_no,
            batch_index: pull.batch_index,
            pity: record.pity,
            row: pull.row,
            result: match record.outcome {
                Outcome::Won => Some("won"),
                Outcome::Lost => Some("lost"),
                Outcome::Guaranteed => Some("guaranteed"),
                _ => None,
            },
            corrected: record.corrected,
        }
    }
}

/// The pulls as the JSON history serves them, in the order given, which is sorted here the way
/// the CSV export sorts them
pub fn json_from_pulls(store: &Store, uid: u32, pulls: &mut [Pull]) -> Vec<PullJson> {
    pulls.sort_by_key(Pull::sort_key);
    let db = get_database();
    let rate_ups = store.rate_ups().unwrap_or_else(|e| {
        warn!(%e, "couldn't read what banners feature, serving without outcomes");
        Default::default()
    });
    let complete = store.account(uid).is_ok_and(|account| history_complete(&account, pulls));
    let corrections = store.corrections(uid).unwrap_or_else(|e| {
        warn!(%e, "couldn't read the corrections, serving without them");
        Default::default()
    });
    let records = recorded_pulls(pulls, &rate_ups, &corrections, complete, |item| db.warp_item_rarity(item));
    pulls
        .iter()
        .zip(&records)
        .map(|(pull, record)| PullJson::from(pull, record))
        .collect()
}

/// A banner as `/info/banners` serves it: which warp it is, when it ran — `None` for one that
/// doesn't end — and the items it features and gives on a lost 50/50, as bare ids clients resolve
/// from the game data they bundle. A banner's own name is left out: neither the game's packets nor
/// Star Rail Station's list has them
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BannerJson {
    pub gacha_id: u32,
    /// The game's warp type number, as the history numbers it
    pub gacha_type: u32,
    /// The banner's name to show: its pool's label, then the name of the 5 star it features —
    /// nothing has a banner's own name, the game's packets and Star Rail Station's list alike, so
    /// this stands in for one, the way the warp screen shows a pool's label over its featured
    /// item's name. The label alone when no featured 5 star's name is known
    pub title: String,
    pub begin: Option<Timestamp>,
    pub end: Option<Timestamp>,
    /// The items with a raised rate, 5 and 4 stars
    pub rate_up: Vec<u32>,
    /// What it gives on a lost 50/50, as far as outcomes or a backup told
    pub off: Vec<u32>,
    /// The item the banner's art is filed under: hsr-warp-art, the source of the game's banner
    /// art, keeps each banner's layers under the 5 star it features rather than under the
    /// banner's own id. `None` when the banner features no 5 star the baked data rates
    pub art_item: Option<u32>,
}

/// Every banner the database knows that belongs to a warp this version knows, by gacha id
pub fn banners_json(store: &Store) -> rusqlite::Result<Vec<BannerJson>> {
    Ok(store.banners()?.into_iter().filter_map(banner_json_of).collect())
}

/// The banner `gacha_id`, when the database knows it and it belongs to a warp this version knows
pub fn banner_json(store: &Store, gacha_id: u32) -> rusqlite::Result<Option<BannerJson>> {
    Ok(store
        .banners()?
        .into_iter()
        .find(|banner| banner.gacha_id == gacha_id)
        .and_then(banner_json_of))
}

fn banner_json_of(banner: StoredBanner) -> Option<BannerJson> {
    let pool = Pool::from_gacha_id(banner.gacha_id)?;
    let db = get_database();
    // The 5 star the banner features, by the baked data's rating: its name heads the title, and
    // its id is what the banner's art is filed under
    let featured = banner.rate_up.iter().find(|item| db.warp_item_rarity(**item) == Some(5));
    let art_item = featured.copied();
    let name = featured.and_then(|item| db.warp_item_name(*item)).filter(|name| !name.is_empty());
    let title = match name {
        Some(name) => format!("{} — {}", pool.label(), name),
        None => pool.label().to_string(),
    };
    Some(BannerJson {
        gacha_id: banner.gacha_id,
        gacha_type: pool.gacha_type(),
        title,
        begin: banner.begin,
        end: banner.end,
        rate_up: banner.rate_up,
        off: banner.off,
        art_item,
    })
}

/// An account as `GET /accounts` and `GET /accounts/{uid}` serve it: which account the archiver
/// holds, who plays it, how much of its history it has, what it was bought with, and how fresh it
/// is. The list and the profile are the same object
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct AccountJson {
    pub uid: u32,
    /// Who plays it, as its last login says; null until a login has been seen
    pub nickname: Option<String>,
    pub level: Option<u32>,
    pub world_level: Option<u32>,
    /// The Trailblazer's character id — 8000 and up, one per path and gender — which clients
    /// resolve from their game data; null until a capture has recorded it
    pub trailblazer: Option<u32>,
    /// How many pulls the archiver holds for the account
    pub pulls: usize,
    /// When its newest pull was made; null for an account with no pulls
    pub newest_pull: Option<Timestamp>,
    /// What the account was bought with, from the live capture or the saved export
    pub funds: FundsJson,
    /// The newest time anything was received of the account — a pull, a sync, a saved export, a
    /// key; null when nothing records it
    pub last_seen: Option<Timestamp>,
    /// When its export was last saved
    pub last_export: Option<Timestamp>,
}

/// What the account was bought with, as one object: the currencies the game counts, and the passes
/// and starlight its bag holds
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub struct FundsJson {
    pub stellar_jade: u32,
    pub oneric_shards: u32,
    /// Star Rail Pass, material 101 — for the standard and departure warps
    pub standard_passes: u32,
    /// Star Rail Special Pass, material 102 — for the event warps
    pub special_passes: u32,
    /// Undying Starlight, material 252 — the planner converts it to passes at 20:1 itself
    pub starlight: u32,
}

impl FundsJson {
    /// What the account was bought with, from the holdings the capture or the saved export has:
    /// the currencies as they are, and the passes and starlight as stacks of the bag — zero apiece
    /// when the bag doesn't hold them
    pub fn from_holdings(funds: GachaFunds, materials: &[Material]) -> Self {
        let count = |id: u32| {
            materials
                .iter()
                .find(|material| material.id == id)
                .map(|material| material.count)
                .unwrap_or(0)
        };
        Self {
            stellar_jade: funds.stellar_jade,
            oneric_shards: funds.oneric_shards,
            standard_passes: count(item::PASS),
            special_passes: count(item::SPECIAL_PASS),
            starlight: count(item::UNDYING_STARLIGHT),
        }
    }
}

/// One pool's standing and record, as `GET /accounts/{uid}/gacha` serves it
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PoolStandingJson {
    /// The game's warp type number, as the history numbers it
    pub gacha_type: u32,
    /// Pulls since the last 5 star and 4 star
    pub pity5: u32,
    pub pity4: u32,
    /// Whether the next 5 star (4 star) is guaranteed to be featured, when that's known
    pub guarantee5: Option<bool>,
    pub guarantee4: Option<bool>,
    /// How many pulls the pool holds, and how many were 5 stars and 4 stars
    pub total: usize,
    pub count5: usize,
    pub count4: usize,
    /// The average pity the pool's 5 stars and 4 stars came at
    pub avg_pity5: Option<f32>,
    pub avg_pity4: Option<f32>,
    /// The 50/50s won and lost, over the 5 stars where it's known, and the same for a banner's
    /// rate-up 4 stars; the guaranteed and the unknown are out of both
    pub won5: usize,
    pub lost5: usize,
    pub won4: usize,
    pub lost4: usize,
    /// What the counters were set to before the pool's first pull, when the user said; null when
    /// they never did
    pub carried_in: Option<CorrectionJson>,
    /// The pulls may not reach back to the account's first warp, and nothing was said of what came
    /// before them: the oldest pity may be short
    pub starts_unknown: bool,
}

/// How the account's warps stand, without the resources that ride with it on the wire: each
/// pool's standing and record
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct GachaStandingJson {
    /// Every pool with pulls, plus character, light cone and standard always
    pub pools: Vec<PoolStandingJson>,
    /// Live pulls waiting for the history
    pub unconfirmed: usize,
    /// The account's warp request counter as of the latest pull seen live
    pub request_counter: Option<u32>,
}

/// The account's warps' standing: each pool's pity, guarantees and record, worked out over the
/// whole history including the user's corrections. Which banner a pool's standing belongs to is
/// `/info/banners`'s business, and isn't here
pub fn gacha_json(store: &Store, uid: u32) -> rusqlite::Result<GachaStandingJson> {
    let pulls = store.pulls(uid)?;
    let rate_ups = store.rate_ups()?;
    let refs: Vec<&Pull> = pulls.iter().collect();
    let db = get_database();
    let account = store.account(uid)?;
    let complete = history_complete(&account, &pulls);
    let corrections = store.corrections(uid)?;
    let no_corrections = Corrections::new();

    let pools: Vec<PoolStandingJson> = Pool::ALL
        .iter()
        .filter(|&&pool| matches!(pool, Pool::Character | Pool::LightCone | Pool::Standard) || pulls.iter().any(|p| p.pool == pool))
        .map(|&pool| {
            let corrections = corrections.get(&pool).unwrap_or(&no_corrections);
            let stats = pool_stats(pool, &refs, &rate_ups, corrections, complete, |item| db.warp_item_rarity(item));
            PoolStandingJson {
                gacha_type: pool.gacha_type(),
                pity5: stats.pity5,
                pity4: stats.pity4,
                guarantee5: stats.guarantee5,
                guarantee4: stats.guarantee4,
                total: stats.total,
                count5: stats.count5,
                count4: stats.count4,
                avg_pity5: stats.avg_pity5,
                avg_pity4: stats.avg_pity4,
                won5: stats.won5,
                // The played ones the record can tell went one way or the other
                lost5: stats.played5 - stats.won5,
                won4: stats.won4,
                lost4: stats.played4 - stats.won4,
                carried_in: stats.carried_in.as_ref().map(correction_json),
                starts_unknown: stats.starts_unknown,
            }
        })
        .collect();

    Ok(GachaStandingJson {
        pools,
        unconfirmed: pulls.iter().filter(|p| p.id.is_none()).count(),
        request_counter: account.request_counter,
    })
}

/// A correction as the record serves it and as `PUT /gacha/corrections` takes it: what the user
/// said the counters and a 50/50 were
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct CorrectionJson {
    pub pity5: Option<u32>,
    pub pity4: Option<u32>,
    pub guarantee5: Option<bool>,
    pub guarantee4: Option<bool>,
    /// `won`, `lost` or `guaranteed`, null when the correction didn't say how a 50/50 went
    pub outcome: Option<&'static str>,
}

/// A correction as the wire serves it, the outcome in the same words the pulls and the corrections
/// route use
fn correction_json(correction: &Correction) -> CorrectionJson {
    CorrectionJson {
        pity5: correction.pity5,
        pity4: correction.pity4,
        guarantee5: correction.guarantee5,
        guarantee4: correction.guarantee4,
        outcome: match correction.outcome {
            Some(Outcome::Won) => Some("won"),
            Some(Outcome::Lost) => Some("lost"),
            Some(Outcome::Guaranteed) => Some("guaranteed"),
            _ => None,
        },
    }
}

/// Whether the archiver is keeping an account up to date, as `GET /accounts/{uid}/status` serves
/// it: its own machinery — the key it syncs with, when it last synced and what went wrong when it
/// didn't, and when it next looks at the history, all of it belonging to the key. An account it
/// has never heard of answers with an empty `key` rather than a 404, like `/gacha`
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct StatusJson {
    pub uid: u32,
    /// The keys it holds for the account, keyed by the type of key it holds
    pub key: StatusKeysJson,
}

/// The keys `/status` serves, keyed by the type of key it holds — `"authkey"` today, room for
/// others as they come. Empty for an account the archiver has never heard of: a key once held
/// stays here, expired or refused, until a new one replaces it
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct StatusKeysJson {
    /// The authkey it syncs with — where it came from, when it got it, whether it still works,
    /// when it last synced and what went wrong when it didn't, and when the history is next
    /// looked at — or nothing when the account never had one
    #[serde(skip_serializing_if = "Option::is_none")]
    pub authkey: Option<KeyJson>,
}

/// The authkey `/status` serves: everything belonging to the key — where it came from, when the
/// archiver got it, whether it still works, the last sync and its error, and the next look
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct KeyJson {
    pub origin: KeyOrigin,
    pub obtained_at: Timestamp,
    /// Whether it's worth asking the history with: within its 24-hour window, and the game hasn't
    /// refused it
    pub valid: bool,
    /// When it last synced, and what went wrong when it didn't
    pub last_sync: Option<Timestamp>,
    pub last_error: Option<ApiError>,
    /// When the history is next looked at for the live pulls waiting, null when none wait or the
    /// key no longer works
    pub next_look: Option<Timestamp>,
}

/// How the account's status looks at `now`. `last_error` is what the service remembers of the
/// account's last failed sync — the store doesn't keep it — and null when none is remembered
pub fn status_json(store: &Store, uid: u32, now: Timestamp, last_error: Option<&ApiError>) -> rusqlite::Result<StatusJson> {
    let account = store.account(uid)?;
    let next_look = next_look_for(store, uid, now)?;
    let authkey = store.authkey(uid)?.map(|key| {
        let state = key_state(&key);
        KeyJson {
            origin: state.origin,
            obtained_at: state.obtained_at,
            valid: state.usable(now),
            last_sync: account.last_sync,
            last_error: last_error.cloned(),
            next_look,
        }
    });
    Ok(StatusJson {
        uid,
        key: StatusKeysJson { authkey },
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    /// A worker's map of sync errors, empty: most tests never sync, and those that do record
    /// errors through `sync_failed` and read them back from what the worker reports
    fn no_sync_errors() -> Arc<tokio::sync::Mutex<HashMap<u32, ApiError>>> {
        Arc::new(tokio::sync::Mutex::new(HashMap::new()))
    }

    #[test]
    fn a_warp_with_nothing_running_shows_the_last_it_ran_and_collaborations_stay_open() {
        use super::{PoolBanner, shown_banners};
        use crate::warps::{Pool, from_second};
        let banner = |gacha_id, pool, begin, end| PoolBanner {
            gacha_id,
            pool,
            fives: vec![1],
            fours: Vec::new(),
            begin: from_second(begin),
            end: Some(from_second(end)),
        };
        // Star Rail Station's dates: the collaborations' two runs, both given an end, and a
        // character warp's two halves
        let (fate, rerun, rerun_end) = (1_752_191_940, 1_784_807_940, 1_796_126_340);
        let begun = vec![
            banner(5001, Pool::CollabCharacter, fate, 1_755_086_400),
            banner(5002, Pool::CollabCharacter, fate, 1_755_086_400),
            banner(5003, Pool::CollabCharacter, rerun, rerun_end),
            banner(5004, Pool::CollabCharacter, rerun, rerun_end),
            banner(2140, Pool::Character, 1_790_000_000, 1_792_000_000),
            banner(2141, Pool::Character, 1_792_000_000, 1_794_000_000),
        ];
        let shown = |now| {
            let mut shown: Vec<(u32, bool)> = shown_banners(begun.clone(), from_second(now))
                .into_iter()
                .map(|b| (b.gacha_id, b.end.is_some()))
                .collect();
            shown.sort();
            shown
        };

        // The character warp's running half, and every collaboration, with no end
        assert_eq!(shown(1_793_000_000), [
            (2141, true),
            (5001, false),
            (5002, false),
            (5003, false),
            (5004, false)
        ]);
        // Past every end: the character warp's last half, ended, and the collaborations still
        assert_eq!(shown(rerun_end + 1), [
            (2141, true),
            (5001, false),
            (5002, false),
            (5003, false),
            (5004, false)
        ]);
    }

    #[test]
    fn the_version_headline_is_featured_through_both_halves() {
        use super::{PoolBanner, featured_first};
        use crate::warps::Pool;
        // 4.7 as the game describes it: Aeon Aha (2142) for the whole version, three reruns each
        // half, and the collaborations', which don't end
        let (half, version) = (Some(1_796_230_740), Some(1_797_969_600));
        let (first, second, collab, collab2) = (1_794_349_800, 1_796_230_800, 1_752_253_200, 1_784_912_400);
        let banner = |gacha_id, pool, five, begin, end: Option<i64>| PoolBanner {
            gacha_id,
            pool,
            fives: vec![five],
            fours: Vec::new(),
            begin: crate::warps::from_second(begin),
            end: end.map(crate::warps::from_second),
        };
        let featured = |mut banners: Vec<PoolBanner>, pool| {
            banners.sort_by(featured_first);
            banners.into_iter().find(|b| b.pool == pool).map(|b| b.gacha_id)
        };
        let first_half = vec![
            banner(2145, Pool::Character, 1502, first, half),
            banner(2144, Pool::Character, 1501, first, half),
            banner(2143, Pool::Character, 1506, first, half),
            banner(2142, Pool::Character, 1511, first, version),
            banner(3145, Pool::LightCone, 23054, first, half),
            banner(3142, Pool::LightCone, 23065, first, version),
        ];
        assert_eq!(featured(first_half.clone(), Pool::Character), Some(2142));
        assert_eq!(featured(first_half, Pool::LightCone), Some(3142));
        let second_half = vec![
            banner(2142, Pool::Character, 1511, first, version),
            banner(2146, Pool::Character, 1308, second, version),
            banner(2147, Pool::Character, 1213, second, version),
            banner(2148, Pool::Character, 1204, second, version),
        ];
        assert_eq!(featured(second_half, Pool::Character), Some(2142));
        let collaborations = vec![
            banner(5001, Pool::CollabCharacter, 1014, collab, None),
            banner(5002, Pool::CollabCharacter, 1015, collab, None),
            banner(5004, Pool::CollabCharacter, 1509, collab2, None),
            banner(5003, Pool::CollabCharacter, 1508, collab2, None),
        ];
        // The newest collaboration's, as the game lists them: Rin Tohsaka before Gilgamesh
        assert_eq!(featured(collaborations, Pool::CollabCharacter), Some(5003));
    }

    #[test]
    fn live_pulls_are_looked_for_once_their_hour_is_published() {
        // A pull at 08:05 is in the 08:00 hour, published 09:45
        let at = crate::warps::from_second;
        let pulled = 8 * 3600 + 5 * 60;
        assert_eq!(super::next_look(at(pulled), at(pulled + 60)), at(9 * 3600 + 45 * 60));
        // Late: every ten minutes for three hours, then hourly
        assert_eq!(super::next_look(at(pulled), at(10 * 3600)), at(10 * 3600 + 600));
        assert_eq!(super::next_look(at(pulled), at(13 * 3600)), at(14 * 3600));
    }

    use reliquary_archiver::export::fribbels;
    use reliquary_archiver::export::gacha::{Authkey, Banner};

    use super::*;
    use crate::warps::stats::{Featured, RateUps};

    #[test]
    fn the_json_history_serves_ids_as_strings_and_times_as_rfc_3339() {
        const UID: u32 = 801234567;
        let mut store = Store::open_in_memory().unwrap();
        let pull = Pull {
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
        };
        store.merge_history(UID, &[pull], Sources::API).unwrap();
        let mut pulls = store.pulls(UID).unwrap();
        let records = json_from_pulls(&store, UID, &mut pulls);
        assert_eq!(records.len(), 1);
        let json = serde_json::to_value(&records[0]).unwrap();
        // The 19-digit id would lose its last digits as a JavaScript number, so it's a string
        assert_eq!(json["id"], serde_json::json!("1700000000000000067"));
        assert_eq!(json["time"], serde_json::json!("2023-11-14T22:13:20Z"));
        assert_eq!(json["uid"], serde_json::json!(UID));
        assert_eq!(json["gacha_type"], serde_json::json!(11));
        assert_eq!(json["gacha_id"], serde_json::json!(2142));
        assert_eq!(json["item_id"], serde_json::json!(1006));
        // The pity the pull was made at, the row corrections are pinned to, and that no
        // correction is pinned to it
        assert_eq!(json["pity"], serde_json::json!(1));
        assert_eq!(json["row"], serde_json::json!(1));
        assert_eq!(json["corrected"], serde_json::json!(false));
        // Nothing is known of the banner's rate ups, so there's no outcome
        assert_eq!(json["result"], serde_json::Value::Null);
        assert_eq!(json["request_no"], serde_json::Value::Null);
    }

    #[test]
    fn the_confirmed_pulls_event_keeps_the_wire_format_the_wishlist_asks_for() {
        use super::WarpEvent;
        let uid = 701_456_212;
        let pulls = vec![PullJson {
            id: Some("1700000000000000067".into()),
            uid,
            gacha_type: 11,
            gacha_id: 2142,
            item_id: 1006,
            time: "2023-11-14T22:13:20Z".into(),
            request_no: Some(1577),
            batch_index: 0,
            pity: 63,
            row: Some(412),
            result: None,
            corrected: true,
        }];
        let event = WarpEvent::PullsConfirmed { uid, pulls };
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(json["event"], serde_json::json!("PullsConfirmed"));
        assert_eq!(json["uid"], serde_json::json!(uid));
        // The pulls are the records GET /accounts/{uid}/gacha/pulls serves, id and all
        assert_eq!(json["pulls"][0]["id"], serde_json::json!("1700000000000000067"));
        assert_eq!(json["pulls"][0]["request_no"], serde_json::json!(1577));
        assert_eq!(json["pulls"][0]["row"], serde_json::json!(412));
        assert_eq!(json["pulls"][0]["corrected"], serde_json::json!(true));
    }

    #[test]
    fn the_funds_are_the_currencies_as_they_are_and_the_passes_and_starlight_the_bag_holds() {
        let materials = [
            Material {
                id: 2,
                name: "Credit".into(),
                count: 50,
                expire_time: None,
            },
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
        ];
        let funds = FundsJson::from_holdings(
            GachaFunds {
                stellar_jade: 100,
                oneric_shards: 5,
            },
            &materials,
        );
        assert_eq!(funds, FundsJson {
            stellar_jade: 100,
            oneric_shards: 5,
            standard_passes: 7,
            special_passes: 12,
            starlight: 41,
        });

        // An empty bag holds no passes and no starlight, and the currencies stand as they are
        assert_eq!(FundsJson::from_holdings(GachaFunds::default(), &[]), FundsJson::default());
    }

    #[test]
    fn the_banner_info_serves_what_the_database_knows() {
        let mut store = Store::open_in_memory().unwrap();
        store
            .add_known_banners(&[Banner {
                gacha_id: 2142,
                begin: crate::warps::from_second(1_790_000_000),
                end: Some(crate::warps::from_second(1_792_000_000)),
                rate_up: vec![1511, 1213],
            }])
            .unwrap();
        // What outcomes told about the banner joins what the game described
        let mut learned = RateUps::new();
        learned.insert(2142, Featured {
            items: [1511].into_iter().collect(),
            not: [1501].into_iter().collect(),
        });
        store.add_rate_ups(&learned).unwrap();

        let banners = banners_json(&store).unwrap();
        assert_eq!(banners.len(), 1);
        let banner = &banners[0];
        assert_eq!(banner.gacha_id, 2142);
        assert_eq!(banner.gacha_type, 11);
        assert_eq!(banner.begin, Some(crate::warps::from_second(1_790_000_000)));
        assert_eq!(banner.end, Some(crate::warps::from_second(1_792_000_000)));
        // What the banner features are bare ids; clients resolve names and rarities from the game
        // data they bundle
        assert_eq!(banner.rate_up, [1511, 1213]);
        assert_eq!(banner.off, [1501]);
        // On the wire the banner is exactly these fields: no pool label, no per-item names or
        // rarities — the gacha type keys the pool, the ids resolve themselves
        let json = serde_json::to_value(banner).unwrap();
        let mut keys: Vec<&str> = json.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, [
            "art_item",
            "begin",
            "end",
            "gacha_id",
            "gacha_type",
            "off",
            "rate_up",
            "title"
        ]);
        assert_eq!(json["rate_up"], serde_json::json!([1511, 1213]));
        assert_eq!(json["off"], serde_json::json!([1501]));

        assert_eq!(banner_json(&store, 2142).unwrap().map(|b| b.gacha_id), Some(2142));
        assert_eq!(banner_json(&store, 9999).unwrap(), None);
    }

    #[test]
    fn the_banner_title_names_its_pool_and_the_five_star_it_features() {
        // A 5 star the baked game data knows of by both name and rating, whatever this build's
        // data holds
        let five = (1001..2000)
            .find(|id| get_database().warp_item_rarity(*id) == Some(5) && get_database().warp_item_name(*id).is_some())
            .unwrap();
        let name = get_database().warp_item_name(five).unwrap();
        let mut store = Store::open_in_memory().unwrap();
        store
            .add_known_banners(&[
                Banner {
                    gacha_id: 2142,
                    begin: crate::warps::from_second(1_790_000_000),
                    end: None,
                    rate_up: vec![five, 1213],
                },
                Banner {
                    gacha_id: 2143,
                    begin: crate::warps::from_second(1_790_000_000),
                    end: None,
                    rate_up: vec![],
                },
            ])
            .unwrap();

        let banners = banners_json(&store).unwrap();
        // The featured 5 star's name follows the pool's label
        assert_eq!(banners[0].title, format!("Character — {name}"));
        // A banner with no rate ups shows its label alone
        assert_eq!(banners[1].title, "Character");
    }

    #[test]
    fn the_banner_points_at_the_item_its_art_is_filed_under() {
        // A 5 star and a 4 star the baked game data rates, whatever this build's data holds
        let five = (1001..2000).find(|id| get_database().warp_item_rarity(*id) == Some(5)).unwrap();
        let four = (1001..2000).find(|id| get_database().warp_item_rarity(*id) == Some(4)).unwrap();
        let mut store = Store::open_in_memory().unwrap();
        store
            .add_known_banners(&[
                Banner {
                    gacha_id: 2142,
                    begin: crate::warps::from_second(1_790_000_000),
                    end: None,
                    rate_up: vec![four, five],
                },
                Banner {
                    gacha_id: 2143,
                    begin: crate::warps::from_second(1_790_000_000),
                    end: None,
                    rate_up: vec![],
                },
            ])
            .unwrap();

        let banners = banners_json(&store).unwrap();
        // The art is filed under the 5 star, wherever it sits among the rate ups
        assert_eq!(banners[0].art_item, Some(five));
        // A banner with no 5 star the data rates points at nothing
        assert_eq!(banners[1].art_item, None);
    }

    #[test]
    fn the_gacha_standing_is_each_pool_s_pity_and_guarantees() {
        const UID: u32 = 801234567;
        // A 5 star the baked game data rates, whatever this build's data holds
        let five = (1001..2000).find(|id| get_database().warp_item_rarity(*id) == Some(5)).unwrap();
        let mut store = Store::open_in_memory().unwrap();
        // A banner the record knows its 5 star among the rate-ups, so the pull's outcome is one
        // the record can tell
        store
            .add_known_banners(&[Banner {
                gacha_id: 2142,
                begin: crate::warps::from_second(1_699_999_000),
                end: None,
                rate_up: vec![five],
            }])
            .unwrap();
        store
            .merge_history(
                UID,
                &[Pull {
                    id: Some(1_700_000_000_000_000_067),
                    uid: UID,
                    pool: Pool::Character,
                    gacha_id: 2142,
                    item_id: five,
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
        // The history reaches back to the account's first warp
        store.set_request_counter(UID, 0).unwrap();

        let standing = gacha_json(&store, UID).unwrap();
        // Character, light cone and standard stand whether they've been pulled on or not; the
        // departure and collaboration pools don't until they have
        assert_eq!(standing.pools.iter().map(|pool| pool.gacha_type).collect::<Vec<_>>(), [11, 12, 1]);
        let character = &standing.pools[0];
        assert_eq!((character.total, character.count5, character.count4), (1, 1, 0));
        // The one pull was the 5 star, so nothing has come since it, and the 4 star counter has
        // never been reset
        assert_eq!((character.pity5, character.pity4), (0, 1));
        assert_eq!((standing.unconfirmed, standing.request_counter), (0, Some(0)));
    }

    #[test]
    fn the_standing_carries_the_record_beside_it() {
        use crate::warps::stats::POOL_START;

        const UID: u32 = 801234567;
        let pull = |uid: u32| Pull {
            id: Some(1_700_000_000_000_000_067),
            uid,
            pool: Pool::Character,
            gacha_id: 2142,
            item_id: 1006,
            rarity: 5,
            time: crate::warps::from_second(1_700_000_000),
            request_no: None,
            batch_index: 0,
            sources: Sources::API,
            row: None,
        };

        // The history reaches back to the account's first warp, the user said what the counters
        // were carried in at before the pool's first pull, and the 5 star's 50/50 went
        let mut kept = Store::open_in_memory().unwrap();
        kept.merge_history(UID, &[pull(UID)], Sources::API).unwrap();
        kept.set_request_counter(UID, 0).unwrap();
        let row = kept.pulls(UID).unwrap()[0].row.unwrap();
        kept.set_correction(UID, Pool::Character, POOL_START, Place::After, &Correction {
            pity5: Some(40),
            pity4: Some(7),
            ..Default::default()
        })
        .unwrap();
        kept.set_correction(UID, Pool::Character, row, Place::At, &Correction {
            outcome: Some(Outcome::Won),
            ..Default::default()
        })
        .unwrap();

        let standing = gacha_json(&kept, UID).unwrap();
        assert_eq!(standing.pools.iter().map(|pool| pool.gacha_type).collect::<Vec<_>>(), [11, 12, 1]);
        let character = &standing.pools[0];
        // The carried-in start counts towards the pull that came after it
        assert_eq!(character.avg_pity5, Some(41.0));
        // The user's correction says the 50/50 went, and counts in the record
        assert_eq!((character.won5, character.lost5), (1, 0));
        assert_eq!(
            character.carried_in,
            Some(CorrectionJson {
                pity5: Some(40),
                pity4: Some(7),
                guarantee5: None,
                guarantee4: None,
                outcome: None,
            })
        );
        assert!(!character.starts_unknown);

        // Another account whose history doesn't reach back, and nothing was said of what came
        // before: the oldest pity may be short. Its pull's id ends in its uid's last digits, as
        // ids do
        let mut partial = Store::open_in_memory().unwrap();
        partial
            .merge_history(
                UID + 1,
                &[Pull {
                    id: Some(1_700_000_000_000_000_068),
                    ..pull(UID + 1)
                }],
                Sources::API,
            )
            .unwrap();
        let standing = gacha_json(&partial, UID + 1).unwrap();
        let character = &standing.pools[0];
        assert!(character.starts_unknown);
        assert_eq!(character.carried_in, None);
        assert_eq!(character.avg_pity5, Some(1.0));
    }

    #[test]
    fn the_status_serves_the_key_the_sync_and_the_next_look() {
        let at = crate::warps::from_second;
        const UID: u32 = 801234567;
        let mut store = Store::open_in_memory().unwrap();
        store
            .set_authkey(
                UID,
                &HistoryKey::for_region(false, "authkey".into()),
                KeyOrigin::Capture,
                at(9 * 3600),
            )
            .unwrap();
        // The sync at 09:00 went well; the one after it failed, and the service remembers why
        store.set_synced(UID, at(9 * 3600)).unwrap();
        store
            .record_live(UID, &fribbels::Pull {
                gacha_id: 2142,
                request_no: Some(1576),
                captured_at: at(8 * 3600 + 5 * 60),
                banner: None,
                items: vec![fribbels::PulledItem {
                    item_id: 20011,
                    rarity: Some(3),
                }],
            })
            .unwrap();

        let now = at(10 * 3600);
        let status = status_json(&store, UID, now, Some(&ApiError::Rejected("the history said no".into()))).unwrap();
        assert_eq!(status.uid, UID);
        let key = status.key.authkey.as_ref().unwrap();
        assert_eq!(key.origin, KeyOrigin::Capture);
        assert_eq!(key.obtained_at, at(9 * 3600));
        // An hour old, inside its window, and the game hasn't refused it
        assert!(key.valid);
        assert_eq!(key.last_sync, Some(at(9 * 3600)));
        assert_eq!(key.last_error, Some(ApiError::Rejected("the history said no".into())));
        // The 08:05 pull is in the 08:00 hour, published by 09:45; now is past that, so the
        // history is looked at again in ten minutes
        assert_eq!(key.next_look, Some(at(10 * 3600 + 600)));

        // A key the game has refused stays here, marked: not worth asking the history with, and
        // no next look planned
        store.refuse_authkey(UID, now).unwrap();
        let status = status_json(&store, UID, now, None).unwrap();
        let key = status.key.authkey.as_ref().unwrap();
        assert!(!key.valid);
        assert_eq!(key.next_look, None);

        // An account never heard of answers with an empty key rather than an error
        let stranger = status_json(&store, UID + 1, now, None).unwrap();
        assert_eq!(stranger.uid, UID + 1);
        assert_eq!(stranger.key.authkey, None);
    }

    #[tokio::test]
    async fn a_sync_that_cant_start_still_ends_busy() {
        let busy = Arc::new(Mutex::new(Vec::new()));
        let heard = busy.clone();
        let mut worker = Worker::new(
            Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap())),
            Arc::new(move |update| {
                if let Update::Busy { what, .. } = update {
                    heard.lock().unwrap().push(what);
                }
            }),
            broadcast::channel(EVENTS_KEPT).0,
            no_sync_errors(),
        );
        // No authkey, as after one expired: the sync stops before it asks the history
        worker.handle(Command::Sync(801234567)).await;
        worker.handle(Command::UseLink("https://example.com/no-key-here".into())).await;
        assert_eq!(*busy.lock().unwrap(), vec![None, None]);
    }

    #[tokio::test]
    async fn a_sync_error_shows_until_a_sync_works() {
        const UID: u32 = 801234567;
        let shown = Arc::new(Mutex::new(Vec::new()));
        let heard = shown.clone();
        let mut worker = Worker::new(
            Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap())),
            Arc::new(move |update| {
                if let Update::Summary(summary) = update {
                    heard
                        .lock()
                        .unwrap()
                        .push((summary.uid, summary.last_error, summary.last_sync.is_some()));
                }
            }),
            broadcast::channel(EVENTS_KEPT).0,
            no_sync_errors(),
        );
        worker.sync_failed(UID, ApiError::Throttled, &[], true, false).await;
        // Another account doesn't have it, and coming back it's still there
        worker.handle(Command::Show(UID + 1)).await;
        worker.handle(Command::Show(UID)).await;
        worker.sync_succeeded(UID, &[], &[], true, false).await;
        assert_eq!(*shown.lock().unwrap(), [
            (UID, Some(ApiError::Throttled), false),
            (UID + 1, None, false),
            (UID, Some(ApiError::Throttled), false),
            (UID, None, true),
        ]);
    }

    #[tokio::test]
    async fn a_complete_export_fills_the_accounts_trailblazer_id() {
        use reliquary_archiver::export::fribbels::{Export, GachaFunds, Metadata};

        const UID: u32 = 801234567;
        let store = Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap()));
        let mut worker = Worker::new(store.clone(), Arc::new(|_| {}), broadcast::channel(EVENTS_KEPT).0, no_sync_errors());

        // The capture's export carries the Trailblazer's character id, which stays out of its JSON
        let export = Export {
            source: "reliquary_archiver",
            build: "test",
            version: 4,
            metadata: Metadata {
                uid: Some(UID),
                trailblazer: Some("Caelus"),
            },
            gacha: GachaFunds {
                stellar_jade: 0,
                oneric_shards: 0,
            },
            materials: vec![],
            light_cones: vec![],
            relics: vec![],
            characters: vec![],
            recon_relics: vec![],
            trailblazer_id: Some(8001),
        };
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::Initialized(export),
                live: false,
            }))
            .await;

        // The export is kept as it arrived, and its Trailblazer id lands in the account's own column
        let held = store
            .lock()
            .await
            .held_accounts()
            .unwrap()
            .into_iter()
            .find(|held| held.uid == UID)
            .expect("the account is kept");
        assert_eq!(held.trailblazer, Some("Caelus".to_owned()));
        assert_eq!(held.trailblazer_id, Some(8001));
        assert!(held.last_export.is_some());
    }

    #[tokio::test]
    async fn a_kept_warp_carries_its_accounting_line() {
        const UID: u32 = 801234567;
        let store = Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap()));
        let mut worker = Worker::new(store.clone(), Arc::new(|_| {}), broadcast::channel(EVENTS_KEPT).0, no_sync_errors());
        let request = fribbels::Pull {
            gacha_id: 1001,
            request_no: Some(1),
            captured_at: crate::warps::from_second(1_700_000_000),
            banner: None,
            items: vec![
                fribbels::PulledItem {
                    item_id: 1006,
                    rarity: Some(3),
                },
                fribbels::PulledItem {
                    item_id: 1001,
                    rarity: Some(4),
                },
            ],
        };
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::Pulled(request.clone()),
                live: false,
            }))
            .await;

        let lines = store.lock().await.accounting(UID, None, None, None).unwrap();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].kind, "pull");
        // The line is timed when the capture saw the pull, and says what the batch was
        assert_eq!(lines[0].time, crate::warps::from_second(1_700_000_000));
        assert_eq!(lines[0].detail, serde_json::json!({"gacha_id": 1001, "num": 2, "request_no": 1}));

        // The same request again is a repeat, not a change: it keeps no second line
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::Pulled(request),
                live: false,
            }))
            .await;
        assert_eq!(store.lock().await.accounting(UID, None, None, None).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn both_currencies_carry_a_line_whenever_the_capture_says_them() {
        const UID: u32 = 801234567;
        let store = Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap()));
        let mut worker = Worker::new(store.clone(), Arc::new(|_| {}), broadcast::channel(EVENTS_KEPT).0, no_sync_errors());
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::FundsChanged(GachaFunds {
                    stellar_jade: 1600,
                    oneric_shards: 30,
                }),
                live: false,
            }))
            .await;

        // Each currency keeps its balance as it now stands; the delta is read off the rows
        // around them, so no line says what moved
        let lines = store.lock().await.accounting(UID, None, None, None).unwrap();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].kind, "currency");
        assert_eq!(lines[0].detail, serde_json::json!({"name": "stellar jade", "balance": 1600}));
        assert_eq!(lines[1].detail, serde_json::json!({"name": "oneiric shard", "balance": 30}));

        // The accounts table still keeps the balance as it always did
        let state = store.lock().await.export_state(UID).unwrap().expect("the account stands");
        assert_eq!(
            state.funds,
            Some(GachaFunds {
                stellar_jade: 1600,
                oneric_shards: 30
            })
        );
    }

    #[tokio::test]
    async fn what_the_export_seeds_stays_whole_through_what_the_account_loses() {
        const UID: u32 = 801234567;
        let store = Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap()));
        let mut worker = Worker::new(store.clone(), Arc::new(|_| {}), broadcast::channel(EVENTS_KEPT).0, no_sync_errors());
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
        let light_cone = fribbels::LightCone {
            _uid: 9,
            ..Default::default()
        };
        let export = fribbels::Export {
            source: "reliquary_archiver",
            build: "test",
            version: 4,
            metadata: fribbels::Metadata {
                uid: Some(UID),
                trailblazer: None,
            },
            gacha: GachaFunds::default(),
            materials: vec![],
            light_cones: vec![light_cone.clone()],
            relics: vec![relic.clone()],
            characters: vec![],
            recon_relics: vec![],
            trailblazer_id: None,
        };
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::Initialized(export),
                live: false,
            }))
            .await;

        // The export seeds both held-items tables, the whole item and all
        let held = store.lock().await.held_relics(UID).unwrap();
        assert_eq!(held.len(), 1);
        assert!(!held[0].1);
        let stored: serde_json::Value = serde_json::from_str(&held[0].0).unwrap();
        // The relic's id a string, as the export serializes it
        assert_eq!(stored["_uid"], serde_json::json!("7"));
        assert_eq!(
            stored["substats"],
            serde_json::json!([{"key": "ATK%", "value": 5.4, "count": 1, "step": 0}])
        );
        let cones = store.lock().await.held_light_cones(UID).unwrap();
        assert_eq!(cones.len(), 1);
        assert!(!cones[0].1);

        // The account loses them: the held rows stay, flagged and still whole, and the
        // accounting says by their ids which went
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::RelicsDeleted(vec![7]),
                live: false,
            }))
            .await;
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::LightConesDeleted(vec![9]),
                live: false,
            }))
            .await;
        let held = store.lock().await.held_relics(UID).unwrap();
        assert_eq!(held.len(), 1);
        assert!(held[0].1);
        let cones = store.lock().await.held_light_cones(UID).unwrap();
        assert_eq!(cones.len(), 1);
        assert!(cones[0].1);
        let lines = store.lock().await.accounting(UID, None, None, None).unwrap();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].detail, serde_json::json!({"id": 7}));
        assert_eq!(lines[1].kind, "light cone");
        assert_eq!(lines[1].detail, serde_json::json!({"id": 9}));

        // Seen again, they're the account's once more — the changed lines upsert the held rows
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::RelicsChanged(vec![relic]),
                live: false,
            }))
            .await;
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::LightConesChanged(vec![light_cone]),
                live: false,
            }))
            .await;
        assert!(!store.lock().await.held_relics(UID).unwrap()[0].1);
        assert!(!store.lock().await.held_light_cones(UID).unwrap()[0].1);
    }

    #[tokio::test]
    async fn a_changed_character_or_material_carries_its_whole_self() {
        const UID: u32 = 801234567;
        let store = Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap()));
        let mut worker = Worker::new(store.clone(), Arc::new(|_| {}), broadcast::channel(EVENTS_KEPT).0, no_sync_errors());
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::CharactersChanged(vec![fribbels::Character {
                    id: 8001,
                    name: "The Trailblazer".into(),
                    ..Default::default()
                }]),
                live: false,
            }))
            .await;
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::MaterialsChanged(vec![Material {
                    id: 1,
                    name: "Credit".into(),
                    count: 300,
                    ..Default::default()
                }]),
                live: false,
            }))
            .await;

        let lines = store.lock().await.accounting(UID, None, None, None).unwrap();
        assert_eq!(lines.len(), 2);
        // The whole item, as the export serializes it — its id a string, as DisplayFromStr says
        assert_eq!(lines[0].kind, "character");
        assert_eq!(lines[0].detail["id"], serde_json::json!("8001"));
        assert_eq!(lines[0].detail["name"], serde_json::json!("The Trailblazer"));
        assert_eq!(lines[1].kind, "material");
        assert_eq!(lines[1].detail["id"], serde_json::json!("1"));
        assert_eq!(lines[1].detail["count"], serde_json::json!(300));
    }

    #[tokio::test]
    async fn banners_the_game_describes_are_shown_as_they_come_in() {
        const UID: u32 = 801234567;
        let shown = Arc::new(Mutex::new(Vec::new()));
        let heard = shown.clone();
        let mut worker = Worker::new(
            Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap())),
            Arc::new(move |update| {
                if let Update::Summary(summary) = update {
                    let banners: Vec<u32> = summary.banners.iter().map(|b| b.gacha_id).collect();
                    heard.lock().unwrap().push((summary.uid, banners));
                }
            }),
            broadcast::channel(EVENTS_KEPT).0,
            no_sync_errors(),
        );
        // As on login: the account is shown first, then the game describes its banners
        worker.handle(Command::Show(UID)).await;
        let banner = Banner {
            gacha_id: 2142,
            begin: crate::warps::from_second(1_700_000_000),
            end: None,
            rate_up: vec![1006, 1105],
        };
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::Banners(vec![banner]),
                live: false,
            }))
            .await;
        assert_eq!(*shown.lock().unwrap(), [(UID, vec![]), (UID, vec![2142])]);
    }

    #[tokio::test]
    async fn an_authkey_that_cant_be_saved_is_told() {
        const UID: u32 = 801234567;
        let path = std::env::temp_dir().join(format!("rqa-warps-authkey-{}.sqlite3", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let notices = Arc::new(Mutex::new(Vec::new()));
        let heard = notices.clone();
        let mut worker = Worker::new(
            Arc::new(tokio::sync::Mutex::new(Store::open(&path).unwrap())),
            Arc::new(move |update| {
                if let Update::Notice(notice) = update {
                    heard.lock().unwrap().push(notice);
                }
            }),
            broadcast::channel(EVENTS_KEPT).0,
            no_sync_errors(),
        );
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TRIGGER refuse BEFORE INSERT ON authkeys BEGIN SELECT RAISE(ABORT, 'refused'); END")
            .unwrap();
        worker
            .handle(Command::Capture(Captured {
                uid: UID,
                event: CaptureEvent::WarpAuthkey(Authkey("key".into())),
                live: true,
            }))
            .await;
        drop(worker);
        let _ = std::fs::remove_file(&path);
        assert_eq!(*notices.lock().unwrap(), [Notice::KeySaveFailed("refused".into())]);
    }

    #[tokio::test]
    async fn an_exported_csv_imports_into_another_database_and_again_adds_nothing() {
        const UID: u32 = 801234567;
        let notices = Arc::new(Mutex::new(Vec::new()));
        let worker = |notices: &Arc<Mutex<Vec<Notice>>>| {
            let heard = notices.clone();
            Worker::new(
                Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap())),
                Arc::new(move |update| {
                    if let Update::Notice(notice) = update {
                        heard.lock().unwrap().push(notice);
                    }
                }),
                broadcast::channel(EVENTS_KEPT).0,
                no_sync_errors(),
            )
        };
        let pull = |n: i64, item_id: u32, rarity: u8| Pull {
            id: Some(1_700_000_000_000_000_067 + n * 100),
            uid: UID,
            pool: Pool::Character,
            gacha_id: 2142,
            item_id,
            rarity,
            time: crate::warps::from_second(1_700_000_000 + n),
            request_no: None,
            batch_index: 0,
            sources: Sources::API,
            row: None,
        };
        let mut from = worker(&notices);
        from.store
            .lock()
            .await
            .merge_history(UID, &[pull(0, 20000, 3), pull(1, 1006, 5)], Sources::API)
            .unwrap();
        let path = std::env::temp_dir().join(format!("rqa-warps-{}.csv", std::process::id()));
        from.handle(Command::ExportCsv {
            path: path.clone(),
            uid: UID,
        })
        .await;

        let mut into = worker(&notices);
        into.handle(Command::ImportCsv {
            content: std::fs::read(&path).unwrap(),
            uid: UID,
        })
        .await;
        into.handle(Command::ImportCsv {
            content: std::fs::read(&path).unwrap(),
            uid: UID,
        })
        .await;
        // Another account's warps are turned away
        into.handle(Command::ImportCsv {
            content: std::fs::read(&path).unwrap(),
            uid: UID + 1,
        })
        .await;
        let _ = std::fs::remove_file(&path);

        let mut kept = into.store.lock().await.pulls(UID).unwrap();
        kept.sort_by_key(Pull::sort_key);
        assert_eq!(
            kept.iter()
                .map(|p| (p.id, p.item_id, p.rarity, p.time.as_second()))
                .collect::<Vec<_>>(),
            [
                (pull(0, 0, 0).id, 20000, 3, 1_700_000_000),
                (pull(1, 0, 0).id, 1006, 5, 1_700_000_001)
            ]
        );
        assert!(kept.iter().all(|p| p.sources == Sources::CSV));
        let imported = |new, known| Notice::CsvImported { new, known, without_id: 0 };
        let notices = notices.lock().unwrap();
        assert_eq!(notices[..3], [Notice::Exported { pulls: 2, path }, imported(2, 0), imported(0, 2)]);
        assert!(matches!(notices[3], Notice::PullsOfAnotherAccount { uid, .. } if uid == UID + 1));
    }

    #[tokio::test]
    async fn outcomes_known_from_banners_survive_a_csv_round_trip_and_guesses_do_not() {
        const UID: u32 = 801234567;
        let pull = |n: i64, gacha_id: u32, item_id: u32, rarity: u8| Pull {
            id: Some(1_700_000_000_000_000_067 + n * 100),
            uid: UID,
            pool: Pool::Character,
            gacha_id,
            item_id,
            rarity,
            time: crate::warps::from_second(1_700_000_000 + n),
            request_no: None,
            batch_index: 0,
            sources: Sources::API,
            row: None,
        };
        let mut from = Worker::new(
            Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap())),
            Arc::new(|_| {}),
            broadcast::channel(EVENTS_KEPT).0,
            no_sync_errors(),
        );
        let pulls = [
            pull(0, 2142, 1003, 5),
            pull(1, 2142, 1105, 4),
            pull(2, 2142, 1006, 5),
            pull(3, 2142, 20000, 3),
            pull(4, 2143, 1102, 5),
        ];
        let mut store_write = from.store.lock().await;
        store_write.merge_history(UID, &pulls, Sources::API).unwrap();
        // The history reaches back to the account's first warp, so its first 50/50s are known
        store_write.set_request_counter(UID, 0).unwrap();
        let mut known = RateUps::new();
        known.insert(2142, Featured {
            items: [1006, 1105].into_iter().collect(),
            not: [1003].into_iter().collect(),
        });
        store_write.add_rate_ups(&known).unwrap();
        drop(store_write);
        let path = std::env::temp_dir().join(format!("rqa-warps-outcomes-{}.csv", std::process::id()));
        from.handle(Command::ExportCsv {
            path: path.clone(),
            uid: UID,
        })
        .await;
        let text = std::fs::read_to_string(&path).unwrap();
        let results: Vec<&str> = text.lines().skip(1).map(|row| row.rsplit(',').next().unwrap()).collect();
        // 1102 is only taken for featured by not being a standard 5 star
        assert_eq!(results, ["lost", "won", "guaranteed", "", ""]);

        let mut into = Worker::new(
            Arc::new(tokio::sync::Mutex::new(Store::open_in_memory().unwrap())),
            Arc::new(|_| {}),
            broadcast::channel(EVENTS_KEPT).0,
            no_sync_errors(),
        );
        into.handle(Command::ImportCsv {
            content: std::fs::read(&path).unwrap(),
            uid: UID,
        })
        .await;
        let _ = std::fs::remove_file(&path);
        let guard_into = into.store.lock().await;
        assert_eq!(guard_into.rate_ups().unwrap(), known);
        let outcomes = |store: &Store| {
            let mut pulls = store.pulls(UID).unwrap();
            pulls.sort_by_key(Pull::sort_key);
            let refs: Vec<&Pull> = pulls.iter().collect();
            let db = get_database();
            let stats = pool_stats(
                Pool::Character,
                &refs,
                &store.rate_ups().unwrap(),
                &Default::default(),
                true,
                |item| db.warp_item_rarity(item),
            );
            stats.recent.iter().map(|r| r.outcome).collect::<Vec<_>>()
        };
        let guard_from = from.store.lock().await;
        assert_eq!(outcomes(&guard_into), outcomes(&guard_from));
    }

    #[test]
    fn live_requests_without_a_counter_count_apart_on_different_banners() {
        const UID: u32 = 801234567;
        let mut store = Store::open_in_memory().unwrap();
        for (gacha_id, items) in [(1001, vec![20000]), (2142, vec![20000, 20001])] {
            let request = fribbels::Pull {
                gacha_id,
                request_no: None,
                captured_at: crate::warps::from_second(1_700_000_000),
                banner: None,
                items: items
                    .into_iter()
                    .map(|item_id| fribbels::PulledItem { item_id, rarity: Some(3) })
                    .collect(),
            };
            store.record_live(UID, &request).unwrap();
        }
        let summary = summary(&store, UID, crate::warps::from_second(1_700_000_100)).unwrap();
        assert_eq!((summary.total, summary.requests), (3, 2));
        assert_eq!(summary.session(crate::warps::from_second(1_700_000_000)).count(), 3);
        assert_eq!(summary.session(crate::warps::from_second(1_700_000_001)).count(), 0);
    }

    #[tokio::test]
    async fn a_correction_is_kept_and_told_of() {
        const UID: u32 = 801234567;
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-correct-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let service = WarpService::start(Some(dir.join("warps.sqlite3")), |_| {})
            .await
            .expect("the service starts");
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
        let mut events = service.subscribe();

        // The correction is kept, and the /ws clients hear the whole history it moves
        service
            .correct(UID, Pool::Character, row, Place::After, &Correction {
                pity5: Some(50),
                ..Default::default()
            })
            .await
            .unwrap();
        let WarpEvent::PullsConfirmed { uid, pulls } = events.recv().await.expect("the correction is told of");
        assert_eq!(uid, UID);
        assert_eq!(pulls.len(), 1);
        assert!(pulls[0].corrected);

        // An empty correction removes it, and says so
        service
            .correct(UID, Pool::Character, row, Place::After, &Correction::default())
            .await
            .unwrap();
        let WarpEvent::PullsConfirmed { pulls, .. } = events.recv().await.expect("the removal is told of");
        assert!(!pulls[0].corrected);

        service.finish().await;
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

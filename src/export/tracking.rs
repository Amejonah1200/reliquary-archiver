//! The accounting lines `--log-tracking` asks for: one per change to an account's gacha currency,
//! pulls or credits, plus with `full` one per change to its relics, light cones, characters and
//! materials.
//!
//! They are not the ordinary log lines, which say what a packet held. An accounting line says what
//! became of the account, and names the thing that changed: `num` is how many, and the item itself
//! is carried by its own fields (`name`, `level`, `slot`, `id`), so a deleted light cone is logged
//! as that light cone, not as a count going down. They are off unless the flag turns them on, and
//! every helper checks that before logging anything.
//!
//! The same changes are counted for `/metrics` before that check, so it keeps adding up whether the
//! flag was given. The account's bag of materials is counted that way too: every stack at the number it
//! now holds, from the packet that first shows it, since `/metrics` reports the inventory rather than
//! only what moved.

use std::num::NonZeroI64;
use std::path::Path;
use std::sync::atomic::{AtomicU8, Ordering};

use tracing::{debug, info};

use crate::export::fribbels::{Character, LightCone, Material, Relic};
#[cfg(feature = "metrics")]
use crate::metrics;

/// The target every accounting line goes to. It matches `reliquary_archiver` by prefix, so it prints
/// at the usual verbosity, and `RUST_LOG=reliquary_archiver::gacha=warn` can quiet it on its own.
pub const TARGET: &str = "reliquary_archiver::gacha";

/// How much of the accounting the flag asks for, wider ones including the narrower ones
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Tracking {
    /// Nothing beyond the ordinary log lines
    Off,
    /// Pulls, gacha currency and credits
    Gacha,
    /// What [`Tracking::Gacha`] covers, plus the account's relics, light cones, characters and materials
    Full,
}

/// What was asked for at startup, read by every change the capture or the database makes
static MODE: AtomicU8 = AtomicU8::new(0);

/// The codes [`MODE`] keeps, widest last so a comparison says which one covers a change
const OFF: u8 = 0;
const GACHA: u8 = 1;
const FULL: u8 = 2;

impl Tracking {
    /// Turns the accounting lines on for the rest of the run, before anything is captured
    pub fn set(mode: Self) {
        MODE.store(mode.code(), Ordering::Relaxed);
    }

    /// What the flag was given
    pub fn current() -> Self {
        Self::from_code(MODE.load(Ordering::Relaxed))
    }

    fn code(self) -> u8 {
        match self {
            Tracking::Off => OFF,
            Tracking::Gacha => GACHA,
            Tracking::Full => FULL,
        }
    }

    fn from_code(code: u8) -> Self {
        match code {
            GACHA => Tracking::Gacha,
            FULL => Tracking::Full,
            _ => Tracking::Off,
        }
    }

    /// Whether a pull, currency or credit change gets a line
    fn tracks_gacha(self) -> bool {
        self >= Tracking::Gacha
    }

    /// Whether the account's items get a line each, not just a count per packet
    fn tracks_items(self) -> bool {
        self == Tracking::Full
    }
}

/// `num` pulls drawn from banner `gacha_id`. `request_no` is the account's warp request counter for
/// them, when the capture saw it
pub fn pulls(uid: Option<u32>, gacha_id: u32, num: usize, request_no: Option<u32>) {
    counted!(metrics::pulls(uid, gacha_id, num));
    if !Tracking::current().tracks_gacha() {
        return;
    }
    match request_no {
        Some(request_no) => info!(target: TARGET, uid, gacha_id, request_no, num, "pulls drawn"),
        None => info!(target: TARGET, uid, gacha_id, num, "pulls drawn"),
    }
}

/// One of the `num` pulls drawn from `gacha_id`: item `item_id`, named by the game's data, of the
/// `rarity` it says. Only with `--log-tracking full`, which accounts for what each pull gave
pub fn pulled_item(uid: Option<u32>, gacha_id: u32, item_id: u32, name: &str, rarity: Option<u8>) {
    counted!(metrics::pulled_item(uid, gacha_id, item_id, rarity));
    if !Tracking::current().tracks_items() {
        return;
    }
    match rarity {
        Some(rarity) => info!(target: TARGET, uid, gacha_id, item_id, name, rarity, "pull gave an item"),
        None => info!(target: TARGET, uid, gacha_id, item_id, name, "pull gave an item of a rarity this version doesn't know"),
    }
}

/// The account's balance of `currency` is now `num`, moved by `delta`. Without a balance known
/// before there is nothing to move from, so the line says it is the first one seen
pub fn currency(uid: Option<u32>, currency: &'static str, num: u32, delta: Option<NonZeroI64>) {
    debug!(
        uid = uid,
        currency,
        num,
        delta,
        logged = Tracking::current().tracks_gacha(),
        "currency change reached tracking (counted for /metrics, logged only when --log-tracking)"
    );
    counted!(metrics::currency(uid, currency, num, delta));
    if !Tracking::current().tracks_gacha() {
        return;
    }
    match delta {
        Some(delta) => info!(target: TARGET, uid, currency, num, delta, "currency balance"),
        None => info!(target: TARGET, uid, currency, num, "currency balance first seen"),
    }
}

/// What the account holds of one kind, as a baseline for the item lines that follow it. Only with
/// `--log-tracking full`
pub fn holdings(uid: Option<u32>, what: &'static str, num: usize) {
    counted!(metrics::holdings(uid, what, num));
    if !Tracking::current().tracks_items() {
        return;
    }
    info!(target: TARGET, uid, what, num, "holdings");
}

/// The account's whole bag of materials, every stack at the number it now holds. It goes to `/metrics`
/// in the packet that first shows the bag too, so the exposition is the inventory rather than only what
/// later moved; the lines stay per-kind, since naming every stack a login brings is not accounting for
/// a change
pub fn material_inventory(uid: Option<u32>, materials: &[Material]) {
    debug!(
        uid = uid,
        stacks = materials.len(),
        "material inventory reached tracking (counted for /metrics, per-stack lines are not accounting lines)"
    );
    counted!(metrics::material_inventory(uid, materials));
}

/// A relic the account gained, changed or lost, named by its set, slot and mainstat, with its sub
/// stats so a deleted one can still be rebuilt from the record
pub fn relic(uid: Option<u32>, action: &'static str, relic: &Relic) {
    counted!(metrics::item_changed(uid, "relic", action));
    if !Tracking::current().tracks_items() {
        return;
    }
    info!(
        target: TARGET,
        uid,
        kind = "relic",
        action,
        item_uid = relic._uid,
        set_id = relic.set_id,
        name = %relic.name,
        slot = relic.slot,
        rarity = relic.rarity,
        level = relic.level,
        mainstat = %relic.mainstat,
        substats = %serde_json::to_string(&relic.substats).unwrap_or_default(),
        location = %relic.location,
        "relic changed"
    );
}

/// A light cone the account gained, changed or lost, named and at the level it now has
pub fn light_cone(uid: Option<u32>, action: &'static str, cone: &LightCone) {
    counted!(metrics::item_changed(uid, "light_cone", action));
    if !Tracking::current().tracks_items() {
        return;
    }
    info!(
        target: TARGET,
        uid,
        kind = "light cone",
        action,
        item_uid = cone._uid,
        id = cone.id,
        name = %cone.name,
        level = cone.level,
        ascension = cone.ascension,
        superimposition = cone.superimposition,
        location = %cone.location,
        "light cone changed"
    );
}

/// A character the account gained or changed, at the level and eidolon it now has
pub fn character(uid: Option<u32>, action: &'static str, character: &Character) {
    counted!(metrics::item_changed(uid, "character", action));
    if !Tracking::current().tracks_items() {
        return;
    }
    info!(
        target: TARGET,
        uid,
        kind = "character",
        action,
        id = character.id,
        name = %character.name,
        combat_path = %character.path,
        level = character.level,
        ascension = character.ascension,
        eidolon = character.eidolon,
        "character changed"
    );
}

/// A material stack that changed: `num` of `name` the account now has, `delta` how many moved
pub fn material(uid: Option<u32>, material: &Material, delta: Option<i64>) {
    // A stack first seen is not a change, so only a moved one is counted. The sign is read off the
    // option rather than bound, so a build without the `metrics` feature — where the counting below
    // compiles out — doesn't warn of an unused binding
    if delta.is_some() {
        counted!(metrics::item_changed(
            uid,
            "material",
            if delta.is_some_and(|moved| moved < 0) { "lost" } else { "gained" }
        ));
    }
    if !Tracking::current().tracks_items() {
        return;
    }
    match delta {
        Some(delta) => {
            info!(target: TARGET, uid, kind = "material", id = material.id, name = %material.name, num = material.count, delta, "material count")
        }
        None => {
            info!(target: TARGET, uid, kind = "material", id = material.id, name = %material.name, num = material.count, "material count first seen")
        }
    }
}

/// `num` pulls the capture saw were kept in the warp database, leaving `total` kept for the account
pub fn pull_recorded(uid: u32, gacha_id: u32, num: usize, total: usize) {
    counted!(metrics::pull_recorded(uid, num, total));
    if !Tracking::current().tracks_gacha() {
        return;
    }
    info!(target: TARGET, uid, gacha_id, source = "live", num, total, "pulls kept");
}

/// `num` of the account's pulls the database learned from `source` (`history`, `SRS`, `CSV`):
/// `added` it never had, `confirmed` live ones that got their ids, leaving `total` kept
pub fn pulls_merged(uid: u32, source: &'static str, added: usize, confirmed: usize, total: usize) {
    counted!(metrics::pulls_merged(uid, source, added, confirmed, total));
    if !Tracking::current().tracks_gacha() {
        return;
    }
    info!(target: TARGET, uid, source, num = added + confirmed, added, confirmed, total, "pulls merged");
}

/// `num` live pulls the game's history never recognized were dropped, leaving `total` kept
pub fn pulls_dropped(uid: u32, num: usize, total: usize) {
    counted!(metrics::pulls_dropped(uid, num, total));
    if !Tracking::current().tracks_gacha() {
        return;
    }
    info!(target: TARGET, uid, source = "live", num, total, "pulls dropped");
}

/// `num` of the account's pulls were written to `path`
pub fn pulls_exported(uid: u32, num: usize, path: &Path) {
    counted!(metrics::pulls_exported(uid, num));
    if !Tracking::current().tracks_gacha() {
        return;
    }
    info!(target: TARGET, uid, source = "export", num, path = %path.display(), "pulls exported");
}

/// `num` of the account's pulls were sent to whoever asked the web server for them
pub fn pulls_downloaded(uid: u32, num: usize) {
    counted!(metrics::pulls_downloaded(uid, num));
    if !Tracking::current().tracks_gacha() {
        return;
    }
    info!(target: TARGET, uid, source = "export", num, "pulls downloaded");
}

#[cfg(test)]
mod tests {
    // `with_filter` and `Registry::with` are trait methods, so they need their traits in scope
    use tracing_subscriber::prelude::*;

    use super::*;

    /// The mode is one global, so the tests that set it run one at a time
    static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Logs through a subscriber of its own and returns what got through
    fn logged_through(mode: Tracking) -> String {
        let _guard = LOCK.lock().unwrap();
        let lines = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let writer = {
            let lines = lines.clone();
            move || Collect(lines.clone())
        };
        let subscriber = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(writer)
            .with_filter(tracing::level_filters::LevelFilter::INFO);

        Tracking::set(mode);
        tracing::subscriber::with_default(tracing_subscriber::Registry::default().with(subscriber), || {
            pulls(Some(602857786), 2142, 10, Some(1280));
            currency(Some(602857786), "oneiric shard", 30_000, Some(NonZeroI64::new(-2_000).unwrap()));
            currency(Some(602857786), "stellar jade", 1_200, None);
            pull_recorded(602857786, 2142, 10, 1280);
            pulls_merged(602857786, "history", 3, 10, 1283);
            light_cone(Some(602857786), "deleted", &LightCone {
                id: 23065,
                name: "Some Found Memories".into(),
                level: 20,
                ascension: 1,
                superimposition: 2,
                location: "Equipped: 8001".into(),
                _uid: 602857786,
                lock: false,
            });
        });

        String::from_utf8(lines.lock().unwrap().clone()).unwrap()
    }

    struct Collect(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Collect {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn nothing_is_logged_until_the_flag_is_set() {
        assert!(logged_through(Tracking::Off).is_empty());
        assert_eq!(Tracking::current(), Tracking::Off);
    }

    #[test]
    fn gacha_accounts_for_pulls_currency_and_the_database() {
        let lines = logged_through(Tracking::Gacha);
        assert!(lines.contains("pulls drawn"));
        assert!(lines.contains("currency balance"));
        assert!(lines.contains("pulls kept"));
        assert!(lines.contains("pulls merged"));
        // which light cone was gone is an item line, and item lines are `full` only
        assert!(!lines.contains("light cone changed"));
    }

    #[test]
    fn full_names_the_item_that_changed() {
        let lines = logged_through(Tracking::Full);
        assert!(lines.contains("light cone changed"));
        assert!(lines.contains("Some Found Memories"));
        // `&str` fields are rendered quoted, unlike the ones logged with `%`
        assert!(lines.contains(r#"action="deleted""#));
    }
}

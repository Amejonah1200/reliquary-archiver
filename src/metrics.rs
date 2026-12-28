//! Prometheus metrics: the changes the capture and the warp database make, counted rather than logged.
//!
//! The accounting lines `--log-tracking` asks for say what became of an account one at a time. These
//! counts say the same thing as numbers a scraper reads: pulls drawn per banner, what an account's
//! currency and holdings stand at, every stack in its bag of materials, and what the warp database
//! kept, merged, dropped, exported and downloaded. Counting is separate from those lines, so it keeps
//! adding up with `--log-tracking` off.
//!
//! [`install`] sets up where the numbers go, [`render`] gives them in the format Prometheus scrapes,
//! and the WebSocket server answers `/metrics` with it. The whole module is the `metrics` feature, so
//! a build without it has no counting and no `/metrics` route.
//!
//! A run that opens the warp database counts what the last run kept of each account's export first
//! ([`preloaded`]), so the exposition says where an account last stood rather than nothing until it
//! logs in again.

use tracing::debug;

use crate::export::fribbels::{ExportState, Material};

/// What every counter and gauge is called, all prefixed so they don't collide with the metrics of
/// whatever else reports into the same registry.
mod names {
    pub const PACKETS_TOTAL: &str = "reliquary_packets_total";
    pub const PACKET_BYTES_TOTAL: &str = "reliquary_packet_bytes_total";
    pub const MESSAGES_TOTAL: &str = "reliquary_messages_total";
    pub const DECODE_ERRORS_TOTAL: &str = "reliquary_decode_errors_total";
    pub const DECRYPTION_KEY_MISSING_TOTAL: &str = "reliquary_decryption_key_missing_total";
    pub const CONNECTIONS_TOTAL: &str = "reliquary_connections_total";
    pub const CONNECTION_OPEN: &str = "reliquary_connection_open";
    pub const LOGINS_TOTAL: &str = "reliquary_logins_total";
    pub const STALLS_TOTAL: &str = "reliquary_stalls_total";
    pub const STALLED: &str = "reliquary_capture_stalled";
    pub const WEBSOCKET_CLIENTS: &str = "reliquary_websocket_clients";

    pub const PULLS_TOTAL: &str = "reliquary_pulls_total";
    pub const PULL_ITEMS_TOTAL: &str = "reliquary_pull_items_total";
    pub const CURRENCY_BALANCE: &str = "reliquary_currency_balance";
    pub const CURRENCY_MOVES_TOTAL: &str = "reliquary_currency_moves_total";
    pub const HOLDINGS: &str = "reliquary_holdings";
    pub const MATERIAL_COUNT: &str = "reliquary_material_count";
    pub const ITEM_CHANGES_TOTAL: &str = "reliquary_item_changes_total";
    pub const PULLS_KEPT: &str = "reliquary_pulls_kept";
    pub const PULLS_RECORDED_TOTAL: &str = "reliquary_pulls_recorded_total";
    pub const PULLS_ADDED_TOTAL: &str = "reliquary_pulls_added_total";
    pub const PULLS_CONFIRMED_TOTAL: &str = "reliquary_pulls_confirmed_total";
    pub const PULLS_DROPPED_TOTAL: &str = "reliquary_pulls_dropped_total";
    pub const PULLS_EXPORTED_TOTAL: &str = "reliquary_pulls_exported_total";
    pub const PULLS_DOWNLOADED_TOTAL: &str = "reliquary_pulls_downloaded_total";
}

/// An account the change belongs to. Pulls the capture saw before it learned the account's id are
/// counted together under this, so nothing is lost rather than dropped for having no id yet.
const UNKNOWN_ACCOUNT: &str = "unknown";

/// The rarity of a pulled item this version of the game data doesn't name
const UNKNOWN_RARITY: &str = "unknown";

/// Sets up where the counts go, before anything is captured. Calling it again keeps the first setup.
pub fn install() {
    if metrics_prometheus::try_install().is_ok() {
        debug!("installed the Prometheus recorder into the default registry and described the metrics");
        describe();
    } else {
        debug!("a metrics recorder was already installed, keeping the first setup");
    }
}

/// Everything counted so far, in the text format Prometheus scrapes.
pub fn render() -> String {
    // An encoder failing would mean nothing was gathered, so an empty answer is the honest one
    let families = prometheus::default_registry().gather();
    prometheus::TextEncoder::new().encode_to_string(&families).unwrap_or_default()
}

/// What each metric means, so the exposition says more than the name. Descriptions reach the
/// registry through the recorder, which the `metrics` macros' own `description:` argument doesn't.
fn describe() {
    metrics::describe_counter!(names::PACKETS_TOTAL, "Packets read from the capture source.");
    metrics::describe_counter!(names::PACKET_BYTES_TOTAL, "Bytes read from the capture source.");
    metrics::describe_counter!(
        names::MESSAGES_TOTAL,
        "Game messages the exporters got, counted once however many sources saw the same one."
    );
    metrics::describe_counter!(names::DECODE_ERRORS_TOTAL, "Packets or commands that could not be decoded.");
    metrics::describe_counter!(
        names::DECRYPTION_KEY_MISSING_TOTAL,
        "Traffic that could not be decrypted, which means the game version isn't supported yet."
    );
    metrics::describe_counter!(names::CONNECTIONS_TOTAL, "Game connections the capture recognized.");
    metrics::describe_gauge!(names::CONNECTION_OPEN, "Whether a game connection is open right now.");
    metrics::describe_counter!(names::LOGINS_TOTAL, "Logins the capture read to the end.");
    metrics::describe_counter!(
        names::STALLS_TOTAL,
        "Times game traffic kept arriving while nothing decoded from it."
    );
    metrics::describe_gauge!(names::STALLED, "Whether game traffic keeps arriving while nothing decodes from it.");
    metrics::describe_gauge!(names::WEBSOCKET_CLIENTS, "Clients connected to the WebSocket server.");

    metrics::describe_counter!(names::PULLS_TOTAL, "Pulls drawn from a banner.");
    metrics::describe_counter!(names::PULL_ITEMS_TOTAL, "Items the pulls gave, by rarity.");
    metrics::describe_gauge!(names::CURRENCY_BALANCE, "What an account holds of a currency.");
    metrics::describe_counter!(names::CURRENCY_MOVES_TOTAL, "Currency an account gained or spent.");
    metrics::describe_gauge!(names::HOLDINGS, "How many of a kind of item an account holds.");
    metrics::describe_gauge!(
        names::MATERIAL_COUNT,
        "How many of a material the account holds, one line per stack in its bag."
    );
    metrics::describe_counter!(names::ITEM_CHANGES_TOTAL, "Items an account gained, changed or lost.");
    metrics::describe_gauge!(names::PULLS_KEPT, "Pulls kept for an account in the warp database.");
    metrics::describe_counter!(names::PULLS_RECORDED_TOTAL, "Pulls the capture kept in the warp database.");
    metrics::describe_counter!(
        names::PULLS_ADDED_TOTAL,
        "Pulls the warp database learned from history, Star Rail Station or a CSV."
    );
    metrics::describe_counter!(names::PULLS_CONFIRMED_TOTAL, "Live pulls a source confirmed and gave an id for.");
    metrics::describe_counter!(names::PULLS_DROPPED_TOTAL, "Live pulls no history recognized, dropped.");
    metrics::describe_counter!(names::PULLS_EXPORTED_TOTAL, "Pulls written to a CSV file.");
    metrics::describe_counter!(
        names::PULLS_DOWNLOADED_TOTAL,
        "Pulls sent to whoever asked the web server for them."
    );
}

/// A packet read from the capture source, whether or not it held game traffic.
pub fn packet_read(bytes: usize) {
    metrics::counter!(names::PACKETS_TOTAL).increment(1);
    metrics::counter!(names::PACKET_BYTES_TOTAL).increment(bytes as u64);
}

/// Game messages handed to the exporters after dropping the copies other sources saw first.
pub fn messages(num: usize) {
    metrics::counter!(names::MESSAGES_TOTAL).increment(num as u64);
}

/// A packet or command that could not be decoded. Capturing continues.
pub fn decode_error() {
    metrics::counter!(names::DECODE_ERRORS_TOTAL).increment(1);
}

/// Traffic that can't be decrypted, which means the game version isn't supported yet.
pub fn decryption_key_missing() {
    metrics::counter!(names::DECRYPTION_KEY_MISSING_TOTAL).increment(1);
}

/// A game connection the capture recognized, and whether one is open
pub fn connection_established() {
    metrics::counter!(names::CONNECTIONS_TOTAL).increment(1);
    metrics::gauge!(names::CONNECTION_OPEN).set(1.0);
}

/// The game connection ended
pub fn disconnected() {
    metrics::gauge!(names::CONNECTION_OPEN).set(0.0);
}

/// The game finished sending what a login brings
pub fn login_finished() {
    metrics::counter!(names::LOGINS_TOTAL).increment(1);
}

/// Traffic keeps arriving while nothing decodes from it
pub fn stalled() {
    metrics::counter!(names::STALLS_TOTAL).increment(1);
    metrics::gauge!(names::STALLED).set(1.0);
}

/// Decoding again after [`stalled`]
pub fn recovered() {
    metrics::gauge!(names::STALLED).set(0.0);
}

/// How many clients are connected to the WebSocket server
pub fn websocket_clients(num: usize) {
    metrics::gauge!(names::WEBSOCKET_CLIENTS).set(num as f64);
}

/// `num` pulls drawn from banner `gacha_id` by account `uid`.
pub fn pulls(uid: Option<u32>, gacha_id: u32, num: usize) {
    metrics::counter!(names::PULLS_TOTAL, "uid" => account(uid), "gacha_id" => gacha_id.to_string()).increment(num as u64);
}

/// One of the pulled items: `item_id` of the `rarity` the game's data says it has.
pub fn pulled_item(uid: Option<u32>, gacha_id: u32, item_id: u32, rarity: Option<u8>) {
    metrics::counter!(
        names::PULL_ITEMS_TOTAL,
        "uid" => account(uid),
        "gacha_id" => gacha_id.to_string(),
        "item_id" => item_id.to_string(),
        "rarity" => rarity.map(|rarity| rarity.to_string()).unwrap_or_else(|| UNKNOWN_RARITY.to_string())
    )
    .increment(1);
}

/// The account's balance of `currency` is now `num`. `delta` is what moved it, counted as gained or
/// spent; a balance first seen has nothing that moved it, so only the balance is recorded.
pub fn currency(uid: Option<u32>, currency: &'static str, num: u32, delta: Option<i64>) {
    debug!(uid = account(uid), currency, num, delta, "counting a currency balance");
    metrics::gauge!(names::CURRENCY_BALANCE, "uid" => account(uid), "currency" => currency).set(num as f64);
    if let Some(delta) = delta {
        let direction = if delta < 0 { "spent" } else { "gained" };
        metrics::counter!(names::CURRENCY_MOVES_TOTAL, "uid" => account(uid), "currency" => currency, "direction" => direction)
            .increment(delta.unsigned_abs());
    }
}

/// How many of one kind of item the account holds
pub fn holdings(uid: Option<u32>, what: &'static str, num: usize) {
    metrics::gauge!(names::HOLDINGS, "uid" => account(uid), "kind" => what).set(num as f64);
}

/// The account's whole bag of materials, one gauge per stack. The packet that first shows the bag is
/// counted like any other, so the exposition says what the account holds from the first inventory it
/// saw rather than only what later moved. Relics and light cones are left out: each of those is an
/// individual thing with its own affixes and level, so they are counted by kind, and Credits are the
/// account's money even though the game sends them in the bag, which is why they are a balance instead
pub fn material_inventory(uid: Option<u32>, materials: &[Material]) {
    debug!(
        uid = account(uid),
        stacks = materials.iter().filter(|material| !material.is_credit()).count(),
        "counting the account's material bag"
    );
    for material in materials.iter().filter(|material| !material.is_credit()) {
        metrics::gauge!(
            names::MATERIAL_COUNT,
            "uid" => account(uid),
            "id" => material.id.to_string(),
            "name" => material.name.clone()
        )
        .set(material.count as f64);
    }
}

/// What the last run left of an account, counted before this run captures anything, so the exposition
/// starts where the account last stood rather than showing nothing until its login arrives. Nothing
/// this run moved these balances, so they are recorded as balances first seen
pub fn preloaded(uid: u32, state: &ExportState) {
    if let Some(funds) = state.funds {
        currency(Some(uid), "stellar jade", funds.stellar_jade, None);
        currency(Some(uid), "oneeric shard", funds.oneric_shards, None);
    }
    // Credits ride in the bag of materials but are the account's money, so they count as currency,
    // as the capture counts them
    if let Some(credit) = state.credit {
        currency(Some(uid), "Credit", credit, None);
    }
    if let Some(num) = state.relics {
        holdings(Some(uid), "relics", num);
    }
    if let Some(num) = state.light_cones {
        holdings(Some(uid), "light cones", num);
    }
    if let Some(num) = state.materials {
        holdings(Some(uid), "materials", num);
    }
    if let Some(num) = state.characters {
        holdings(Some(uid), "characters", num);
    }
}

/// What the database keeps of an account's pulls, counted before this run captures anything, so the
/// gauge starts at what the last run kept rather than nothing until the run records a pull
pub fn preloaded_pulls(uid: u32, total: usize) {
    kept(uid, total);
}

/// One item of `kind` the account gained, changed or lost through `action`
pub fn item_changed(uid: Option<u32>, kind: &'static str, action: &'static str) {
    metrics::counter!(names::ITEM_CHANGES_TOTAL, "uid" => account(uid), "kind" => kind, "action" => action).increment(1);
}

/// `num` pulls the capture saw were kept, leaving `total` kept for the account
pub fn pull_recorded(uid: u32, num: usize, total: usize) {
    metrics::counter!(names::PULLS_RECORDED_TOTAL, "uid" => account(Some(uid))).increment(num as u64);
    kept(uid, total);
}

/// `num` of the account's pulls learned from `source`: `added` it never had, `confirmed` live ones
/// that got their ids, leaving `total` kept
pub fn pulls_merged(uid: u32, source: &'static str, added: usize, confirmed: usize, total: usize) {
    metrics::counter!(names::PULLS_ADDED_TOTAL, "uid" => account(Some(uid)), "source" => source).increment(added as u64);
    metrics::counter!(names::PULLS_CONFIRMED_TOTAL, "uid" => account(Some(uid)), "source" => source).increment(confirmed as u64);
    kept(uid, total);
}

/// `num` live pulls no history recognized were dropped, leaving `total` kept
pub fn pulls_dropped(uid: u32, num: usize, total: usize) {
    metrics::counter!(names::PULLS_DROPPED_TOTAL, "uid" => account(Some(uid))).increment(num as u64);
    kept(uid, total);
}

/// `num` of the account's pulls were written to a file
pub fn pulls_exported(uid: u32, num: usize) {
    metrics::counter!(names::PULLS_EXPORTED_TOTAL, "uid" => account(Some(uid))).increment(num as u64);
}

/// `num` of the account's pulls were sent to whoever asked the web server for them
pub fn pulls_downloaded(uid: u32, num: usize) {
    metrics::counter!(names::PULLS_DOWNLOADED_TOTAL, "uid" => account(Some(uid))).increment(num as u64);
}

/// What the warp database keeps for an account
fn kept(uid: u32, total: usize) {
    metrics::gauge!(names::PULLS_KEPT, "uid" => account(Some(uid))).set(total as f64);
}

/// The account label every account-scoped metric carries
fn account(uid: Option<u32>) -> String {
    uid.map(|uid| uid.to_string()).unwrap_or_else(|| UNKNOWN_ACCOUNT.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::export::fribbels::GachaFunds;

    /// Counts into a registry of its own and returns what it would expose
    fn counted(what: impl FnOnce()) -> String {
        let registry = prometheus::Registry::new();
        let recorder = metrics_prometheus::Recorder::builder().with_registry(&registry).build();
        metrics::with_local_recorder(&recorder, what);
        prometheus::TextEncoder::new().encode_to_string(&registry.gather()).unwrap()
    }

    #[test]
    fn pulls_are_counted_per_account_and_banner() {
        let report = counted(|| pulls(Some(602857786), 2142, 10));
        assert!(report.contains("reliquary_pulls_total{gacha_id=\"2142\",uid=\"602857786\"} 10"));
        // Nothing knows the account yet, so its pulls aren't left uncounted
        assert!(counted(|| pulls(None, 1001, 1)).contains("reliquary_pulls_total{gacha_id=\"1001\",uid=\"unknown\"} 1"));
    }

    #[test]
    fn currency_counts_a_balance_and_which_way_it_moved() {
        let report = counted(|| {
            currency(Some(602857786), "stellar jade", 1_200, Some(-2_000));
            currency(Some(602857786), "stellar jade", 1_500, Some(300));
            currency(Some(602857786), "Credit", 30_000, None);
        });
        assert!(report.contains("reliquary_currency_balance{currency=\"stellar jade\",uid=\"602857786\"} 1500"));
        assert!(report.contains("reliquary_currency_moves_total{currency=\"stellar jade\",direction=\"spent\",uid=\"602857786\"} 2000"));
        assert!(report.contains("reliquary_currency_moves_total{currency=\"stellar jade\",direction=\"gained\",uid=\"602857786\"} 300"));
        // A balance first seen has nothing that moved it
        assert!(!report.contains("currency=\"Credit\",direction"));
    }

    #[test]
    fn holdings_and_item_changes_keep_their_kind() {
        let report = counted(|| {
            holdings(Some(602857786), "relics", 7);
            item_changed(Some(602857786), "light_cone", "deleted");
        });
        assert!(report.contains("reliquary_holdings{kind=\"relics\",uid=\"602857786\"} 7"));
        assert!(report.contains("reliquary_item_changes_total{action=\"deleted\",kind=\"light_cone\",uid=\"602857786\"} 1"));
    }

    #[test]
    fn the_whole_bag_is_counted_from_the_packet_that_first_shows_it() {
        let report = counted(|| {
            material_inventory(Some(602857786), &[
                Material {
                    id: 1106,
                    name: "Relic Remains".into(),
                    count: 1_240,
                    expire_time: None,
                },
                Material {
                    id: 1202,
                    name: "Destroyed Ruin".into(),
                    count: 0,
                    expire_time: None,
                },
                // The bag carries the account's money among its stacks
                Material {
                    id: 2,
                    name: "Credit".into(),
                    count: 30_000,
                    expire_time: None,
                },
            ]);
        });
        assert!(report.contains("reliquary_material_count{id=\"1106\",name=\"Relic Remains\",uid=\"602857786\"} 1240"));
        // A stack the account has none of is still part of its inventory
        assert!(report.contains("reliquary_material_count{id=\"1202\",name=\"Destroyed Ruin\",uid=\"602857786\"} 0"));
        // Credits are counted as currency, not as a stack of the bag
        assert!(!report.contains("reliquary_material_count{name=\"Credit\""));
        // Nothing knows the account yet, so its bag isn't left uncounted
        assert!(
            counted(|| material_inventory(None, &[Material {
                id: 1106,
                name: "Relic Remains".into(),
                count: 4,
                expire_time: None
            }]))
            .contains("reliquary_material_count{id=\"1106\",name=\"Relic Remains\",uid=\"unknown\"} 4")
        );
    }

    #[test]
    fn a_moved_stack_is_counted_at_the_number_it_now_holds() {
        let report = counted(|| {
            material_inventory(Some(602857786), &[Material {
                id: 1106,
                name: "Relic Remains".into(),
                count: 1_240,
                expire_time: None,
            }]);
            material_inventory(Some(602857786), &[Material {
                id: 1106,
                name: "Relic Remains".into(),
                count: 1_140,
                expire_time: None,
            }]);
        });
        // The gauge says where the stack stands, so the earlier number isn't kept alongside it
        assert!(report.contains("reliquary_material_count{id=\"1106\",name=\"Relic Remains\",uid=\"602857786\"} 1140"));
        assert!(!report.contains("} 1240"));
    }

    #[test]
    fn what_the_last_run_kept_is_counted_before_anything_is_captured() {
        let saved = ExportState {
            funds: Some(GachaFunds {
                stellar_jade: 1_200,
                oneric_shards: 30,
            }),
            credit: Some(30_000),
            relics: Some(7),
            light_cones: Some(2),
            characters: Some(1),
            materials: Some(4),
            ..Default::default()
        };

        let report = counted(|| preloaded(602857786, &saved));
        assert!(report.contains("reliquary_currency_balance{currency=\"stellar jade\",uid=\"602857786\"} 1200"));
        assert!(report.contains("reliquary_currency_balance{currency=\"oneeric shard\",uid=\"602857786\"} 30"));
        // Credits are the account's money even though the export keeps them among its materials
        assert!(report.contains("reliquary_currency_balance{currency=\"Credit\",uid=\"602857786\"} 30000"));
        assert!(report.contains("reliquary_holdings{kind=\"relics\",uid=\"602857786\"} 7"));
        assert!(report.contains("reliquary_holdings{kind=\"light cones\",uid=\"602857786\"} 2"));
        assert!(report.contains("reliquary_holdings{kind=\"materials\",uid=\"602857786\"} 4"));
        assert!(report.contains("reliquary_holdings{kind=\"characters\",uid=\"602857786\"} 1"));
        // Nothing this run moved these balances, so no move is counted
        assert!(!report.contains("reliquary_currency_moves_total"));

        // What was never said isn't counted as nothing held
        let partial = counted(|| {
            preloaded(602857786, &ExportState {
                relics: Some(3),
                ..Default::default()
            })
        });
        assert!(partial.contains("reliquary_holdings{kind=\"relics\",uid=\"602857786\"} 3"));
        assert!(!partial.contains("reliquary_currency_balance"));

        // The pulls the database keeps are counted the same way, before this run records any
        let kept = counted(|| preloaded_pulls(602857786, 1_281));
        assert!(kept.contains("reliquary_pulls_kept{uid=\"602857786\"} 1281"));
        // Counting what was kept isn't counting it as recorded, added or dropped by this run
        assert!(!kept.contains("reliquary_pulls_recorded_total"));
        assert!(!kept.contains("reliquary_pulls_added_total"));
        assert!(!kept.contains("reliquary_pulls_dropped_total"));
    }

    #[test]
    fn the_database_reports_what_it_kept() {
        let report = counted(|| {
            pull_recorded(602857786, 10, 1280);
            pulls_merged(602857786, "history", 3, 10, 1283);
            pulls_dropped(602857786, 2, 1281);
        });
        assert!(report.contains("reliquary_pulls_recorded_total{uid=\"602857786\"} 10"));
        assert!(report.contains("reliquary_pulls_added_total{source=\"history\",uid=\"602857786\"} 3"));
        assert!(report.contains("reliquary_pulls_confirmed_total{source=\"history\",uid=\"602857786\"} 10"));
        assert!(report.contains("reliquary_pulls_dropped_total{uid=\"602857786\"} 2"));
        // Every one of them says where the account's history stands afterwards
        assert!(report.contains("reliquary_pulls_kept{uid=\"602857786\"} 1281"));
    }

    #[test]
    fn a_stalled_capture_is_both_a_count_and_a_state() {
        let report = counted(|| {
            stalled();
            recovered();
            websocket_clients(3);
        });
        assert!(report.contains("reliquary_stalls_total 1"));
        assert!(report.contains("reliquary_capture_stalled 0"));
        assert!(report.contains("reliquary_websocket_clients 3"));
    }

    #[test]
    fn descriptions_reach_the_report() {
        let report = counted(|| {
            metrics::describe_counter!("reliquary_pulls_total", "Pulls drawn from a banner.");
            pulls(Some(602857786), 2142, 1);
        });
        assert!(report.contains("# HELP reliquary_pulls_total Pulls drawn from a banner."));
    }
}

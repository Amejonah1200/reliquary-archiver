use std::ops::Not;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Export {
    pub source: &'static str,
    pub build: &'static str,
    pub version: u32,
    pub metadata: Metadata,
    pub gacha: GachaFunds,
    pub materials: Vec<Material>,
    pub light_cones: Vec<LightCone>,
    pub relics: Vec<Relic>,
    pub characters: Vec<Character>,
    pub recon_relics: Vec<u32>,
    /// The Trailblazer's character id — 8000 and up, one per path and gender — which clients
    /// resolve from their game data, as they do every other id. Kept out of the export's JSON:
    /// it's the warp database's, not the optimizer's, so it rides the capture's `Initialized`
    /// event and lands in the accounts' own column
    #[serde(skip)]
    pub trailblazer_id: Option<u32>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Metadata {
    pub uid: Option<u32>,
    pub trailblazer: Option<&'static str>,
}

/// Who plays an account and how far they've reached, as its login packet says. Kept off the wire,
/// it goes to the database so an account is known even after a restart
#[derive(Debug, Clone)]
pub struct AccountInfo {
    pub nickname: String,
    pub level: u32,
    pub world_level: u32,
}

/// What an account's login and its saved export say about it: who plays it, what it holds, and when
/// its export was last saved. Kept off the wire. The warp database stores it, and a run's start
/// counts it, so an account stands where it last stood rather than at nothing. A field is `None`
/// until something has said it
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExportState {
    pub nickname: Option<String>,
    pub level: Option<u32>,
    pub world_level: Option<u32>,
    pub trailblazer: Option<String>,
    pub funds: Option<GachaFunds>,
    /// Credits, which ride in the bag of materials but are the account's money
    pub credit: Option<u32>,
    pub relics: Option<usize>,
    pub light_cones: Option<usize>,
    pub characters: Option<usize>,
    pub materials: Option<usize>,
    pub last_export: Option<Timestamp>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GachaFunds {
    pub stellar_jade: u32,
    pub oneric_shards: u32,
}

#[derive(Serialize, Debug, Clone, Copy)]
pub enum BannerType {
    Character,
    LightCone,
    Standard,
}

#[derive(Debug, Clone)]
pub struct BannerInfo {
    pub rate_up_item_list: Vec<u32>,
    pub banner_type: BannerType,
}

#[serde_as]
#[derive(Serialize, Debug, Clone)]
pub struct GachaResult {
    #[serde_as(as = "DisplayFromStr")]
    pub banner_id: u32,
    pub banner_type: BannerType,
    pub pity_4: PityUpdate,
    pub pity_5: PityUpdate,
    #[serde_as(as = "Vec<DisplayFromStr>")]
    pub pull_results: Vec<u32>,
}

#[derive(Serialize, Debug, Clone, Copy)]
#[serde(tag = "kind")]
pub enum PityUpdate {
    AddPity { amount: u32 },
    ResetPity { amount: u32, set_guarantee: bool },
}

impl PityUpdate {
    pub fn increment(&mut self) {
        let (PityUpdate::AddPity { amount } | PityUpdate::ResetPity { amount, .. }) = self;
        *amount += 1;
    }

    pub fn reset(&mut self, guarantee: bool) {
        *self = PityUpdate::ResetPity {
            amount: 0,
            set_guarantee: guarantee,
        }
    }
}

#[serde_as]
#[derive(Serialize, Debug, Clone)]
#[serde(tag = "kind")]
pub enum RelicBoxEvent {
    /// Fired when a user confirms their choice of relic
    Confirmed,
    /// Fired when a user opens a box and is prompted to choose a relic
    Open { relic: BoxRelic },
    /// Fired when a user opens a box but does not need to choose a relic (i.e. first 6 relics of each event)
    Add {
        #[serde_as(as = "DisplayFromStr")]
        relic_id: u32,
    },
}

#[serde_as]
#[derive(Serialize, Debug, Clone)]
pub struct BoxRelic {
    #[serde_as(as = "DisplayFromStr")]
    pub set_id: u32,
    pub name: String,
    pub slot: &'static str,
    pub rarity: u32,
    pub level: u32,
    pub mainstat: String,
    pub substats: Vec<Substat>,
}

#[serde_as]
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Material {
    #[serde_as(as = "DisplayFromStr")]
    pub id: u32,
    pub name: String,
    pub count: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expire_time: Option<u64>,
}

impl Material {
    /// Whether the stack is the account's money. The bag carries it among the materials, and the
    /// database keeps its count apart, as the state's `credit`
    pub fn is_credit(&self) -> bool {
        self.name == "Credit"
    }
}

#[serde_as]
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Relic {
    #[serde_as(as = "DisplayFromStr")]
    pub set_id: u32,
    pub name: String,
    pub slot: &'static str,
    pub rarity: u32,
    pub level: u32,
    pub mainstat: String,
    pub substats: Vec<Substat>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reroll_substats: Option<Vec<Substat>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preview_substats: Option<Vec<Substat>>,
    pub location: String,
    pub lock: bool,
    pub discard: bool,
    #[serde_as(as = "DisplayFromStr")]
    pub _uid: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Substat {
    pub key: String,
    pub value: f32,
    pub count: u32,
    pub step: u32,
}

#[serde_as]
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct LightCone {
    #[serde_as(as = "DisplayFromStr")]
    pub id: u32,
    pub name: String,
    pub level: u32,
    pub ascension: u32,
    pub superimposition: u32,
    pub location: String,
    pub lock: bool,
    #[serde_as(as = "DisplayFromStr")]
    pub _uid: u32,
}

#[serde_as]
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Character {
    #[serde_as(as = "DisplayFromStr")]
    pub id: u32,
    pub name: String,
    pub path: String,
    pub level: u32,
    pub ascension: u32,
    pub eidolon: u32,
    pub skills: Skills,
    pub traces: Traces,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memosprite: Option<Memosprite>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub affinitive_eidolons: Option<Vec<u32>>,
    pub ability_version: u32,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Skills {
    pub basic: u32,
    pub skill: u32,
    pub ult: u32,
    pub talent: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub elation: Option<u32>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Traces {
    pub ability_1: bool,
    pub ability_2: bool,
    pub ability_3: bool,
    pub stat_1: bool,
    pub stat_2: bool,
    pub stat_3: bool,
    pub stat_4: bool,
    pub stat_5: bool,
    pub stat_6: bool,
    pub stat_7: bool,
    pub stat_8: bool,
    pub stat_9: bool,
    pub stat_10: bool,
    pub special: bool,
    #[serde(skip_serializing_if = "<&bool>::not")]
    pub elation_debt: bool,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Memosprite {
    pub skill: u32,
    pub talent: u32,
}

impl Memosprite {
    pub fn if_present(self) -> Option<Memosprite> {
        if self.skill == 0 && self.talent == 0 { None } else { Some(self) }
    }
}

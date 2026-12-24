//! The banner art proxy: the files of hsr-warp-art — every banner's layered art and the items'
//! icons — passed through exactly as they are. Nothing is decoded, re-encoded or resized: a file
//! is fetched once per version, kept under the cache folder, and served from there ever after.
//!
//! The art is read from `RELIQUARY_ARCHIVER_WARP_ART` when it's set — a folder or a URL, for
//! trying a new extraction — and from hsr-warp-art's R2 bucket behind Cloudflare's cache
//! otherwise. The manifest (`index.json`) is never edge-cached, it's how a new version is found
//! out: a kept copy stands in for a day, and for a source that can't be reached at all.

use std::collections::HashMap;
use std::fmt::{self, Display};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use serde::Serialize;
use serde_json::Value;
use tokio::sync::Mutex;
use tracing::debug;

/// Where the art is: hsr-warp-art's files, in an R2 bucket behind Cloudflare's cache
const WARP_ART_URL: &str = "https://sparxie.anemew.me";
/// Where to read the art from instead, for trying a new extraction: a folder or a URL
const WARP_ART_ENV: &str = "RELIQUARY_ARCHIVER_WARP_ART";
/// The manifest's file under the art's source
const INDEX: &str = "index.json";
/// What the manifest's kept copy is named under the cache folder, out of the way of the files'
/// own names, as the GUI's art cache keeps its copies there too
const INDEX_KEPT: &str = "warp-index.json";
/// How long a manifest stands in for a fresh one, a kept copy across restarts included
const MANIFEST_KEPT_FOR: Duration = Duration::from_secs(24 * 3600);
/// How long a request to the art's source may take
const TIMEOUT: Duration = Duration::from_secs(30);

/// Where the art is read from: a URL asked for over HTTP, or a folder read from disk
#[derive(Clone, Debug)]
pub enum Source {
    Url(String),
    Folder(PathBuf),
}

impl Source {
    /// `RELIQUARY_ARCHIVER_WARP_ART` when it's set, else hsr-warp-art's bucket
    pub fn resolve() -> Source {
        std::env::var(WARP_ART_ENV)
            .ok()
            .filter(|base| !base.trim().is_empty())
            .map_or(Source::Url(WARP_ART_URL.to_string()), |base| Source::parse(base.trim()))
    }

    /// A base that's an http(s) address is a URL to ask, anything else is a folder to read
    fn parse(base: &str) -> Source {
        if base.starts_with("http://") || base.starts_with("https://") {
            Source::Url(base.trim_end_matches(['/', '\\']).to_string())
        } else {
            Source::Folder(PathBuf::from(base))
        }
    }

    /// A file under the source, with its version when it has one: the bucket's edge cache keeps
    /// files a year, and a new version is then a new address rather than a stale copy
    async fn read(&self, file: &str, version: Option<&str>, http: &reqwest::Client) -> Option<Vec<u8>> {
        match self {
            Source::Url(base) => {
                let url = match version {
                    Some(version) => format!("{base}/{file}?v={version}"),
                    None => format!("{base}/{file}"),
                };
                let response = match http.get(&url).send().await {
                    Ok(response) => response,
                    Err(e) => {
                        debug!(%e, %url, "no art");
                        return None;
                    }
                };
                if !response.status().is_success() {
                    debug!(%url, status = %response.status(), "the art's source has none of it");
                    return None;
                }
                response.bytes().await.ok().map(Vec::from)
            }
            Source::Folder(dir) => std::fs::read(dir.join(file)).inspect_err(|e| debug!(%e, %file, "no art")).ok(),
        }
    }
}

/// The layers of a warp banner's art, back to front
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Layer {
    /// A blurred backdrop for the whole screen
    Backdrop,
    Back,
    /// The character or light cone
    Main,
    Front,
    /// A second front, over the first: some collab banners have two
    Front2,
    /// The banner's ticket on the warp screen's tabs, and as it shows selected: whole pictures,
    /// not pieces of the canvas
    Tab,
    TabSelected,
}

impl Layer {
    /// The name from the manifest, which knows the main layer by either of its two
    pub fn from_name(name: &str) -> Option<Layer> {
        Some(match name {
            "backdrop" => Layer::Backdrop,
            "bg" => Layer::Back,
            "avatar" | "light_cone" => Layer::Main,
            "front" => Layer::Front,
            "front2" => Layer::Front2,
            "tab" => Layer::Tab,
            "tab_selected" => Layer::TabSelected,
            _ => return None,
        })
    }

    /// The name the layer goes by in the art's routes: the manifest's own for most, `avatar` for
    /// the main layer whichever of the manifest's two names it came by
    pub fn name(self) -> &'static str {
        match self {
            Layer::Backdrop => "backdrop",
            Layer::Back => "bg",
            Layer::Main => "avatar",
            Layer::Front => "front",
            Layer::Front2 => "front2",
            Layer::Tab => "tab",
            Layer::TabSelected => "tab_selected",
        }
    }
}

impl Serialize for Layer {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.name())
    }
}

/// Where a layer's visual weight sits, measured by hsr-warp-art from its opacity
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Weight {
    /// The center of its opacity
    pub centre: [f32; 2],
    /// The box holding most of it, without the props and effects that reach out from the figure
    pub core: [f32; 4],
    /// The character themselves, as an anime person detector found them: without the scenery and
    /// effects drawn in the same layer, which opacity can't tell from them
    pub person: Option<[f32; 4]>,
    /// Their head, which stays much the same size however they're posed
    pub head: Option<[f32; 4]>,
}

/// A layer's piece of a banner's art, as the manifest has it
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct LayerArt {
    pub layer: Layer,
    /// The file under the art's source
    pub file: String,
    /// The canvas the banner's layers are cut from
    pub canvas: [f32; 2],
    /// This layer's piece of it: x, y, width, height from the top left
    pub rect: [f32; 4],
    /// Where the game draws the canvas on its 1920x1080 reference screen
    pub on_screen: Option<[f32; 4]>,
    pub weight: Option<Weight>,
}

/// A banner's art as the game lays it out
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct BannerArt {
    pub layers: Vec<LayerArt>,
    /// What the game puts behind the art, when it's more than the art's own back layer
    pub surface: Option<Surface>,
}

impl BannerArt {
    /// How a banner's art lays out `layer`, when it has it
    pub fn layer(&self, layer: Layer) -> Option<&LayerArt> {
        self.layers.iter().find(|l| l.layer == layer)
    }
}

/// The panel behind a banner's art in the game: a color, a second one fading in towards the
/// bottom, and a small motif tiled over both. A light cone's banner has only the motif, from the
/// frame beside its art
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Surface {
    pub fill: Option<Paint>,
    pub fade: Option<Paint>,
    pub pattern: Option<Pattern>,
}

/// A panel layer's color: one, or a gradient's two (the game's runs between them at an angle,
/// most often top to bottom), as the manifest gives it: sRGB and alpha, 0..1
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub struct Paint {
    pub start: [f32; 4],
    pub end: [f32; 4],
}

/// The motif a banner's panel tiles
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Pattern {
    pub file: String,
    /// What the game draws it in, alpha included, as the manifest gives it: sRGB, 0..1
    pub color: [f32; 4],
    /// One copy's size on the game's 1920x1080 reference screen
    pub tile: [f32; 2],
}

impl BannerArt {
    /// A banner's entry in the manifest. Nothing is dropped, as the proxy passes through what
    /// the manifest has and a client decides what's worth drawing
    fn parse(entry: &Value) -> Option<BannerArt> {
        let layers: Vec<LayerArt> = entry["layers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(LayerArt::parse)
            .collect();
        let surface = Surface::parse(entry);
        (!layers.is_empty() || surface.is_some()).then_some(BannerArt { layers, surface })
    }
}

impl LayerArt {
    /// A layer's entry in a banner's
    fn parse(entry: &Value) -> Option<LayerArt> {
        let canvas = numbers(&entry["canvas"]).unwrap_or([2048.0, 2048.0]);
        let weight = &entry["weight"];
        Some(LayerArt {
            layer: Layer::from_name(entry["layer"].as_str()?)?,
            file: string(&entry["file"])?,
            canvas,
            rect: numbers(&entry["rect"]).unwrap_or([0.0, 0.0, canvas[0], canvas[1]]),
            on_screen: numbers::<4>(&entry["canvas_on_screen"]).filter(|v| v[2] > 0.0),
            weight: numbers(&weight["centre"]).zip(rect(&weight["core"])).map(|(centre, core)| Weight {
                centre,
                core,
                person: rect(&weight["person"]),
                head: rect(&weight["head"]),
            }),
        })
    }
}

impl Surface {
    /// The banner's panel, or for a light cone the frame's motif alone
    fn parse(entry: &Value) -> Option<Surface> {
        let panel = &entry["panel"];
        let frame_pattern = || Pattern::parse(&entry["frame_pattern"]);
        let surface = if panel.is_object() {
            Surface {
                fill: Paint::parse(&panel["fill"]),
                fade: Paint::parse(&panel["fade"]),
                pattern: Pattern::parse(&panel["pattern"]).or_else(frame_pattern),
            }
        } else {
            Surface {
                fill: None,
                fade: None,
                pattern: frame_pattern(),
            }
        };
        (surface.fill.is_some() || surface.pattern.is_some()).then_some(surface)
    }
}

impl Paint {
    /// A panel layer's paint: a gradient's colors take the place of the layer's own
    fn parse(v: &Value) -> Option<Paint> {
        let stops = v["gradient"]["colors"].as_array();
        match stops.map(|s| s.iter().map(color).collect::<Option<Vec<_>>>()) {
            Some(Some(stops)) if stops.len() == 2 => Some(Paint {
                start: stops[0],
                end: stops[1],
            }),
            _ => color(&v["color"]).map(|c| Paint { start: c, end: c }),
        }
    }
}

impl Pattern {
    fn parse(v: &Value) -> Option<Pattern> {
        let tile = numbers::<2>(&v["tile"]).filter(|[w, h]| *w > 0.0 && *h > 0.0)?;
        Some(Pattern {
            file: string(&v["pattern"])?,
            color: color(&v["color"])?,
            tile,
        })
    }
}

/// What the manifest has that the proxy serves: the banners by featured item, the items' icons,
/// and every file's hash
#[derive(Clone, Debug)]
pub struct Manifest {
    build: String,
    banners: HashMap<u32, BannerArt>,
    items: HashMap<u32, String>,
    hashes: HashMap<String, String>,
}

impl Manifest {
    fn parse(bytes: &[u8]) -> Option<Manifest> {
        let json: Value = serde_json::from_slice(bytes).ok()?;
        let build = json["game"]["build"].as_str().unwrap_or("0").to_string();
        let banners = ["character", "light_cone", "collaboration_character", "collaboration_light_cone"]
            .into_iter()
            .flat_map(|kind| by_id(&json["banners"][kind]))
            .filter_map(|(id, entry)| Some((id, BannerArt::parse(entry)?)))
            .collect();
        let mut items: HashMap<u32, String> = by_id(&json["art"]["item"])
            .filter_map(|(id, slots)| string(&slots["icon"]).map(|icon| (id, icon)))
            .collect();
        // Characters' and light cones' icons live under their own art, by the same ids the
        // history carries; the items' own section keeps its entry where an id is in both
        for kind in ["character", "light_cone"] {
            for (id, slots) in by_id(&json["art"][kind]) {
                if let Some(icon) = string(&slots["icon"]) {
                    items.entry(id).or_insert(icon);
                }
            }
        }
        let hashes = json["files"]
            .as_object()
            .into_iter()
            .flatten()
            .filter_map(|(file, about)| Some((file.clone(), string(&about["sha256"])?)))
            .collect();
        Some(Manifest {
            build,
            banners,
            items,
            hashes,
        })
    }

    /// The game build the art is from
    pub fn build(&self) -> &str {
        &self.build
    }

    /// How a banner featuring `item` lays its art out, when the manifest has it
    pub fn banner(&self, item: u32) -> Option<&BannerArt> {
        self.banners.get(&item)
    }

    /// An item's icon — a material's, a character's or a light cone's — when the manifest has one
    pub fn item_icon(&self, item: u32) -> Option<&str> {
        self.items.get(&item).map(String::as_str)
    }

    /// What a file's copy in the cache is kept as: a short form of its hash, or without one the
    /// game build the art is from. Also the ETag the art's routes give, as a copy kept under a
    /// version can never go stale
    pub fn version(&self, file: &str) -> &str {
        self.hashes.get(file).map_or(&self.build, |hash| hash.get(..16).unwrap_or(hash))
    }
}

/// The art: its manifest kept fresh for a day, and its files fetched once per version and kept
/// under the cache folder exactly as they are. The proxy transforms nothing — no decoding, no
/// re-encoding, no resizing — and writes nothing but the cache folder
pub struct ArtCache {
    source: Source,
    /// The cache folder: `art` under the app's cache folder, as the GUI's own art cache uses
    dir: PathBuf,
    http: reqwest::Client,
    state: Mutex<State>,
}

/// What's kept in memory between requests
struct State {
    manifest: Option<Arc<Manifest>>,
    /// When the manifest in hand was fetched, for the day it stands in for
    fetched: Option<SystemTime>,
    /// One download at a time per file, however many requests ask for it at once
    locks: HashMap<String, Arc<Mutex<()>>>,
}

impl ArtCache {
    /// The server's art cache, opened once: reading from wherever [`Source::resolve`] points and
    /// kept under the app's cache folder. `None` when there's no cache folder to keep the art in
    pub fn cache() -> Option<&'static Arc<ArtCache>> {
        static CACHE: OnceLock<Option<Arc<ArtCache>>> = OnceLock::new();
        CACHE.get_or_init(ArtCache::open).as_ref()
    }

    fn open() -> Option<Arc<ArtCache>> {
        let dir = crate::dirs::cache_dir()?.join("art");
        Some(Arc::new(ArtCache::new(Source::resolve(), dir)))
    }

    pub(crate) fn new(source: Source, dir: PathBuf) -> ArtCache {
        // rustls is built with ring only, which reqwest has to be told to use. Installing it a
        // second time fails, and changes nothing
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::Client::builder()
            .timeout(TIMEOUT)
            .user_agent(concat!("reliquary-archiver/", env!("CARGO_PKG_VERSION")))
            .build()
            .expect("a client with a timeout and an agent needs no further configuration");
        ArtCache {
            source,
            dir,
            http,
            state: Mutex::new(State {
                manifest: None,
                fetched: None,
                locks: HashMap::new(),
            }),
        }
    }

    /// The manifest: the one in hand while it was fetched less than a day ago, a fresh fetch
    /// otherwise. The copy kept on disk stands in for the day across restarts, and for a source
    /// that can't be reached at all
    pub async fn manifest(&self) -> Result<Arc<Manifest>, ArtError> {
        if let Some(manifest) = self.manifest_in_hand().await {
            return Ok(manifest);
        }
        let kept = self.kept_manifest();
        // A kept copy less than a day old needs no fetch, a restart included
        if let Some((fetched, manifest)) = &kept {
            if fetched.elapsed().unwrap_or_default() < MANIFEST_KEPT_FOR {
                let manifest = manifest.clone();
                self.remember(manifest.clone(), *fetched).await;
                return Ok(manifest);
            }
        }
        match self.fetch_manifest().await {
            Ok(manifest) => Ok(manifest),
            // The kept copy, however old, when a fresh one can't be had
            Err(e) => kept.map(|(_, manifest)| manifest).ok_or(e),
        }
    }

    /// The manifest in hand, while it was fetched less than a day ago
    async fn manifest_in_hand(&self) -> Option<Arc<Manifest>> {
        let state = self.state.lock().await;
        match (&state.manifest, state.fetched) {
            (Some(manifest), Some(fetched)) if fetched.elapsed().unwrap_or_default() < MANIFEST_KEPT_FOR => Some(manifest.clone()),
            _ => None,
        }
    }

    /// The manifest kept on disk, and when it was kept
    fn kept_manifest(&self) -> Option<(SystemTime, Arc<Manifest>)> {
        let path = self.dir.join(INDEX_KEPT);
        let bytes = std::fs::read(&path).ok()?;
        let fetched = std::fs::metadata(&path).and_then(|meta| meta.modified()).ok()?;
        Some((fetched, Arc::new(Manifest::parse(&bytes)?)))
    }

    async fn fetch_manifest(&self) -> Result<Arc<Manifest>, ArtError> {
        let Some(bytes) = self.source.read(INDEX, None, &self.http).await else {
            return Err(ArtError("the art's source couldn't be reached".into()));
        };
        let manifest = Arc::new(Manifest::parse(&bytes).ok_or_else(|| ArtError("the manifest couldn't be read".into()))?);
        keep(&self.dir.join(INDEX_KEPT), &bytes);
        self.remember(manifest.clone(), SystemTime::now()).await;
        Ok(manifest)
    }

    async fn remember(&self, manifest: Arc<Manifest>, fetched: SystemTime) {
        let mut state = self.state.lock().await;
        state.manifest = Some(manifest);
        state.fetched = Some(fetched);
    }

    /// A file's address under the source, versioned by the manifest's hash of it — or the game
    /// build, when the manifest has none: the bucket's edge cache keeps files a year, and a new
    /// version is then a new address rather than a stale copy. `Err` for a folder source, which
    /// has files to read but no browser-reachable URL to link to
    pub(crate) fn url(&self, manifest: &Manifest, file: &str) -> Result<String, ArtError> {
        match &self.source {
            Source::Url(base) => Ok(format!("{base}/{file}?v={}", manifest.version(file))),
            Source::Folder(_) => Err(ArtError("the art's source is a folder, which has no URL to link to".into())),
        }
    }

    /// A file from the art, kept exactly as it is: fetched once per version and served from the
    /// cache folder ever after, so a kept copy can never be stale
    pub async fn file(&self, manifest: &Manifest, file: &str) -> Result<Vec<u8>, ArtError> {
        let version = manifest.version(file).to_string();
        let path = self.dir.join(cache_name(file, &version));
        if let Some(bytes) = kept_file(&path) {
            return Ok(bytes);
        }
        // One download at a time per file, however many requests ask for it at once
        let lock = {
            let mut state = self.state.lock().await;
            state
                .locks
                .entry(file.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let _held = lock.lock().await;
        // The download this waited on may have kept the file already
        if let Some(bytes) = kept_file(&path) {
            return Ok(bytes);
        }
        let Some(bytes) = self.source.read(file, Some(&version), &self.http).await else {
            return Err(ArtError(format!("the art's source couldn't be reached for {file}")));
        };
        keep(&path, &bytes);
        Ok(bytes)
    }
}

/// Why the art couldn't be served: the source couldn't be reached or sent what couldn't be
/// read, and nothing kept stands in
#[derive(Debug)]
pub struct ArtError(pub String);

impl Display for ArtError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ArtError {}

/// The name a file's copy is kept under in the cache folder: with its version, so a new version
/// is fetched rather than the old one read — the file's own extension, since nothing is converted
fn cache_name(file: &str, version: &str) -> String {
    // Both come from the manifest: nothing in them may reach outside the cache folder
    let safe = |s: &str| s.replace(|c: char| !c.is_ascii_alphanumeric() && c != '_', "-");
    match file.rsplit_once('.') {
        Some((stem, extension)) => format!("warp-{version}-{}.{}", safe(stem), safe(extension)),
        None => format!("warp-{version}-{}", safe(file)),
    }
}

/// A file kept in the cache folder, marked as used so a cleanup of unused files keeps it
fn kept_file(path: &Path) -> Option<Vec<u8>> {
    let bytes = std::fs::read(path).ok()?;
    crate::dirs::touch(path);
    Some(bytes)
}

/// Keeps bytes under the cache folder, atomically: a copy half-written is no copy at all
fn keep(path: &Path, bytes: &[u8]) {
    if let Err(e) = crate::dirs::write_atomic(path, |temp| std::fs::write(temp, bytes)) {
        debug!(%e, "couldn't keep the art");
    }
}

/// `N` numbers, from a JSON array of exactly that many
fn numbers<const N: usize>(v: &Value) -> Option<[f32; N]> {
    let floats: Vec<f64> = v.as_array()?.iter().map(|x| x.as_f64()).collect::<Option<_>>()?;
    floats.try_into().ok().map(|floats: [f64; N]| floats.map(|x| x as f32))
}

/// A box, x, y, width and height, that has an area
fn rect(v: &Value) -> Option<[f32; 4]> {
    numbers::<4>(v).filter(|r| r[2] > 0.0 && r[3] > 0.0)
}

/// A color from the manifest: sRGB and alpha, 0..1, as the game's UI gives it
fn color(v: &Value) -> Option<[f32; 4]> {
    numbers::<4>(v)
}

fn string(v: &Value) -> Option<String> {
    v.as_str().map(str::to_string)
}

/// The entries of a JSON object keyed by id, skipping keys that aren't one
fn by_id(v: &Value) -> impl Iterator<Item = (u32, &Value)> {
    v.as_object()
        .into_iter()
        .flatten()
        .filter_map(|(id, entry)| Some((id.parse().ok()?, entry)))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A slice of a real manifest: a character banner with a panel and weights, a light cone
    /// banner whose panel is the frame's motif alone, an item's icon, and the files' hashes
    const MANIFEST: &str = r#"{
        "game": {"version": "4.7", "build": "20261029-0524"},
        "banners": {
            "character": {
                "1006": {
                    "id": "1006",
                    "kind": "character",
                    "layers": [
                        {"layer": "backdrop", "file": "characters/1006/backdrop.jxl"},
                        {
                            "layer": "bg",
                            "file": "characters/1006/bg.jxl",
                            "canvas": [1060.0, 855.0],
                            "rect": [0, 0, 1060, 855],
                            "canvas_on_screen": [645.6, -61.6, 1180.8, 1180.8]
                        },
                        {
                            "layer": "avatar",
                            "file": "characters/1006/avatar.jxl",
                            "canvas_on_screen": [0.0, 0.0, 1920.0, 1080.0],
                            "weight": {
                                "centre": [953.4, 999.4],
                                "core": [380.0, 346.6, 1157.9, 1313.0],
                                "person": [1112.0, 1279.0, 480.0, 360.0],
                                "head": [1160.0, 1308.0, 246.0, 210.0]
                            }
                        }
                    ],
                    "panel": {"fill": {"color": [0.2925, 0.149, 0.2925, 1.0]}}
                }
            },
            "light_cone": {
                "23001": {
                    "id": "23001",
                    "kind": "light_cone",
                    "layers": [
                        {"layer": "light_cone", "file": "light_cones/23001/light_cone.jxl"},
                        {"layer": "tab", "file": "tabs/23001.jxl"}
                    ],
                    "frame_pattern": {
                        "color": [0.0, 0.0, 0.0, 0.0392],
                        "pattern": "patterns/decopatternbutterfly.jxl",
                        "tile": [41.54, 22.77]
                    }
                }
            }
        },
        "art": {
            "item": {"20001": {"icon": "items/20001.jxl"}},
            "character": {
                "1009": {
                    "icon": "characters/1009/icon.jxl",
                    "portrait": "characters/1009/portrait.jxl",
                    "preview": "characters/1009/preview.jxl"
                }
            },
            "light_cone": {"23001": {"icon": "light_cones/23001/icon.jxl"}}
        },
        "files": {
            "characters/1006/avatar.jxl": {
                "bytes": 26631,
                "sha256": "27b5bd6d84fd33ba7fa57901a560b8240d9caedf3549dad88cf9abc378f824b4"
            }
        }
    }"#;

    fn manifest() -> Manifest {
        Manifest::parse(MANIFEST.as_bytes()).expect("the fixture is a manifest")
    }

    #[test]
    fn the_manifest_has_the_banners_items_and_hashes() {
        let manifest = manifest();
        assert_eq!(manifest.build(), "20261029-0524");
        assert!(manifest.banner(1006).is_some());
        assert!(manifest.banner(23001).is_some());
        // The banners are keyed by the featured item, and a banner no art was made for is absent
        assert!(manifest.banner(1005).is_none());
        assert_eq!(manifest.item_icon(20001), Some("items/20001.jxl"));
        // Characters' and light cones' icons come from their own art, by the same ids
        assert_eq!(manifest.item_icon(1009), Some("characters/1009/icon.jxl"));
        assert_eq!(manifest.item_icon(23001), Some("light_cones/23001/icon.jxl"));
        assert_eq!(manifest.item_icon(1), None);
    }

    #[test]
    fn a_file_is_versioned_by_its_hash_and_a_hashless_file_by_the_build() {
        let manifest = manifest();
        assert_eq!(manifest.version("characters/1006/avatar.jxl"), "27b5bd6d84fd33ba");
        // A file the manifest has no hash for still gets a version, the build's, so its copy in
        // the cache changes with the art
        assert_eq!(manifest.version("tabs/23001.jxl"), "20261029-0524");
    }

    #[test]
    fn a_banners_layers_keep_every_piece_and_their_placement() {
        let manifest = manifest();
        let banner = manifest.banner(1006).expect("the fixture has the banner");
        // Nothing is dropped, as the proxy passes through what the manifest has: even the backdrop
        // and bg, which the game's own drawing leaves out when the main layer isn't placed
        assert_eq!(banner.layers.len(), 3);
        let backdrop = banner.layer(Layer::Backdrop).expect("the backdrop is there");
        // A layer without a canvas is the whole screen's, and without a rect the whole canvas
        assert_eq!(backdrop.canvas, [2048.0, 2048.0]);
        assert_eq!(backdrop.rect, [0.0, 0.0, 2048.0, 2048.0]);
        assert_eq!(backdrop.on_screen, None);
        let main = banner.layer(Layer::Main).expect("the character is there");
        assert_eq!(main.file, "characters/1006/avatar.jxl");
        assert_eq!(main.on_screen, Some([0.0, 0.0, 1920.0, 1080.0]));
        let weight = main.weight.as_ref().expect("the weights are there");
        assert_eq!(weight.centre, [953.4, 999.4]);
        assert_eq!(weight.core, [380.0, 346.6, 1157.9, 1313.0]);
        assert_eq!(weight.person, Some([1112.0, 1279.0, 480.0, 360.0]));
        assert_eq!(weight.head, Some([1160.0, 1308.0, 246.0, 210.0]));
    }

    #[test]
    fn a_banners_surface_is_its_panel_or_the_frames_motif_alone() {
        let manifest = manifest();
        let character = manifest.banner(1006).expect("the fixture has the banner");
        let fill = character
            .surface
            .as_ref()
            .and_then(|s| s.fill.as_ref())
            .expect("the panel has a fill");
        // A color's two ends are the color itself
        assert_eq!(fill.start, [0.2925, 0.149, 0.2925, 1.0]);
        assert_eq!(fill.end, fill.start);
        assert_eq!(character.surface.as_ref().and_then(|s| s.pattern.as_ref()), None);
        // A light cone's banner has no panel, only the frame's motif to tile
        let light_cone = manifest.banner(23001).expect("the fixture has the banner");
        let surface = light_cone.surface.as_ref().expect("the frame has a motif");
        assert_eq!(surface.fill, None);
        assert_eq!(surface.fade, None);
        let pattern = surface.pattern.as_ref().expect("the motif is there");
        assert_eq!(pattern.file, "patterns/decopatternbutterfly.jxl");
        assert_eq!(pattern.color, [0.0, 0.0, 0.0, 0.0392]);
        assert_eq!(pattern.tile, [41.54, 22.77]);
    }

    #[test]
    fn layer_names_round_trip_except_the_mains_two() {
        for name in ["backdrop", "bg", "front", "front2", "tab", "tab_selected"] {
            let layer = Layer::from_name(name).expect("the name is one of the layers");
            assert_eq!(layer.name(), name);
        }
        // The manifest knows the main layer by either of its two names, the routes by one
        assert_eq!(Layer::from_name("avatar").unwrap(), Layer::Main);
        assert_eq!(Layer::from_name("light_cone").unwrap(), Layer::Main);
        assert_eq!(Layer::Main.name(), "avatar");
        assert_eq!(Layer::from_name("middle"), None);
    }

    #[test]
    fn cache_names_stay_within_the_cache_folder() {
        assert_eq!(
            cache_name("characters/1006/avatar.jxl", "27b5bd6d84fd33ba"),
            "warp-27b5bd6d84fd33ba-characters-1006-avatar.jxl"
        );
        // Nothing from a file's name reaches outside the cache folder: every separator becomes a
        // dash, so no name can climb out of it, and the only dot is the one before the extension
        let name = cache_name("../../etc/passwd", "v1");
        assert!(!name.contains('/') && !name.contains('\\'), "{name}");
        assert_eq!(name.matches('.').count(), 1);
        assert!(name.starts_with("warp-v1-"));
    }

    #[test]
    fn a_source_is_a_url_to_ask_or_a_folder_to_read() {
        assert!(matches!(Source::parse("https://sparxie.anemew.me"), Source::Url(base) if base == "https://sparxie.anemew.me"));
        // A trailing slash would make a doubled one in every address
        assert!(matches!(Source::parse("https://example.com/art/"), Source::Url(base) if base == "https://example.com/art"));
        assert!(matches!(Source::parse("/tmp/art"), Source::Folder(dir) if dir == Path::new("/tmp/art")));
        assert!(matches!(Source::parse("./art"), Source::Folder(_)));
        assert_eq!(WARP_ART_ENV, "RELIQUARY_ARCHIVER_WARP_ART");
    }

    #[test]
    fn numbers_are_exactly_n_and_boxes_have_an_area() {
        assert_eq!(numbers::<2>(&json!([1.0, 2.0])), Some([1.0, 2.0]));
        assert_eq!(numbers::<2>(&json!([1.0])), None);
        assert_eq!(numbers::<2>(&json!([1.0, "x"])), None);
        assert_eq!(rect(&json!([0.0, 0.0, 10.0, 10.0])), Some([0.0, 0.0, 10.0, 10.0]));
        assert_eq!(rect(&json!([0.0, 0.0, 0.0, 10.0])), None);
        assert_eq!(rect(&json!("no box")), None);
    }

    #[tokio::test]
    async fn the_cache_keeps_the_manifest_and_files_from_a_folder() {
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-art-test-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("characters/1006")).unwrap();
        std::fs::write(dir.join(INDEX), MANIFEST.as_bytes()).unwrap();
        std::fs::write(dir.join("characters/1006/avatar.jxl"), b"the file's own bytes").unwrap();
        let art = ArtCache::new(Source::Folder(dir.clone()), dir.join("cache"));

        let manifest = art.manifest().await.expect("the folder has the manifest");
        assert_eq!(manifest.build(), "20261029-0524");
        let bytes = art
            .file(&manifest, "characters/1006/avatar.jxl")
            .await
            .expect("the folder has the file");
        assert_eq!(bytes, b"the file's own bytes");
        // Both are kept under the cache folder: the manifest by its own name, the file by its
        // version, exactly as it came
        assert!(dir.join("cache").join(INDEX_KEPT).is_file());
        assert!(dir.join("cache").join("warp-27b5bd6d84fd33ba-characters-1006-avatar.jxl").is_file());

        // A second read comes from the cache: the file is gone from the source, and the kept
        // copy stands in, unchanged
        std::fs::remove_file(dir.join("characters/1006/avatar.jxl")).unwrap();
        let again = art.file(&manifest, "characters/1006/avatar.jxl").await.expect("the cache kept it");
        assert_eq!(again, b"the file's own bytes");

        std::fs::remove_dir_all(&dir).unwrap();
    }
}

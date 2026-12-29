use std::sync::Arc;

#[cfg(feature = "warps")]
use axum::extract::{Path, Query};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::{Extension, Json};
#[cfg(feature = "warps")]
use serde::Deserialize;
use serde::Serialize;

use super::accounts::NO_WARP_HISTORY;
use super::{ServerState, error};
#[cfg(feature = "art")]
use crate::warps::art::{ArtCache, BannerArt, Layer, Manifest, Surface, Weight};
#[cfg(feature = "warps")]
use crate::warps::service::{WarpService, banner_json};

/// Why a banner whose art is filed under no item can't have its art served
#[cfg(feature = "art")]
const NO_ART_ITEM: &str = "that banner features no 5 star the game's data rates, so its art is filed under none";

/// A banner's art, as the manifest lays it out: every layer with its file's address at the art's
/// source, and the panel behind them. The files themselves are hsr-warp-art's own — content-
/// addressed and immutable at the source, where the browser and the CDN cache them from there
#[cfg(feature = "art")]
pub(super) async fn banner_art_handler(Path(id): Path<u32>, Extension(state): Extension<Arc<ServerState>>) -> axum::response::Response {
    let Some(service) = state.warp_service() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, NO_WARP_HISTORY);
    };
    let Some(art) = ArtCache::cache() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "there's no cache folder to keep the art in");
    };
    let art_item = match banner_art_item(&service, id).await {
        Ok(Some(art_item)) => art_item,
        Ok(None) => return error(StatusCode::NOT_FOUND, NO_ART_ITEM),
        Err((status, reason)) => return error(status, reason),
    };
    let (manifest, banner) = match banner_art(art, art_item).await {
        Ok(art) => art,
        Err((status, reason)) => return error(status, reason),
    };
    let mut layers = Vec::with_capacity(banner.layers.len());
    for layer in &banner.layers {
        let url = match art.url(&manifest, &layer.file) {
            Ok(url) => url,
            Err(err) => return error(StatusCode::SERVICE_UNAVAILABLE, err),
        };
        layers.push(LayerArtJson {
            url,
            layer: layer.layer,
            canvas: layer.canvas,
            rect: layer.rect,
            on_screen: layer.on_screen,
            weight: layer.weight,
        });
    }
    Json(BannerArtJson {
        build: manifest.build().to_string(),
        layers,
        surface: banner.surface,
    })
    .into_response()
}

/// What an art request may ask: `?cache=true` gets the file's bytes from the archiver instead of
/// the redirect to them at the art's source
#[cfg(feature = "art")]
#[derive(Deserialize)]
pub(super) struct ArtQuery {
    /// `true` for the archiver's bytes, `false` — and nothing at all — for the redirect
    cache: Option<String>,
}

/// What `cache` asked for: the archiver's bytes, `true`; the redirect, `false` — and nothing at
/// all, and the empty string, for the default. Anything else is the error's text
#[cfg(feature = "art")]
fn cache_filter(cache: Option<&str>) -> Result<bool, String> {
    match cache.map(str::trim).map(str::to_ascii_lowercase).as_deref() {
        None | Some("") | Some("false") => Ok(false),
        Some("true") => Ok(true),
        Some(other) => Err(format!("'{other}' isn't true or false")),
    }
}

/// The content type an art file's bytes go out as, guessed from its extension — the art files are
/// mostly JPEG XL, and anything else goes out as the bytes it is
#[cfg(feature = "art")]
fn art_content_type(file: &str) -> &'static str {
    let extension = file.rsplit_once('.').map(|(_, extension)| extension).unwrap_or_default();
    match extension.to_ascii_lowercase().as_str() {
        "jxl" => "image/jxl",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "svg" => "image/svg+xml",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
}

/// What an art file is answered with: its address at the art's source, or its bytes
#[cfg(feature = "art")]
#[derive(Debug)]
enum ArtAnswer {
    Redirect(String),
    Bytes(Vec<u8>),
}

/// The answer for the art file `file`: the redirect to its address at the art's source —
/// `{source}/{file}?v={version}` — or, when `cache` asked for it, or the source is a folder with
/// no address to redirect to, the file itself: fetched once from the source and kept under the
/// cache folder ever after, so a kept copy can never be stale
#[cfg(feature = "art")]
async fn art_file(art: &ArtCache, file: &str, cache: bool) -> Result<ArtAnswer, (StatusCode, String)> {
    let manifest = art.manifest().await.map_err(|err| (StatusCode::BAD_GATEWAY, err.to_string()))?;
    match art.url(&manifest, file) {
        // A plain redirect only points; whether the file is there is the source's answer
        Ok(url) if !cache => Ok(ArtAnswer::Redirect(url)),
        _ => art
            .file(&manifest, file)
            .await
            .map(ArtAnswer::Bytes)
            .map_err(|err| (StatusCode::BAD_GATEWAY, err.to_string())),
    }
}

/// An art file's answer as the response: the redirect to its address, or its bytes, the content
/// type guessed from the file's extension
#[cfg(feature = "art")]
fn art_answer(answer: ArtAnswer, file: &str) -> axum::response::Response {
    match answer {
        ArtAnswer::Redirect(url) => match HeaderValue::from_str(&url) {
            Ok(location) => axum::response::Response::builder()
                .status(StatusCode::FOUND)
                .header(header::LOCATION, location)
                .body(axum::body::Body::from(""))
                .expect("a location is a valid header value")
                .into_response(),
            Err(err) => error(
                StatusCode::BAD_GATEWAY,
                format!("the file's address at the art's source isn't usable: {err}"),
            ),
        },
        ArtAnswer::Bytes(bytes) => ([(header::CONTENT_TYPE, art_content_type(file))], bytes).into_response(),
    }
}

/// An art file, by the path the manifest files it under — `characters/1306/avatar.jxl`, say: a
/// redirect to its address at the art's source by default, its bytes when `?cache=true` asks, or
/// when the source is a folder with no address to redirect to
#[cfg(feature = "art")]
pub(super) async fn art_file_handler(Path(file): Path<String>, Query(query): Query<ArtQuery>) -> axum::response::Response {
    let cache = match cache_filter(query.cache.as_deref()) {
        Ok(cache) => cache,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    // The file is the ask's, not the manifest's: nothing may reach outside the source
    if file.is_empty() || file.starts_with('/') || file.split('/').any(|part| part == "..") {
        return error(StatusCode::BAD_REQUEST, "that isn't a path under the art");
    }
    let Some(art) = ArtCache::cache() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "there's no cache folder to keep the art in");
    };
    match art_file(art, &file, cache).await {
        Ok(answer) => art_answer(answer, &file),
        Err((status, reason)) => error(status, reason),
    }
}

/// An item's icon: a redirect to the icon's address at the art's source, or its bytes when
/// `?cache=true` asks. An item's icon isn't enumerated in any manifest, so this route is the
/// directory that maps an id to a link — and a redirect is transparent to the `<img>` that
/// consumes it. This is what pairs with the `item_id` the JSON history gives each pull
#[cfg(feature = "art")]
pub(super) async fn item_icon_handler(Path(item): Path<u32>, Query(query): Query<ArtQuery>) -> axum::response::Response {
    let cache = match cache_filter(query.cache.as_deref()) {
        Ok(cache) => cache,
        Err(reason) => return error(StatusCode::BAD_REQUEST, reason),
    };
    let Some(art) = ArtCache::cache() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "there's no cache folder to keep the art in");
    };
    let manifest = match art.manifest().await {
        Ok(manifest) => manifest,
        Err(err) => return error(StatusCode::BAD_GATEWAY, err),
    };
    let Some(file) = manifest.item_icon(item) else {
        return error(StatusCode::NOT_FOUND, "the art has no icon for that item");
    };
    let file = file.to_string();
    match art_file(art, &file, cache).await {
        Ok(answer) => art_answer(answer, &file),
        Err((status, reason)) => error(status, reason),
    }
}

/// The item the banner `id`'s art is filed under, from the database: `None` when the banner
/// features no 5 star the game's data rates
#[cfg(feature = "art")]
async fn banner_art_item(service: &Arc<WarpService>, id: u32) -> Result<Option<u32>, (StatusCode, String)> {
    let store = service.store.lock().await;
    match banner_json(&store, id) {
        Ok(Some(banner)) => Ok(banner.art_item),
        Ok(None) => Err((StatusCode::NOT_FOUND, "the database doesn't know that banner".into())),
        Err(err) => Err((StatusCode::INTERNAL_SERVER_ERROR, err.to_string())),
    }
}

/// The manifest's entry for the art filed under `art_item`, and the manifest it's from
#[cfg(feature = "art")]
async fn banner_art(art: &ArtCache, art_item: u32) -> Result<(Arc<Manifest>, BannerArt), (StatusCode, String)> {
    let manifest = art.manifest().await.map_err(|err| (StatusCode::BAD_GATEWAY, err.to_string()))?;
    let banner = manifest
        .banner(art_item)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "the art has none of that banner".to_string()))?
        .clone();
    Ok((manifest, banner))
}

/// A banner's art as [`banner_art_handler`] serves it
#[cfg(feature = "art")]
#[derive(Serialize)]
struct BannerArtJson {
    /// The game build the art is from
    build: String,
    layers: Vec<LayerArtJson>,
    /// What the game puts behind the art, when it's more than the art's own back layer
    surface: Option<Surface>,
}

/// One layer of a banner's art, with its file's address at the art's source: the layer's own
/// placement on the canvas and the figure's weight on it, and nothing that duplicates the address
#[cfg(feature = "art")]
#[derive(Serialize)]
struct LayerArtJson {
    url: String,
    layer: Layer,
    /// The canvas the banner's layers are cut from
    canvas: [f32; 2],
    /// This layer's piece of it: x, y, width, height from the top left
    rect: [f32; 4],
    /// Where the game draws the canvas on its 1920x1080 reference screen
    on_screen: Option<[f32; 4]>,
    weight: Option<Weight>,
}

#[cfg(all(test, feature = "warps"))]
mod tests {
    use axum::Router;
    use axum::routing::get;

    use super::*;
    use crate::serve::testkit::fetch;

    #[cfg(feature = "art")]
    #[tokio::test]
    async fn a_banners_art_is_found_by_the_item_its_history_points_at() {
        use reliquary_archiver::export::database::get_database;
        use reliquary_archiver::export::gacha::Banner;

        use crate::warps::art::Source;
        use crate::warps::store::Store;

        // A 5 star the baked game data rates, wherever this build's data holds it
        let five = (1001..2000).find(|id| get_database().warp_item_rarity(*id) == Some(5)).unwrap();
        let mut store = Store::open_in_memory().unwrap();
        store
            .add_known_banners(&[Banner {
                gacha_id: 2142,
                begin: crate::warps::from_second(1_790_000_000),
                end: None,
                rate_up: vec![five],
            }])
            .unwrap();
        // The art is filed under the banner's 5 star, as the database points at it
        let art_item = banner_json(&store, 2142).unwrap().unwrap().art_item.unwrap();
        assert_eq!(art_item, five);

        // A folder standing in for the art's source, with the manifest keyed by that 5 star
        let dir = std::env::temp_dir().join(format!("reliquary-archiver-art-route-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("index.json"),
            serde_json::json!({
                "game": {"build": "20261029-0524"},
                "banners": {
                    "character": {
                        five.to_string(): {"layers": [{"layer": "avatar", "file": format!("characters/{five}/avatar.jxl")}]}
                    }
                },
                "files": {},
            })
            .to_string(),
        )
        .unwrap();
        let art = ArtCache::new(Source::Folder(dir.clone()), dir.join("cache"));

        let (manifest, banner) = banner_art(&art, art_item).await.expect("the art has the banner");
        assert_eq!(manifest.build(), "20261029-0524");
        assert_eq!(banner.layers[0].file, format!("characters/{five}/avatar.jxl"));
        // The layers are linked to at their source, not served from here: a folder source has
        // files to read, but no URL to link to
        assert!(art.url(&manifest, &banner.layers[0].file).is_err());
        let url_art = ArtCache::new(Source::Url("https://example.com/art".into()), dir.join("cache"));
        // A URL source's files are addressed at it, versioned by the manifest's hash of them —
        // or the build, when it has none
        assert_eq!(
            url_art.url(&manifest, &banner.layers[0].file).unwrap(),
            format!("https://example.com/art/characters/{five}/avatar.jxl?v=20261029-0524")
        );
        // An item no art was made for has none
        let (status, _) = banner_art(&art, art_item + 1).await.unwrap_err();
        assert_eq!(status, StatusCode::NOT_FOUND);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "art")]
    #[tokio::test]
    async fn the_art_file_redirects_by_default_and_serves_its_bytes_when_asked() {
        use crate::warps::art::Source;

        let dir = std::env::temp_dir().join(format!("reliquary-archiver-art-file-test-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("characters/1006")).unwrap();
        let manifest = serde_json::json!({
            "game": {"build": "20261029-0524"},
            "banners": {},
            "art": {"item": {"1506": {"icon": "items/1506/icon.jxl"}}},
            "files": {
                "characters/1006/avatar.jxl": {"sha256": "a".repeat(64)},
            },
        });
        std::fs::write(dir.join("index.json"), manifest.to_string()).unwrap();
        std::fs::write(dir.join("characters/1006/avatar.jxl"), b"the file's own bytes").unwrap();

        // A folder source has files to read but no address to redirect to: it serves the bytes,
        // whether asked or not, and keeps its copy under the cache folder
        let folder = ArtCache::new(Source::Folder(dir.clone()), dir.join("cache"));
        for cache in [false, true] {
            match art_file(&folder, "characters/1006/avatar.jxl", cache)
                .await
                .expect("the folder has the file")
            {
                ArtAnswer::Bytes(bytes) => assert_eq!(bytes, b"the file's own bytes"),
                ArtAnswer::Redirect(url) => panic!("a folder source can't redirect to {url}"),
            }
        }
        assert!(dir.join("cache").join("warp-aaaaaaaaaaaaaaaa-characters-1006-avatar.jxl").is_file());

        // A URL source's files are addressed at it, versioned by the manifest's hash — the
        // redirect is the default, and only points: whether the file is there is the source's
        // answer
        let url_cache = dir.join("url-cache");
        std::fs::create_dir_all(&url_cache).unwrap();
        std::fs::write(url_cache.join("warp-index.json"), manifest.to_string()).unwrap();
        let url = ArtCache::new(Source::Url("https://example.com/art".into()), url_cache.clone());
        match art_file(&url, "characters/1006/avatar.jxl", false).await.unwrap() {
            ArtAnswer::Redirect(url) => {
                assert_eq!(url, "https://example.com/art/characters/1006/avatar.jxl?v=aaaaaaaaaaaaaaaa")
            }
            ArtAnswer::Bytes(bytes) => panic!("the redirect came as {} bytes", bytes.len()),
        }

        // ?cache=true gets the bytes: fetched once and kept, so a kept copy answers without the
        // source — here kept under its version, exactly as the fetch would have kept it
        std::fs::write(url_cache.join("warp-aaaaaaaaaaaaaaaa-characters-1006-avatar.jxl"), b"the kept copy").unwrap();
        match art_file(&url, "characters/1006/avatar.jxl", true).await.unwrap() {
            ArtAnswer::Bytes(bytes) => assert_eq!(bytes, b"the kept copy"),
            ArtAnswer::Redirect(url) => panic!("the cached ask came as a redirect to {url}"),
        }

        // A source that can't give the file, in cache mode, is a 502 — the manifest is there to
        // read, but no copy of the file to fall back on. A folder whose file is missing is such a
        // source, and fails without any network at all
        let missing = dir.join("missing-source");
        std::fs::create_dir_all(&missing).unwrap();
        std::fs::write(missing.join("index.json"), manifest.to_string()).unwrap();
        let missing = ArtCache::new(Source::Folder(missing), dir.join("missing-cache"));
        let (status, _) = art_file(&missing, "characters/1006/avatar.jxl", true).await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_GATEWAY);

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(feature = "art")]
    #[test]
    fn the_cache_ask_and_the_content_type_read_their_files() {
        // Nothing at all, and the empty string, ask for the redirect; only true asks for the bytes
        assert_eq!(cache_filter(None).unwrap(), false);
        assert_eq!(cache_filter(Some("")).unwrap(), false);
        assert_eq!(cache_filter(Some(" false ")).unwrap(), false);
        assert_eq!(cache_filter(Some("true")).unwrap(), true);
        assert_eq!(cache_filter(Some("TRUE")).unwrap(), true);
        assert_eq!(cache_filter(Some("pdf")).err().unwrap(), "'pdf' isn't true or false");

        // The content type is guessed from the extension, the files being mostly JPEG XL
        assert_eq!(art_content_type("characters/1006/avatar.jxl"), "image/jxl");
        assert_eq!(art_content_type("icon.PNG"), "image/png");
        assert_eq!(art_content_type("icon.jpg"), "image/jpeg");
        assert_eq!(art_content_type("no-extension"), "application/octet-stream");
    }

    /// axum matches the static `items` segment over the `{*file}` catch-all, and the catch-all
    /// captures the file's path under `/info/art` without a leading slash: the item icon's route
    /// keeps its own answer with the file route registered beside it
    #[tokio::test]
    async fn the_item_icon_route_wins_over_the_catch_all_art_route() {
        let router = Router::new()
            .route("/info/art/{*file}", get(|Path(file): Path<String>| async move { file }))
            .route("/info/art/items/{item}", get(|| async { "item" }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let task = tokio::spawn(async move { axum::serve(listener, router.into_make_service()).await.unwrap() });

        let (headers, body) = fetch(port, "/info/art/items/1506", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        assert_eq!(body, b"item");
        let (headers, body) = fetch(port, "/info/art/characters/1006/avatar.jxl", "").await;
        assert!(headers.starts_with("http/1.1 200"), "{headers}");
        assert_eq!(body, b"characters/1006/avatar.jxl");

        task.abort();
    }
}

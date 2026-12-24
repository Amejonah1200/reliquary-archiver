# reliquary-archiver HTTP API

The HTTP surface reliquary-archiver serves while it captures: the accounts it has heard of, what
it knows of each — who plays it, what its bag holds, how its warps stand, what its pulls were —
the banner catalog, and the banner art's directory.

The server itself needs the `stream` feature (`--stream`, port `--websocket-port`, default
`23313`). The account and warp routes need `warps`, the art routes need `art`, `/metrics` needs
`metrics`. Browser pages may fetch from the origins `--cors-origin` lists (repeatable or comma
separated, or `RELIQUARY_ARCHIVER_CORS_ORIGINS`); with none given, any origin is allowed.
Answers are compressed for clients whose `accept-encoding` accepts gzip or deflate.

## Conventions

- **Times** are RFC 3339 in UTC to the second — `"2026-12-24T08:30:00Z"` — and `null` when nothing
  records them. (The wire type is jiff's `Timestamp`; a fractional part appears only when nonzero,
  which for recorded pulls and syncs never happens.)
- **Pull `id`s are strings.** They are 19-digit numbers, and a JavaScript number loses their last
  digits. An `id` of `null` marks a pull the game's history has not confirmed yet — a live pull
  the capture saw and is waiting to find in the history.
- **`row`** is the pull's database rowid: what corrections are pinned to. It stays the same when
  the history gives a live pull its id, and is `null` only for a pull not kept yet.
- **`gacha_type`** is the game's warp type number, as the history numbers it: `1` Stellar Warp
  (standard), `2` Departure Warp, `11` Character, `12` Light Cone, `21` Collab Character,
  `22` Collab Light Cone.
- **Items are bare ids** (`item_id`, `rate_up`, `off`, `art_item`). Names and rarities are on no
  wire: clients resolve them from the game data they bundle.
- **Errors** are a status code and a plain-text body saying why — never JSON.
- **`404` means the archiver holds nothing of that thing.** `/gacha` and `/status` are the
  exceptions by design: an account with no warps on record still stands at nothing, which is an
  answer.

## Routes

| Route | Feature | What it answers |
|---|---|---|
| `GET /` | | liveness, `200 OK` |
| `GET /metrics` | `metrics` | Prometheus text |
| `GET /accounts` | `warps` | every account the database holds anything of |
| `GET /accounts/{uid}` | `warps` | one account's profile |
| `GET /accounts/{uid}/export` | `warps` | the fribbels export, made on demand |
| `GET /accounts/{uid}/inventory` | `warps` | the account's whole material bag |
| `GET /accounts/{uid}/gacha` | `warps` | how the warps stand, and what they're bought with |
| `GET /accounts/{uid}/gacha/stats` | `warps` | what the record says |
| `PUT /accounts/{uid}/gacha/corrections` | `warps` | correct the record; answers the new standing |
| `GET /accounts/{uid}/gacha/pulls` | `warps` | the pull record, as JSON |
| `POST /accounts/{uid}/gacha/pulls` | `warps` | import a CSV or Star Rail Station backup |
| `GET /accounts/{uid}/gacha/pulls/csv` | `warps` | the pull record, as CSV |
| `GET /accounts/{uid}/status` | `warps` | the archiver's own sync machinery |
| `POST /accounts/{uid}/status/sync` | `warps` | fetch the history now |
| `GET /info/banners` | `warps` | every banner the database knows |
| `GET /info/banners/{id}` | `warps` | one banner |
| `GET /info/banners/{id}/art` | `art` | a banner's art layout, linked at its source |
| `GET /info/art/items/{item}` | `art` | an item's icon, as a redirect to its source |
| `GET /ws` | | the live capture's events, and the history's |

## Accounts

### `GET /accounts`

Every account the database holds anything of — pulls, a login, a saved export, a key. Those with
pulls come first, by their newest pull; then the rest by when anything was last received of them;
then by uid. A client can default to the first.

```json
[
  {
    "uid": 800000001,
    "nickname": "Tripwire",
    "level": 60,
    "world_level": 6,
    "trailblazer": "Imaginary",
    "pulls": 1234,
    "newest_pull": "2026-12-20T10:00:00Z",
    "last_seen": "2026-12-24T08:00:00Z"
  }
]
```

`nickname`, `level`, `world_level` and `trailblazer` are `null` until a login or an export has
said them; `newest_pull` is `null` for an account with no pulls; `last_seen` is the newest time
anything was received of the account — a pull, a sync, a saved export, a key — and `null` when
nothing records it.

### `GET /accounts/{uid}`

The account's profile: who plays it and how fresh what the archiver holds of it is. `404` when the
database holds nothing of it.

```json
{
  "uid": 800000001,
  "nickname": "Tripwire",
  "level": 60,
  "world_level": 6,
  "trailblazer": "Imaginary",
  "last_seen": "2026-12-24T08:00:00Z",
  "last_export": "2026-12-24T07:30:00Z"
}
```

The pulls, the standing and the archiver's own state have names now: `/gacha/pulls`, `/gacha` and
`/status`.

### `GET /accounts/{uid}/export`

The account's fribbels export, made on demand: the capture's fresh one while the account is
connected and its export is complete, else the one the database saved, which outlives a restart.
`404` when neither is there.

The body is the export format the optimizer reads: `source`, `build`, `version`, `metadata`
(`uid`, `trailblazer`), `gacha` (`stellar_jade`, `oneric_shards`), `materials`, `light_cones`,
`relics`, `characters`, `recon_relics`.

### `GET /accounts/{uid}/inventory`

What the account holds: the whole material bag — credits ride in it as one stack among the rest,
there's no field of their own for them — and when the bag was last received. Like `/export`, the
live capture's bag while the account is connected, else the saved export's. `404` when neither is
there.

```json
{
  "uid": 800000001,
  "materials": [
    { "id": 252, "count": 34 },
    { "id": 102, "count": 12 }
  ],
  "updated": "2026-12-24T08:00:00Z"
}
```

## Gacha

### `GET /accounts/{uid}/gacha`

How the account's warps stand, and the resources warps are bought with — a warp planner's entire
need, standing alone. Unlike `/inventory` it never `404`s: an account with no warps on record
stands at nothing, which is an answer.

```json
{
  "uid": 800000001,
  "funds": { "stellar_jade": 1234, "oneric_shards": 56 },
  "pass_tickets": 12,
  "starlight": 34,
  "pools": [
    {
      "gacha_type": 11,
      "gacha_id": 2142,
      "pity5": 42,
      "pity4": 3,
      "guarantee5": true,
      "guarantee4": false,
      "total": 500,
      "count5": 8,
      "count4": 45
    }
  ],
  "unconfirmed": 2,
  "request_counter": 1234
}
```

- `funds`, `pass_tickets` (Star Rail Special Pass, material `102`) and `starlight` (Undying
  Starlight, material `252` — a planner converts it to passes at 20:1 itself) come from the same
  live-else-saved holdings as `/inventory`, and stand at `0` when there are none.
- `pools` covers character, light cone and standard always, plus every pool with pulls.
  `gacha_id` is the banner the pool's standing belongs to — running now, or the last it ran — and
  `null` when no banner of it has been recorded.
- `pity5`/`pity4` are pulls since the last 5 star and 4 star; `guarantee5`/`guarantee4` say
  whether the next 5 star (4 star) is known to be featured, `null` when it isn't known either way.
  All are worked out over the whole history, including the user's corrections.
- `unconfirmed` counts the live pulls waiting for the history; `request_counter` is the account's
  warp request counter as of the latest pull seen live.

### `GET /accounts/{uid}/gacha/stats`

What the record says: each pool's average pity, 50/50 record, carried-in counters and whether the
oldest pity may be short. The standing isn't here — that's `/gacha` — and the 5★ history comes
from `/gacha/pulls`, filtered to 5★. Same pool coverage as `/gacha`; never `404`s.

```json
{
  "uid": 800000001,
  "pools": [
    {
      "gacha_type": 11,
      "avg_pity5": 62.3,
      "won5": 4,
      "played5": 6,
      "carried_in": {
        "pity5": 30,
        "pity4": null,
        "guarantee5": true,
        "guarantee4": null,
        "outcome": null
      },
      "starts_unknown": false
    }
  ]
}
```

`won5`/`played5` are the 50/50s won and played, over the 5 stars where it's known.
`carried_in` is what the counters were set to before the pool's first pull, when the user said —
`null` when they never did. `starts_unknown` says the pulls may not reach back to the account's
first warp and nothing was said of what came before them: the oldest pity may be short.

### `PUT /accounts/{uid}/gacha/corrections`

Pins a correction to the record: to the pull in `row` `anchor` of the pool — or, `0` for anchor,
to before the pool's first pull.

```json
{
  "gacha_type": 11,
  "anchor": 123,
  "place": "at",
  "pity5": 89,
  "pity4": null,
  "guarantee5": true,
  "guarantee4": null,
  "outcome": "won"
}
```

- `anchor` is the pull's `row` as `/gacha/pulls` serves it. Negative: `400`.
- `place` is `"at"` — what the pull itself came at: its pity, and how its 50/50 went — or
  `"after"`: the counters once the pull was made, which the pulls after it count on from.
- `outcome` is `"won"`, `"lost"` or `"guaranteed"`, for a 4 or 5 star whose 50/50 the user knows;
  `null` when the correction didn't say.
- Every field of the correction `null` removes the correction pinned there, exactly like the
  command.
- An unknown `gacha_type`: `400`.

The answer is the account's `/gacha` answer, since a correction moves pity around. A correction
landing also tells the `/ws` clients: `PullsConfirmed` carries the account's whole history, which
the correction reaches into.

### `GET /accounts/{uid}/gacha/pulls`

The pull record: pure ids plus the facts only the server can compute — the outcome, the pity the
pull was made at, the row corrections are pinned to, and whether a correction is pinned to it.
The pool, the item's name and rarity are not here: clients resolve them from `gacha_type` and
`item_id` and the game data they bundle.

```json
[
  {
    "id": "1700000000000000067",
    "uid": 800000001,
    "gacha_type": 11,
    "gacha_id": 2142,
    "item_id": 1306,
    "time": "2023-11-14T22:13:20Z",
    "request_no": 12,
    "batch_index": 0,
    "pity": 74,
    "row": 123,
    "result": "won",
    "corrected": false
  }
]
```

- `pity` is the counter the pull was made at: the 4 star counter for a 4 star, the 5 star counter
  otherwise.
- `result` is `"won"`, `"lost"` or `"guaranteed"` for a 5 star where that's known from a record
  of the banner, `null` otherwise.
- `corrected` says a correction is pinned to this pull, at or after its row, so the pity and
  outcome are the user's. The corrected values are baked into `pity` and `result`; the flag says
  *that* these numbers are user-set.
- The outcomes and the pity are worked out over the whole history before the query narrows
  anything, so what a pull turned out to be doesn't change with what's asked for.

The query narrows, and `400`s for a `since` that isn't a time or an `only` that isn't one of
those:

| Parameter | Narrows by |
|---|---|
| `gacha_type` | the pulls of this warp type |
| `gacha_id` | the pulls of this banner |
| `since` | pulls from this time on, as RFC 3339 or Unix seconds |
| `limit` | at most this many, the newest |
| `only` | `unconfirmed`, `confirmed` and `corrected`, comma separated in any order; all by default |

`unconfirmed` keeps the pulls still waiting for their id, `confirmed` those the history has;
`corrected` keeps the pulls a correction is pinned to, and combines with the rest —
`only=corrected,unconfirmed` is the corrected pulls that are still unconfirmed.

Pulls come oldest first, in the order they were made: known ids sort among themselves, pulls
without one by when they were seen, after any pull with an id from the same second.

### `POST /accounts/{uid}/gacha/pulls`

Imports a warp history, as a multipart upload. A file named `*.csv` is imported as a warp history
CSV; a file named `starrailstation-backup_YYYY-MM-DD.dat` as a Star Rail Station backup.
`201` ("Uploading...") once at least one file was accepted, `400` for a body without one or with
a file neither import reads.

Imports run through the service's command queue, like a sync: the outcome is observable as the
pulls arrive and as `/status`'s `last_sync` and `last_error` move.

### `GET /accounts/{uid}/gacha/pulls/csv`

The pull record as CSV, `text/csv`, the same order and the same worked-out outcomes as the JSON:

```
id,uid,gacha_type,pool,gacha_id,item_id,name,rarity,time,request_no,batch_index,result
```

`id`, `request_no` and `result` are empty where they're `null` on the wire; `name` is the item's
name from the baked game data, empty when unknown.

## Status

### `GET /accounts/{uid}/status`

Whether the archiver is keeping the account up to date: its own machinery — the key it syncs
with, when it last synced and what went wrong when it didn't, and when it next looks at the
history. An account it has never heard of answers with nulls rather than a `404`, like `/gacha`.

```json
{
  "uid": 800000001,
  "key": { "origin": "capture", "obtained_at": "2026-12-01T10:00:00Z" },
  "last_sync": "2026-12-24T07:00:00Z",
  "last_error": null,
  "next_look": "2026-12-24T09:30:00Z"
}
```

- `key` is the authkey it has for the account — where it came from (`"capture"`, `"cache"` or
  `"link"`) and when it got it — or `null` when it has none.
- `last_error` is what went wrong when a sync didn't.
- `next_look` is when the history is next looked at for the live pulls waiting, `null` when none
  wait or the key no longer works.

### `POST /accounts/{uid}/status/sync`

Fetches the history from the game now. The service handles commands one at a time and a sync
walks the game's history API pool by pool, so this answers `202` once queued rather than blocking:
the outcome is observable in `/status` as `last_sync`, `last_error` and `next_look` move. A sync
needs a working authkey — when there isn't one the queued command fails and `last_error` says why.

## Info

### `GET /info/banners`

Every banner the database knows that belongs to a warp this version knows — the baked list from
Star Rail Station and what the capture has seen are both in the database.

```json
[
  {
    "gacha_id": 2142,
    "gacha_type": 11,
    "title": "Character — Sparkle",
    "begin": "2026-11-05T10:00:00Z",
    "end": "2026-11-26T14:59:00Z",
    "rate_up": [1306, 1202, 1214],
    "off": [1004],
    "art_item": 1306
  }
]
```

- `title` is the banner's name to show: its pool's label, then the name of the 5 star it features.
  Nothing has a banner's own name, the game's packets and Star Rail Station's list alike, so this
  stands in for one, the way the warp screen shows a pool's label over its featured item's name.
  The label alone when no featured 5 star's name is known.
- `begin`/`end` are `null` for one that doesn't end (or hasn't been seen to begin).
- `rate_up` are the items with a raised rate, 5 and 4 stars; `off` is what the banner gives on a
  lost 50/50, as far as outcomes or a backup told.
- `art_item` is the item the banner's art is filed under: hsr-warp-art keeps each banner's layers
  under the 5 star it features rather than under the banner's own id. `null` when the banner
  features no 5 star the baked data rates.

### `GET /info/banners/{id}`

The banner `id`, or `404` when the database doesn't know it.

## Art

The art routes are a directory, not a proxy: hsr-warp-art's files are content-addressed and
immutable, and they sit in an R2 bucket behind Cloudflare's cache, so the archiver hands out links
to the source and lets the browser and the CDN cache from there. The one file the archiver fetches
is the manifest (`index.json`), never edge-cached — it's how a new version is found out — with a
kept copy standing in for a day, and for a source that can't be reached at all.

The source is hsr-warp-art's bucket (`https://sparxie.anemew.me`) unless
`RELIQUARY_ARCHIVER_WARP_ART` says otherwise. An http(s) value there is a source to link to; a
folder value still feeds the GUI's own art cache, but has no browser-reachable URL to link to, so
the art routes answer `503` while one is set.

### `GET /info/banners/{id}/art`

A banner's art, as the manifest lays it out: every layer with its file's address at the art's
source, and the panel behind them.

```json
{
  "build": "20261029-0524",
  "layers": [
    {
      "url": "https://sparxie.anemew.me/characters/1306/avatar.jxl?v=9f27bc41d0e8a613",
      "layer": "avatar",
      "canvas": [1920, 1080],
      "rect": [0, 0, 1920, 1080],
      "on_screen": [0, 0, 1920, 1080],
      "weight": {
        "centre": [960.5, 540],
        "core": [700, 100, 520, 900],
        "person": [720, 120, 480, 860],
        "head": [880, 160, 160, 160]
      }
    }
  ],
  "surface": {
    "fill": { "start": [0.1, 0.1, 0.2, 1], "end": [0.05, 0.05, 0.1, 1] },
    "fade": null,
    "pattern": null
  }
}
```

- Each layer's `url` is `{source}/{file}?v={version}`, where `version` is the file's sha256's
  first 16 hex digits, or the game build when the manifest has no hash for it. The bucket's edge
  cache keeps files a year, and a new version is then a new address rather than a stale copy.
- `layer` is `"backdrop"`, `"bg"`, `"avatar"` (the character or light cone), `"front"`,
  `"front2"` (a second front, over the first: some collab banners have two), `"tab"` and
  `"tab_selected"` (the banner's ticket on the warp screen's tabs — whole pictures, not pieces of
  the canvas).
- `canvas` is the canvas the banner's layers are cut from; `rect` is this layer's piece of it —
  x, y, width, height from the top left; `on_screen` is where the game draws the canvas on its
  1920x1080 reference screen.
- `weight` is where the layer's visual weight sits, measured from its opacity: `centre`, `core`
  (the box holding most of it, without the props and effects), and `person`/`head` when an anime
  person detector found them. `null` when the manifest has none.
- `surface` is the panel behind the art in the game: `fill` and `fade` as sRGB+alpha colors in
  0..1 (a gradient's two ends, the game's runs between them at an angle), and `pattern` — a motif
  tiled over both, with its `file` a path under the art's source (join it to the source base any
  layer `url` carries), its `color` what the game draws it in, and its `tile` one copy's size on
  the 1920x1080 reference screen. `null` when the art has no panel behind it.

Statuses: `404` when the database doesn't know the banner, when it features no 5 star the game's
data rates (so its art is filed under none), or when the manifest has none of that banner; `502`
when the manifest can't be had; `503` when there's no cache folder to keep it in or the source is
a folder.

### `GET /info/art/items/{item}`

An item's icon, as a `302` redirect to the icon's address at the art's source, versioned the same
way. An item's icon isn't enumerated in any manifest, so this route is the directory that maps an
id to a link — and a redirect is transparent to the `<img>` that consumes it. This is what pairs
with the `item_id` the JSON history gives each pull.

Statuses: `404` when the art has no icon for that item; `502`/`503` as above.

## WebSocket

### `GET /ws`

The live capture's events, and the history's, as the GUI's selected account produces them. On
connecting, a client whose account is already selected gets its whole export once, as
`InitialScan`; a client that falls behind is brought up to date the same way. Clients send nothing.

Messages are JSON objects tagged `"event"`:

- The capture's, projected for the optimizer: `InitialScan` (the whole export), `GachaResult`
  (one warp request), `UpdateGachaFunds`, `UpdateMaterials`, `UpdateLightCones`, `UpdateRelics`,
  `UpdateCharacters`, `DeleteRelics`, `DeleteLightCones`, `RelicBox` — each with a `data` field.
- The history's: `PullsConfirmed`, with `uid` and `pulls` — live pulls the history confirmed,
  rewritten records as `GET /accounts/{uid}/gacha/pulls` serves them, or, when a correction lands
  and moves pity around, the account's whole history, which the correction reaches into.

Only the selected account's events are sent, the way the GUI selects accounts; when no account is
selected, nothing is.

## What goes away

The redesign is breaking, confirmed OK. What's gone, and what serves it now:

| Gone | Served by |
|---|---|
| `GET /accounts/{uid}/summary` | `/gacha` (standing) + `/gacha/stats` (record) + `/status` (sync machinery) |
| `GET /accounts/{uid}/pulls`, `/pulls/csv`, `POST /pulls` | the `/gacha/pulls` family |
| `AccountDetailJson`'s pools / funds / sync fields | `/gacha`, `/inventory`, `/status` |
| `Summary`'s wire fields for key, sync, banners, names, 5★ highlights | `/status`, `/info/banners`, `/gacha/pulls` — or gone, clients resolve `item_id` from their own game data |
| `PullJson`'s `pool` label, `name`, `rarity` | derived client-side from `gacha_type` and `item_id` |
| `BannerJson`'s `pool` label and item `name`/`rarity` | `pool` from `gacha_type`; items reduced to bare id arrays |
| `GET /info/banners/{id}/art/{layer}` (the byte proxy) | gone — the manifest's layer `url`s point at the source |

The `Summary` struct and the service's `summary()` stay internal: the GUI hears them in process,
never over the wire.
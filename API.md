# reliquary-archiver HTTP API

The HTTP surface reliquary-archiver serves while it captures: the accounts it has heard of, what
it knows of each — who plays it, what its bag holds, how its warps stand, what its pulls were —
and the banner catalog.

The server itself needs the `stream` feature (`--stream`, port `--websocket-port`, default
`23313`), and every route but the liveness `/` and the websocket `/ws` needs `server` — which
implies `stream`. The account and warp routes need `warps`, the art routes need `art`. Browser pages may
fetch from the origins `--cors-origin` lists (repeatable or comma separated, or
`RELIQUARY_ARCHIVER_CORS_ORIGINS`); with none given, any origin is allowed. Answers are compressed
for clients whose `accept-encoding` accepts gzip or deflate.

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
- **Items are bare ids** (`item_id`, `rate_up`, `off`, `art_item`, and `trailblazer`, the
  Trailblazer's character id). Names and rarities are on no wire: clients resolve them from the
  game data they bundle.
- **Errors** are a status code and a JSON body saying why — `{"error": "<message>"}` — never a
  bare string. Every error wears that body, rejections included: a body that isn't the JSON the
  route asks for, a `{uid}` that isn't a number, a query that won't parse — all answer the same
  way, and so does a `404`.
- **`404` means the archiver holds nothing of that thing.** `/gacha` and `/status` are the
  exceptions by design: an account with no warps on record still stands at nothing, which is an
  answer.
- **`503` means the archiver isn't keeping a warp history.** The warps half opens its database
  when the capture starts; when it couldn't — or when warps aren't kept at all, a recording's
  traffic among them — every warps route answers `503` with
  `{"error": "the archiver isn't keeping a warp history"}`.

## Routes

| Route | Feature | What it answers |
|---|---|---|
| `GET /` | `stream` | a liveness answer, as JSON |
| `GET /accounts` | `server`, `warps` | every account the database holds anything of |
| `GET /accounts/{uid}` | `server`, `warps` | one account's profile |
| `GET /accounts/{uid}/export` | `server`, `warps` | the fribbels export, made on demand |
| `GET /accounts/{uid}/inventory` | `server`, `warps` | the account's whole material bag |
| `GET /accounts/{uid}/accounting` | `server`, `warps` | the account's accounting — what changed, when, and what moved it |
| `GET /accounts/{uid}/gacha` | `server`, `warps` | how the warps stand, what the record says, and what they're bought with |
| `PUT /accounts/{uid}/gacha/corrections` | `server`, `warps` | correct the record; answers the new standing |
| `GET /accounts/{uid}/gacha/pulls` | `server`, `warps` | the pull record, as JSON, CSV or a UIGF archive |
| `POST /accounts/{uid}/gacha/pulls` | `server`, `warps` | import a CSV or Star Rail Station backup |
| `GET /accounts/{uid}/status` | `server`, `warps` | the archiver's own sync machinery |
| `POST /accounts/{uid}/status/sync` | `server`, `warps` | fetch the history now |
| `GET /info/banners` | `server`, `warps` | every banner the database knows |
| `GET /info/banners/{id}` | `server`, `warps` | one banner |
| `GET /info/banners/{id}/art` | `server`, `art` | a banner's art layout, linked at its source |
| `GET /info/art/{*file}` | `server`, `art` | an art file, as a redirect to its source — or, asked, cached and served |
| `GET /info/art/items/{item}` | `server`, `art` | an item's icon, as a redirect to its source |
| `GET /ws` | `stream` | the live capture's events, and the history's |

## Liveness

### `GET /`

A liveness answer, as JSON:

```json
{
  "status": "ok",
  "version": "0.21.0",
  "uptime_seconds": 3600,
  "features": { "warps": true, "art": true, "metrics": true, "server": true, "stream": true }
}
```

- `status` is `"ok"` whenever the server answers — reaching it at all is the liveness.
- `version` is the archiver's own version.
- `uptime_seconds` is how long the server has been up.
- `features` says which halves this build compiled in, so a client knows which routes can answer:
  `warps` (the account and warp routes), `art` (the banner art and the items' icons), `metrics`
  (the counted Prometheus text), `server` (the HTTP API — every route but `/` and `/ws`), and
  `stream` (the capture the server rides on — always true here, since the server module itself is
  behind `stream`).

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
    "trailblazer": 8001,
    "pulls": 1234,
    "newest_pull": "2026-12-20T10:00:00Z",
    "funds": { "stellar_jade": 1234, "oneric_shards": 56, "standard_passes": 3, "special_passes": 12, "starlight": 34 },
    "last_seen": "2026-12-24T08:00:00Z",
    "last_export": "2026-12-24T07:30:00Z"
  }
]
```

`nickname`, `level`, `world_level` and `trailblazer` are `null` until a login or an export has
said them; `newest_pull` is `null` for an account with no pulls; `last_seen` is the newest time
anything was received of the account — a pull, a sync, a saved export, a key — and `null` when
nothing records it. `trailblazer` is the character id of the Trailblazer it plays — `8000` and up,
one id per path and gender — which clients resolve from their game data, as they do every other id
here. `funds` is the same object `/gacha` serves, from the same live-else-saved holdings, standing
at `0` when there are none.

### `GET /accounts/{uid}`

The account's profile: who plays it and how fresh what the archiver holds of it is. `404` when the
database holds nothing of it.

```json
{
  "uid": 800000001,
  "nickname": "Tripwire",
  "level": 60,
  "world_level": 6,
  "trailblazer": 8001,
  "pulls": 1234,
  "newest_pull": "2026-12-20T10:00:00Z",
  "funds": { "stellar_jade": 1234, "oneric_shards": 56, "standard_passes": 3, "special_passes": 12, "starlight": 34 },
  "last_seen": "2026-12-24T08:00:00Z",
  "last_export": "2026-12-24T07:30:00Z"
}
```

The profile is the list's object — the same fields, the same shape. The pull records, the standing
and the archiver's own state have names now: `/gacha/pulls`, `/gacha` and `/status`.

### `GET /accounts/{uid}/export`

The account's fribbels export, made on demand: the capture's fresh one while the account is
connected and its export is complete, else the one the database saved, which outlives a restart.
`404` when neither is there.

The body is the export format the optimizer reads: `source`, `build`, `version`, `metadata`
(`uid`, `trailblazer`), `gacha` (`stellar_jade`, `oneric_shards`), `materials`, `light_cones`,
`relics`, `characters`, `recon_relics`. The export's own `metadata.trailblazer` stays the
optimizer's `"Stelle"`/`"Caelus"` name: that field is the optimizer's schema, and it reads it as
a name — the Trailblazer's character id is already in the export's `characters` list, and the id
is what the account routes serve.

### `GET /accounts/{uid}/inventory`

What the account holds: the whole material bag — every item the bag reports, consumables among
them — with credits riding in it as one stack among the rest, there's no field of their own for
them, and with when the bag was last received. Relics, light cones and characters are not here:
they're in `/export`. Like `/export`, the live capture's bag while the account is connected, else
the saved export's. `404` when neither is there.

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

The query narrows, and `400`s for an `items` value that isn't ids:

| Parameter | Narrows by |
|---|---|
| `items` | the bag's stacks of these item ids, comma separated; an id the bag doesn't hold simply doesn't appear |

The bag is bare ids and counts, so filtering by name, rarity or kind is the client's — it
resolves those from the game data it bundles.

### `GET /accounts/{uid}/accounting`

The account's accounting: the record of what changed and when, kept whether `--log-tracking`
asked for it or not — a pull, a currency's new balance, a relic or light cone the account lost, a
character or material that changed. The changes come oldest first. An account nothing has changed
of answers with an empty list, like `/gacha` never `404`s.

```json
[
  {
    "time": "2023-11-14T22:13:20Z",
    "kind": "currency",
    "detail": { "name": "stellar jade", "balance": 4000 },
    "delta": null
  },
  {
    "time": "2023-11-14T22:14:20Z",
    "kind": "pull",
    "detail": { "gacha_id": 2142, "num": 10, "request_no": 12 },
    "delta": null
  },
  {
    "time": "2023-11-14T22:15:20Z",
    "kind": "currency",
    "detail": { "name": "stellar jade", "balance": 2400 },
    "delta": -1600
  }
]
```

- `time` is an RFC 3339 time in UTC, as the pulls' are.
- `kind` is what changed: `pull`, `currency`, `relic`, `light cone`, `character` or `material`.
- `detail` is the change itself, as JSON — a pull's `gacha_id`, `num` and `request_no`; a
  currency's `name` and `balance`; a lost relic's or light cone's `id`; a character's or
  material's whole self, as `/export` serializes it.
- `delta` is, for a currency line, what moved it: this balance minus the one before it. `null` for
  the first line of a currency and for every other kind. The delta is read off the account's lines
  around the one, so it doesn't change with what the query narrows.

The query narrows, and `400`s for a `since` that isn't a time or a `kind` that isn't one of the
six:

| Parameter | Narrows by |
|---|---|
| `since` | changes from this time on, as RFC 3339 or Unix seconds |
| `kind` | changes of this kind |
| `limit` | at most this many, the oldest first |

A lost relic or light cone stays in the database whole, flagged, so a later export can still
rebuild what the account lost — its accounting line only marks which one went.

## Gacha

### `GET /accounts/{uid}/gacha`

How the account's warps stand, what the record says of them, and the resources warps are bought
with — the counters a warp planner plans against, and the history behind them. The pull-by-pull
record is `/gacha/pulls`. Unlike `/inventory` it never `404`s: an account with no warps on record
stands at nothing, which is an answer.

```json
{
  "uid": 800000001,
  "funds": { "stellar_jade": 1234, "oneric_shards": 56, "standard_passes": 3, "special_passes": 12, "starlight": 34 },
  "pools": [
    {
      "gacha_type": 11,
      "pity5": 42,
      "pity4": 3,
      "guarantee5": true,
      "guarantee4": false,
      "total": 500,
      "count5": 8,
      "count4": 45,
      "avg_pity5": 62.3,
      "avg_pity4": 4.7,
      "won5": 4,
      "lost5": 2,
      "won4": 20,
      "lost4": 15,
      "carried_in": { "pity5": 30, "pity4": null, "guarantee5": true, "guarantee4": null, "outcome": null },
      "starts_unknown": false
    }
  ],
  "unconfirmed": 2,
  "request_counter": 1234
}
```

- `funds` holds the resources warps are bought with: `stellar_jade` and `oneric_shards` as the
  account's currency; `standard_passes` (Star Rail Pass, material `101`, for the standard and
  departure warps) and `special_passes` (Star Rail Special Pass, material `102`, for the event
  warps); and `starlight` (Undying Starlight, material `252` — a planner converts it to special
  passes at 20:1 itself). All are counted from the bag. They come from the same live-else-saved
  holdings as `/inventory`, and stand at `0` when there are none.
- `pools` covers character, light cone and standard always, plus every pool with pulls. Each entry
  is a warp type's, not a banner's: banners of the type running at once share one pity counter,
  and a banner's end carries the counters to the next of its type untouched. Which banners those
  are, and what each features, is `/info/banners`'s — ask it for the type's banners, `active` for
  the ones running now.
- `pity5`/`pity4` are pulls since the last 5 star and 4 star; `guarantee5`/`guarantee4` say
  whether the next 5 star (4 star) is known to be featured, `null` when it isn't known either way.
  All are worked out over the whole history, including the user's corrections.
- `total` is the pool's pull count; `count5`/`count4` every 5 star and 4 star pulled; `avg_pity5`
  and `avg_pity4` the average pity the pool's 5 stars and 4 stars came at.
- `won5`/`lost5` are the 50/50 record for the 5 stars, and `won4`/`lost4` the same for a banner's
  rate-up 4 stars: won and lost, the win rate `won5`/(`won5`+`lost5`) and `won4`/(`won4`+`lost4`).
  Neither counts a star that arrived guaranteed — its 50/50 having been lost before it — or one the
  record can't tell, and neither is a count of stars pulled: every 5 star pulled is `count5`, every
  4 star `count4`.
- `carried_in` is what the counters were set to before the pool's first pull, when the user said —
  `null` when they never did. `starts_unknown` says the pulls may not reach back to the account's
  first warp and nothing was said of what came before them: the oldest pity may be short.
- `unconfirmed` counts the live pulls waiting for the history; `request_counter` is the account's
  warp request counter as of the latest pull seen live.

The query narrows, and `400`s for a `gacha_type` the game doesn't number:

| Parameter | Narrows by |
|---|---|
| `gacha_type` | the warps of these warp types, comma separated |

`funds`, `unconfirmed` and `request_counter` are the account's own and stand whole whatever the
query narrows.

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
- `result` is `"won"`, `"lost"` or `"guaranteed"` for a 4 or 5 star on a banner with a raised
  rate, where the banner's record tells how its 50/50 went; `null` otherwise — a 3 star, a banner
  without a raised rate, or one the record can't tell.
- `corrected` says a correction is pinned to this pull, at or after its row, so the pity and
  outcome are the user's. The corrected values are baked into `pity` and `result`; the flag says
  *that* these numbers are user-set.
- The outcomes and the pity are worked out over the whole history before the query narrows
  anything, so what a pull turned out to be doesn't change with what's asked for.

The query narrows, and `400`s for a `since` that isn't a time, an `only` that isn't one of those,
a `direction` that isn't `asc` or `desc`, or a `format` that isn't `json`, `csv` or `uigf`:

| Parameter | Narrows by |
|---|---|
| `gacha_type` | the pulls of this warp type |
| `gacha_id` | the pulls of this banner |
| `since` | pulls from this time on, as RFC 3339 or Unix seconds |
| `limit` | at most this many, the first in the order `direction` asks for |
| `only` | `unconfirmed`, `confirmed` and `corrected`, comma separated in any order; all by default |
| `direction` | `asc` — oldest first, the default — or `desc`, newest first |
| `format` | `json` — the default — `csv`, the record as CSV, or `uigf`, the record as a UIGF archive |

`unconfirmed` keeps the pulls still waiting for their id, `confirmed` those the history has;
`corrected` keeps the pulls a correction is pinned to, and combines with the rest —
`only=corrected,unconfirmed` is the corrected pulls that are still unconfirmed.

The order is asked for, not narrowed: `direction` is `asc` — oldest first, the order the pulls
were made in, the default — or `desc`, newest first. `limit` follows it, keeping the first N in
that order, so `asc` keeps the oldest N and `desc` the newest N. Pulls sort by the time they were
made: known ids among themselves, pulls without one by when they were seen, after any pull with
an id from the same second.

`since` doubles as a paging cursor going forward: asking with `direction=asc` and a `since` at
the newest pull seen so far walks the history a page at a time toward the present. Times are to
the second, so a page cut mid-second repeats that second's pulls on the next page. A `desc` page
is simply the newest N and doesn't continue with `since`.

With `?format=csv` the record comes as CSV, `text/csv`, the same order and the same worked-out
outcomes as the JSON. Deducible fields are off it, as in the JSON: the pool from `gacha_type`, the
name and the rarity from `item_id`, which clients resolve from their game data.

```
id,uid,gacha_type,gacha_id,item_id,time,request_no,batch_index,result
```

`id`, `request_no` and `result` are empty where they're `null` on the wire.

With `?format=uigf` the record comes as a UIGF archive — the Uniformed Interchangeable GachaLog
Format, the standard gacha logs exchange in between tools — the v4.2 schema's Star Rail section.
The archive is deterministic and the same from any host: it declares UTC — `timezone` 0, the
times `YYYY-MM-DD HH:MM:SS` in UTC, the same instants the JSON record's RFC 3339 times name — and
carries only the schema's required fields, `gacha_type`, `gacha_id`, `time`, `item_id` and `id`,
as the strings UIGF writes them. The optional ones are left off, the way the wire CSV leaves off
the deducible ones: `count` is always 1, and `name`, `item_type` and `rank_type` are resolved from
the game data clients bundle. The pulls the game's history hasn't confirmed yet have no `id`, and
the schema requires one, so they stay out — the JSON and CSV forms still show every pull. The
query's narrowing and order reach the archive: it holds the records the query kept, in the order
they're served.

```json
{
  "info": {
    "export_timestamp": 1798101000,
    "export_app": "reliquary-archiver",
    "export_app_version": "0.21.0",
    "version": "v4.2"
  },
  "hkrpg": [
    {
      "uid": "800000001",
      "timezone": 0,
      "list": [
        { "gacha_type": "11", "gacha_id": "2142", "time": "2023-11-14 22:13:20", "item_id": "1306", "id": "1700000000000000067" }
      ]
    }
  ]
}
```

The account stands in the `hkrpg` list even with no records to show, the way `/gacha` never `404`s:
an archive says whose log it is.

### `POST /accounts/{uid}/gacha/pulls`

Imports a warp history, as a multipart upload. A file named `*.csv` is imported as a warp history
CSV; a file named `starrailstation-backup_YYYY-MM-DD.dat` as a Star Rail Station backup. The
upload is tried and aborted as one: every file part is read and classified before anything is
queued, so a body without one or with a file neither import reads imports nothing — the parsable
ones are rejected with the rest. `201` answers only when every file was accepted, with the count
it carries:

```json
{ "status": "uploading", "files": 1 }
```

`400` answers for a body without one or with a file neither import reads, and for a multipart body
that can't be read.

Imports run through the service's command queue, like a sync: the outcome is observable as the
pulls arrive and in `/status`, where the key's `last_sync` and `last_error` move.

## Status

### `GET /accounts/{uid}/status`

Whether the archiver is keeping the account up to date: its own machinery — the key it syncs
with, when it last synced and what went wrong when it didn't, and when it next looks at the
history, all of it belonging to the key. An account it has never heard of answers with an empty
`key` rather than a `404`, like `/gacha`.

```json
{
  "uid": 800000001,
  "key": {
    "authkey": {
      "origin": "capture",
      "obtained_at": "2026-12-24T06:00:00Z",
      "valid": true,
      "last_sync": "2026-12-24T07:00:00Z",
      "last_error": null,
      "next_look": "2026-12-24T09:30:00Z"
    }
  }
}
```

- `key` is an object keyed by the type of key it holds — `"authkey"` today, room for others as
  they come. It is empty `{}` only for an account that never had one: a key once held stays here,
  expired or refused, until a new one replaces it.
- Each key says where it came from (`"capture"`, `"cache"` or `"link"`) and when the archiver got
  it. `valid` says whether it still works: an authkey is worth asking the history with for 24
  hours from `obtained_at`; past that, or once the game has refused it, it's `false` until the
  capture brings a new one.
- `last_sync` and `last_error` are when it last synced, and what went wrong when it didn't.
  `last_error` is the history API's error as the archiver remembers it — the variant that
  happened, `"Expired"` or `"Throttled"` when it carries no detail, `{"Rejected": "…"}` or
  `{"Network": "…"}` when it does — and `null` when the last sync went well or nothing is
  remembered.
- `next_look` is when the history is next looked at for the live pulls waiting, `null` when none
  wait or the key no longer works.

### `POST /accounts/{uid}/status/sync`

Fetches the history from the game now. The service handles commands one at a time and a sync
walks the game's history API pool by pool, so this answers `202` once queued rather than blocking:
the outcome is observable in `/status` as the key's `last_sync`, `last_error` and `next_look`
move. A sync needs a working authkey — when there isn't one the queued command fails and
`last_error` says why.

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

- `title` is the banner's name to show. The game keeps banner names in its TextMap, which the
  archiver doesn't read yet; until it does, this stands in for one — what it's made of is the
  archiver's business.
- `begin`/`end` are `null` for one that doesn't end (or hasn't been seen to begin).
- `rate_up` are the items with a raised rate, 5 and 4 stars; `off` is what the banner gives on a
  lost 50/50, as far as outcomes or a backup told.
- `art_item` is the item the banner's art is filed under: hsr-warp-art keeps each banner's layers
  under the 5 star it features rather than under the banner's own id. `null` when the banner
  features no 5 star the baked data rates.

The query narrows — filters combine — and `400`s for a `gacha_type` or `item` that isn't an id, or
a `since`/`until` that isn't a time:

| Parameter | Narrows by |
|---|---|
| `gacha_type` | the banners of these warp types, comma separated |
| `active` | the banners running now: begun, and not ended — one that doesn't end (`end` null) counts as running |
| `since` | banners from this time on, as RFC 3339 or Unix seconds |
| `until` | banners up to this time, as RFC 3339 or Unix seconds |
| `item` | the banners featuring this item, in `rate_up` or `off` |

`since` and `until` together keep the banners overlapping the window they set — begun before it
ends, and ended after it begins, or with no end at all.

### `GET /info/banners/{id}`

The banner `id`, as the same object `/info/banners` lists for it, or `404` when the database
doesn't know it.

## Art

The art routes hand out hsr-warp-art's files at their source by default: its files are
content-addressed and immutable, and they sit in an R2 bucket behind Cloudflare's cache, so the
archiver redirects to them and lets the browser and the CDN cache from there. A request carrying
`?cache=true` gets the bytes from the archiver instead — it fetches the file once, keeps it under
the cache folder, and serves it from there — for clients that would rather get everything from one
place. What the archiver fetches on its own, beyond asked files, is the manifest (`index.json`),
never edge-cached — it's how a new version is found out — with a kept copy standing in for a day,
and for a source that can't be reached at all.

The source is hsr-warp-art's bucket (`https://sparxie.anemew.me`) unless
`RELIQUARY_ARCHIVER_WARP_ART` says otherwise: an http(s) address is a URL to ask, anything else a
folder to read — for trying a new extraction without touching the bucket.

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

Statuses: `503` while the archiver isn't keeping a warp history — the item the banner's art is
filed under is looked up in the database — or when there's no cache folder to keep the art in;
`404` when the database doesn't know the banner, when it features no 5 star the game's data rates
(so its art is filed under none), or when the manifest has none of that banner; `502` when the
manifest can't be had.

A client that would rather have the archiver serve a layer's bytes, or serve them from its cache,
can ask for the same path at `GET /info/art/{*file}` below.

### `GET /info/art/{*file}`

An art file, by the path the manifest files it under — `characters/1306/avatar.jxl`, say, the path
a layer `url` carries after the source's base — and versioned the same way, `?v=`.

By default — `cache` left out, or `?cache=false` — this is a `302` redirect to the file's address
at the art's source, `{source}/{file}?v={version}`, transparent to the `<img>` and the CDN that
consume it. A request carrying `?cache=true` gets the bytes from the archiver instead: the file is
fetched from the source once, kept under the cache folder, and served from there — for clients that
would rather get everything from one place, or that can't reach the source's CDN. The cache is keyed
by the version, so a new version is a new address and an old one is never stale.

Statuses: `400` for a `cache` that isn't `true` or `false`, or a path that would reach outside the
art; `502` when the file can't be had from the source in cache mode; `503` when there's no cache
folder to keep it in. A plain redirect only points — whether the file is there is the source's
answer.

### `GET /info/art/items/{item}`

An item's icon, as a `302` redirect to the icon's address at the art's source, versioned the same
way — or, with `?cache=true`, fetched once, cached and served the way `GET /info/art/{*file}` does.
An item's icon isn't enumerated in any manifest, so this route is the directory that maps an id to
a link — and a redirect is transparent to the `<img>` that consumes it. This is what pairs with
the `item_id` the JSON history gives each pull.

Statuses: `400` for a `cache` that isn't `true` or `false`; `404` when the art has no icon for that
item; `502`/`503` as above.

## WebSocket

### `GET /ws`

The live capture's events, and the history's, as the GUI's selected account produces them. On
connecting, a client whose account is already selected gets its whole export once, as
`InitialScan`; a client that falls behind is brought up to date the same way — the scan is the
one-shot that brings a client up to date, and the events around it are the live ones: what was
seen before the scan is skipped, the scan having it all. Clients send nothing.

Messages are JSON objects tagged `"event"`:

- The capture's, projected for the optimizer: `InitialScan` (the whole export), `GachaResult`
  (one warp request), `UpdateGachaFunds`, `UpdateMaterials`, `UpdateLightCones`, `UpdateRelics`,
  `UpdateCharacters`, `DeleteRelics`, `DeleteLightCones`, `RelicBox` — each with a `data` field.
- The history's: `PullsConfirmed`, with `uid` and `pulls` — live pulls the history confirmed,
  rewritten records as `GET /accounts/{uid}/gacha/pulls` serves them, or, when a correction lands
  and moves pity around, the account's whole history, which the correction reaches into.

Only the selected account's events are sent, the way the GUI selects accounts; when no account is
selected, nothing is.

## What changed from the old surface

This build's server answered `GET /` with a plain-text `OK` and streamed `/ws` alone. The plain
text is gone — `GET /` answers the JSON liveness above — and `/ws` keeps its events, with the
history's half now riding them. Every other route here is new.
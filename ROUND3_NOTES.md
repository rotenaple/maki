# Round 3 investigation: JS budget branch (on top of 86481c4)

Local only, no Unraid/push. Base verified: `86481c4` reachable; branch
`investigate/js-round3` created from it in a worktree.

Evidence: synthetic fixture in docker `node:22`, 2M rows over 56 days
(~35.7k/day), hot party `war_dogs_iv` (80,000 buyer / 57,143 seller
rows, in the 2025 wrapped window), categories `c/u/r/ur/e/l` weighted
(rare = 339,938 rows), seasons 1–8 (season 2 = 250,489 rows), mixed
int/float prices, prod-like typed schema plus a typeless-schema edge
DB for deviant storage types. DB copies ran on container-local disk.
**Timings are indicative only** (docker medians); plans, dbstat sizes,
hash parity and counter dumps are reliable. Sizes scaled to 16.4M rows
as bytes/row x 8.2 from the 2M fixture.

## 1. Batched counter maintenance — PROTOTYPED (clears 20% by ~2x)

Round 2 attribution: per-row INSERT triggers cost +156ms/10k inserted
rows (vs +106ms/10k for the branch's two extra indexes). Prototype:
drop the six triggers; `/api/insert` group-aggregates the
just-inserted rowid range inside the same transaction (the trigger
CASE guards re-evaluated by SQLite over the stored rows,
`GROUP BY` valid-season / lowercased-category / day / bad-ts) and
applies one upsert per distinct season/category/season_category/day
key plus one meta delta (`applyBatchCounters` in app.js). Season/day
keys are selected as TEXT so CAST-saturating magnitudes round-trip
through JS exactly.

Direct-transaction insert times (the handler's inner loop;
interleaved variants on one template copy, WAL checkpointed between
runs, trigger SQL toggled between variants):

| variant (median) | 10k batch | 100k batch |
|---|---|---|
| triggers (base) | 439ms | 4642ms |
| no maintenance (floor) | 277ms | 2348ms |
| JS grouping on raw values | 305ms | 2319ms |
| JS grouping on RETURNING values | 293ms | 2220ms |
| SQL-grouped rowid range (prototyped) | **282ms** | **2296ms** |

Trigger overhead at 10k = 439-277 = **162ms** (round 2 measured 156ms).
The prototyped form removes essentially all of it (282ms vs 277ms
floor): **-36% at 10k, ~-50% at 100k** vs the trigger version — well
over the 20% include threshold. Batched counter cost is within noise
of the no-maintenance floor at both sizes: distinct keys per batch
are tiny (8 seasons x 6 categories x days present).

Correctness is where the JS variants fail and the SQL-grouped form
does not (dump hashes vs trigger version on a crafted deviant batch,
typed and typeless schemas):

- JS-on-raw-values misses everything column affinity converts:
  season `'5'` and timestamp `'1700000000'` (counted by triggers
  after INTEGER-affinity conversion), numeric categories stored as
  TEXT (`123` -> key `'123.0'`, since better-sqlite3 binds JS numbers
  as REAL), etc.
- JS-on-RETURNING (post-affinity values, ASCII-only lower) fails only
  absurd seasons: `1e19` and `9223372036854775807` (JS double = 2^63)
  are excluded by the triggers' `season = CAST(season AS INTEGER)`
  guard but counted by `Number.isInteger` logic with wrong keys.
- Booleans/objects/undefined cannot be bound by better-sqlite3 v12 at
  all (`SQLite3 can only bind numbers, strings, bigints, buffers,
  and null`) — such a batch 500s and rolls back identically in both
  versions (verified over HTTP).
- SQL-grouped form: **hash-identical** to triggers on both schemas,
  including BLOB season/category/timestamp, TEXT seasons, non-ASCII
  categories (SQLite `lower()` is ASCII-only), negative timestamps
  (CAST truncates toward zero; JS `Math.floor` would not), season
  2^53+1, and timestamp 1e24 (saturating day key).

External-insert behavior (the accepted trade): 777 rows inserted by
direct SQL while the proto server was running left the counters
stale (`tradestotal?season=7` unchanged at 249,557; meta.cnt lagged
COUNT(*) by exactly 777) while direct `/api/trades` listings already
saw the rows. After restart the startup fingerprint check
(meta.cnt != COUNT(*)) forced `rebuildMaterialized()` and counts
were exact again (season 7: 250,334 = +777; rare: 340,759 = +777;
independent expected-counts SQL matched). This staleness-until-restart
for direct-SQL writes (inserts now, updates/deletes already) is
documented in the code next to the materialized tables.

## 2. Wrapped seller two-step — exact, but excluded on storage

Seller side on the fixture (57,143 rows in window): groupsSell
66.09ms, mostExpensiveSale (legacy `SELECT * ORDER BY price DESC`)
59.35ms, earliest ~0ms. Buyer references: groupsBuy 14.98ms,
mostExpensiveBuy 2.67ms (buyer_cover is index-only).

| variant | groupsSell | mostExpensive two-step | index size @2M | scaled 16.4M |
|---|---|---|---|---|
| baseline | 66.1ms | 59.4ms (legacy) | — | — |
| lean `(seller, timestamp, category, season, price)` | 10.8ms | 1.81ms | 76,349,440 B (38.2 B/row, build 1.8s) | **0.63GB** |
| task-spec `(+ price, buyer, card_id)` | 10.3ms | 1.86ms | 122,150,912 B (61.1 B/row, build 1.5s) | **1.00GB** |

The planner ignores both narrow indexes for the legacy `SELECT *`
(plan unchanged, 57.8ms). The two-step form — inner
`SELECT rowid, price ... ORDER BY price DESC LIMIT 2` on the cover,
then `SELECT * WHERE rowid=?` — needs neither `buyer` nor `card_id`
in the index; the task-spec columns buy nothing measurable.

Tie exactness (the reason this was deferred): the inner winner
genuinely differs from the legacy winner when max-price rows tie
(same price+timestamp, different category/season: inner index orders
by category next). Engineered fixtures + fuzzing (616 typed + 622
typeless cases: crafted ties, all-NULL prices, int/float-equal
prices, TEXT/BLOB prices, 300 randomized sets per schema):

- With a **LIMIT-2 tie check done in SQL** (`SELECT ? IS ?` on the
  top-2 prices, `IS` is null-safe and type-aware) and fallback to
  the legacy query on a tie: **0 mismatches** in all 1,238 cases.
  The inner winner differed from legacy in 50 typed cases — the
  fallback is load-bearing, not decorative.
- With a JS `===` tie check: 21 mismatches, all typeless BLOB-price
  cases (distinct Buffer objects compare unequal). BLOB prices can't
  arrive via JSON, but the SQL check costs one trivial prepared
  query and is exact for every storage type.
- Worst case for the gain: when the max price is tied in real data
  (plausible with integer prices), mostExpensiveSale falls back to
  the legacy ~59ms query and only the groupsSell saving (~55ms
  fixture) remains.

Verdict: correct-by-construction is achievable, but the lean index
alone is **0.63GB at prod scale** plus ~1.8s build at 2M rows
(~12-15s scaled) plus one more index per inserted row, to shave an
estimated 10-20ms (round 2 estimate) off a 5-requests/min/IP
endpoint whose prod total is 57-75ms. On a budget branch whose
premise is dropping indexes, that trade fails. **Excluded**; if the
budget is ever lifted, take the lean column list with the SQL-IS
tie check, not the task-spec list.

## 3. Filtered deep pagination — materially slow; assessed, not prototyped

Current branch (bucket seek covers only unfiltered / category=all),
HTTP on the fixture server, `/api/trades-paginated?limit=50`:

| request | time |
|---|---|
| unfiltered offset=200k (bucket seek) | 2-8ms |
| category=rare offset=200k | 1078-1183ms |
| season=2 offset=200k | 1620-2209ms |
| category=rare offset=100k | 632-695ms |
| season=2 offset=100k | 850-953ms |
| either offset=0 | 1-2ms |

Direct-SQL legacy medians at offset 200k: rare 1109ms, season 2
1505ms. Plan: `SCAN trades USING INDEX idx_trades_timestamp`
filtered per row — stepping ~1.18M timestamp entries (with table
lookups) to collect 200k rare matches. This is >> the 50ms threshold.

Assessed design (simulated in SQL on the fixture, rowid-identical
pages vs legacy at 100k/200k/near-end/day-boundary offsets):

- New `trade_day_dim_buckets(kind, key, day, cnt)`-style marginal
  tables for category and season (optionally a joint
  season_category kind for two-filter pages), maintained alongside
  the existing counters. Seek: window-sum over the tiny per-key
  bucket table to the bucket containing the offset, boundary row
  within that bucket via the timestamp index, then the page via
  `(timestamp, rowid) <= boundary` — mirroring the existing
  unfiltered seek, with the parse() bounded forms
  (`+category COLLATE NOCASE = ?` / `+season = ?`) in the boundary
  and page queries. Gates mirror `deepPageOffset` (exactly one
  canonical category *or* integer season filter, TIMESTAMP DESC,
  plus the `timestampsNumeric` guard — TEXT timestamps sort first
  under DESC and NULL timestamps are absent from buckets, so
  bad_ts > 0 must fall back to legacy SQL exactly as the unfiltered
  seek does; a null bucket seek (offset beyond the key's total)
  likewise falls back, preserving exact empty-page behavior).
- Day granularity: seek 26-33ms at offset 200k (the within-day
  boundary step dominates: up to a full day's ~35k timestamp entries
  with per-row table lookups on the fixture). Table: 784 rows,
  24,576 bytes at 2M.
- **Hour granularity is the right form**: seek 0.8-1.2ms at 200k,
  tables 18,816 rows / 438,272 bytes at 2M (56 days x 24h).
  Prod size scales as distinct (hour, category) + distinct
  (hour, season) pairs: <= 6 per hour for categories, and seasons
  are time-correlated (1-few active per hour), so even an 8-year
  span (~70k hours) is ~0.5M rows / ~13MB at the fixture's
  23.3 bytes/row. Labelled assumption: real distinct-hour/key
  counts depend on the prod timestamp span and season turnover.
- Cost if built later: a rebuild derivation change (the single-pass
  temp GROUP BY already groups by season/category/day; adding the
  hour dimension and two marginals is mechanical), two meta columns
  for the fingerprint, and maintenance. With triggers that is +2
  upserts/row (~+50ms/10k estimated from round-2 attribution); with
  candidate 1's handler batching it is nearly free (extra distinct
  keys per batch are few) — #3 should only be built on top of #1.
  Not prototyped here per the single-best-candidate rule.

## 4. Streaming backpressure — already bounded; no change

The current `streamTrades` (689a4ad+) already awaits drain/close
whenever `res.write` returns false, per 1000-row batch. The
compression middleware composes: its patched `res.write` returns
the zlib stream's boolean and its patched `res.on('drain')` (which
`res.once` delegates to) attaches to the zlib stream.

Slow-client test on the fixture server (unfiltered
`/api/trades?limit=-1`, ~2M rows / ~320MB identity body; client
pauses after the first chunk for 8s; server RSS sampled externally
every 0.5s):

- Identity: RSS 114.9MB at start, **116.3MB flat for the entire
  pause** (client received only the 27-byte envelope prefix). On
  resume+abort, 83.6MB streamed through in 1s with RSS peaking at
  135MB transiently, then settling ~121MB. Server healthy after.
- Gzip: RSS **127.3MB perfectly flat** during the pause (10 bytes
  received); 13MB compressed streamed in 1s after resume, +4.6MB
  transient max. Fast-path gzip body hash == identity hash.

Growth is bounded per request (~one batch string, ~160KB, plus
socket/zlib buffers; observed transient few MB). **No prototype
needed.** Residuals judged not worth a change: the initial envelope
write and final `res.end` are unchecked but O(100 bytes); on abort
during a gzip drain-wait the drain listener wrapper sits on the
per-response zlib stream (discarded with the response), so nothing
accumulates across requests. Concurrent slow clients are bounded
by the 30/30s limiter and one batch each.

## Ranked table

| # | candidate | gain (fixture) | cost | risk | verdict |
|---|---|---|---|---|---|
| 1 | Batched handler-side counter maintenance (drop triggers) | insert -36% @10k, ~-50% @100k (439->282ms, 4642->2296ms medians); trigger overhead ~157-162ms/10k removed | 0 storage (6 triggers dropped); ~0 startup delta (alternating clean boots 16-22s both, index builds dominate) | Low-medium: counters hash-identical incl. deviant types; direct-SQL inserts stale until restart-rebuild (verified +777 exact) | **Prototyped** |
| 3 | Filtered deep-pagination seek via (hour, category/season) buckets | category=rare / season=2 @200k: 1.1-2.2s HTTP -> ~1ms seek (day granularity alone: 26-33ms) | ~0.4MB @2M; prod est. ~13MB/8yr-span (assumption-labelled); +meta/rebuild/handler keys | Medium: new persistent table + fingerprint migration; gate parity (bad_ts, beyond-end, canonical forms) must mirror legacy exactly | Assessed; build later, on top of #1 |
| 2 | Narrow seller cover + two-step mostExpensiveSale | groupsSell 66->11ms; mostExpensive 59->1.8ms when max unique (legacy fallback on max-tie) | lean index 0.63GB scaled (task-spec columns 1.00GB, no benefit); +build ~1.8s@2M; +1 index/insert | Medium: tie fallback load-bearing (inner winner differs in 50/616 typed fuzz cases); SQL-IS check exact, JS === fails BLOB prices | Excluded on budget (storage) |
| 4 | Drain-aware streaming prototype | none — already drain-aware | — | — | No change: RSS flat under paused identity+gzip clients |

## Prototype smoke (candidate 1, docker node:22, base 86481c4 vs proto)

- Parity, pre-insert, raw-body sha256 identical on all 13 shapes:
  large buyer fetch identity + gzip-decompressed (14,553,359 B),
  seller limit=20, small buyer fetch, wrapped, daily,
  tradestotal (season / season+rare / rare / minprice-cached),
  deep unfiltered page, deep rare page, nonexistent-buyer 500.
- Identical API-insert sequence on both servers: 250-row normal
  batch (readback 250 rows), whale-seller batch (wrapped-after
  byte-identical, mostExpensiveSale = the inserted 99999 row),
  deviant batch (~29 rows: TEXT/float/NULL/huge seasons incl. 1e19
  and 2^53+1, numeric/empty/non-ASCII categories, TEXT/NULL/float/
  negative/1e24 timestamps), boolean-season batch (500 + full
  rollback, count unchanged, zero rows readable — both), empty
  batch (200). Post-insert tradestotal bodies identical
  (season=2: 250,521; rare: 339,982; minprice: 1,960,111; ...).
- Counter/bucket/meta dumps after the sequence: **identical hash**
  base vs proto; independent expected-counts SQL matches both.
  Object lists differ only by the six dropped triggers (both for a
  migrated baseline DB and a clean-DB first start; clean-start
  counters identical to the baseline-built template).
- External insert + restart: see section 1 (stale while running,
  exact after restart).

Needs Unraid-scale validation: cron insert wall-time at prod batch
sizes (per-request batches are capped by express.json's 100kb limit,
so DB-level -36% dilutes end-to-end like round 2 observed; the
trigger share itself is per-row and should transfer); and an
operational check that nothing else writes trades.db directly
while the server runs — if it does, counter-backed endpoints
(tradestotal fast paths, deep-seek buckets) are stale for those
rows until the next restart, which is the one behavioral trade of
this prototype. Direct `/api/trades` listings are unaffected.

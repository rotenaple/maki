# Further optimization investigation (on top of 689a4ad)

Local only, no Unraid/push. Base verified: `689a4ad` exists in both this
worktree and `C:\Users\lumio\Documents\GitHub\maki`; branch
`investigate/js-further` created from it.

Evidence: synthetic fixture in docker `node:22`, 2M rows over 56 days
(~35.7k/day, matching Unraid daily density), hot party `war_dogs_iv`
(80,119 buyer rows / 57,595 seller rows in the 2025 wrapped window),
8,000-party pool, categories `c/u/r/ur/e/l`, seasons 12–19, mixed
int/float prices. A 6,410-row edge DB (quote/backslash/control-char/
unicode names, NULLs in every column, TEXT/REAL/BLOB seasons,
categories and timestamps, float edges) covers correctness cases.
DB copies ran on container-internal `/tmp`: the Windows bind-mount made
random table lookups ~100x slower (first EXP1 run on the mount,
superseded). **Timings are indicative only** (docker medians); plans,
dbstat sizes and result equality are reliable. Sizes scaled to 16.4M
rows as bytes/row x 8.2 from the 2M fixture.

## 1. Daily endpoint

Day used: 2025-04-15, 35,921 rows, 48 season×category groups.
Plan before: `SEARCH idx_trades_timestamp` + per-row table lookups +
temp B-trees for GROUP BY and both COUNT(DISTINCT).

| variant (median) | before | with narrow cover |
|---|---|---|
| full query | 118.74ms | 21.18ms |
| no DISTINCTs | 86.61ms | 7.17ms |
| COUNT(*) GROUP BY only | 86.87ms | 6.08ms |
| COUNT(*) whole day (index only) | 0.37ms | 0.36ms |
| DISTINCT buyer only / seller only | 91.45 / 90.86ms | — |

Breakdown: table lookups dominate the current query (~82% of fixture
time); on an index-only basis the scan+GROUP BY is ~6–7ms and the two
per-group DISTINCTs add ~14ms (full 21.18 vs no-DISTINCT 7.17).

Narrow cover `(timestamp, season, category, price, buyer, seller)`:
plan becomes `SEARCH USING COVERING INDEX`, result sha256 identical,
44.9 bytes/row = 89.9MB at 2M -> **0.74GB at 16.4M**, build 1.2s at 2M.
A narrower `(timestamp, season, category, price)` (20.7 B/row, 0.34GB
scaled) is ignored by the full query (needs buyer/seller; 104.89ms) and
only speeds the no-DISTINCT variant.

Materialized daily aggregates: `(day, season, category, count, sum,
gifts)` is trivial (2,688 rows / 78KB at 2M, ~5MB at prod day counts)
but DISTINCT buyer/seller counts cannot be trigger counters. The
dedup-table form measured 1,793,607 buyer rows (47.2MB) + 1,812,753
seller rows (47.7MB) at 2M — ~90% of trade rows on this fixture,
~0.78GB scaled combined — and answers one day in 0.99ms. Build was
6.8s per side at 2M. It also needs sentinel encoding for NULL
season/category groups (NULLs are distinct in a SQLite unique index,
so `INSERT OR IGNORE` dedup would miscount them) and two dedup inserts
per trade forever. **Reject both forms:** even taking the fixture
saving at face value, this spends 0.74–0.78GB (plus insert/startup
cost) to shave a ~30ms endpoint limited to 2 requests/day/IP.

## 2. Wrapped seller side

Seller rows in window: 57,595 (buyer side already has `buyer_cover`).

| query (median) | baseline | narrow seller cover | full seller cover |
|---|---|---|---|
| groupsSell (GROUP BY cat,season) | 141.63ms | **9.80ms** | 11.32ms |
| earliestSell SELECT * LIMIT 1 | 0.01ms | 0.01ms | 0.01ms |
| mostExpensiveSale SELECT * | 121.50ms | **126.54ms (unchanged plan)** | 2.01ms |
| mostCategorySell (tie fallback) | 126.33ms | 5.56ms | 5.70ms |
| mostSeasonSell (tie fallback) | 130.72ms | 5.56ms | 7.43ms |
| groupsBuy (reference) | 17.34ms | 17.10ms | 16.95ms |
| mostExpensiveBuy (reference) | 2.75ms | 7.56ms* | 2.91ms |

*noise across phases. All results byte-equal to baseline.

Narrow `(seller COLLATE NOCASE, timestamp, category, season, price)`:
32.8 B/row = 65.6MB at 2M -> **0.54GB at 16.4M**, build 1.5s at 2M.
Full mirror of `buyer_cover`: 68.8 B/row -> **1.13GB at 16.4M**
(confirming the earlier ~1.1GB estimate), build 2.1s at 2M.

Key finding: for `SELECT * ... ORDER BY price DESC LIMIT 1` the planner
does **not** use the narrow index (it needs buyer/card_id/card_name),
so mostExpensiveSale is unchanged. A two-step form — cover-cols inner
`ORDER BY price DESC LIMIT 1` (1.80ms) + `SELECT * WHERE rowid=?`
(0.01ms) = 1.82ms — would fix that, **but a tie probe proves the inner
winner differs from the legacy winner** when max-price rows share a
timestamp (narrow index orders same-timestamp rows by category first;
small-DB probe: legacy rid=1 `l`, inner rid=3 `c`). It would need a
LIMIT-2 price-tie check with fallback to the legacy query — real
complexity, and tied-at-max is plausible with integer prices.

Active seller queries (groups+earliest+mostExpensive) sum:
263.14ms baseline -> 136.35ms narrow-only -> 13.35ms full
(≈11.6ms narrow+two-step, tie caveat aside). At Unraid scale the
index-only narrow form plausibly saves ~10–20ms of the 57–75ms wrapped
total. **Not prototyped:** +0.54GB storage, startup build and insert
index cost on the budget branch, for a 5/min/IP endpoint. Ranked #2.

## 3. Large-fetch serialization (at 689a4ad)

Hot buyer fetch, 80,119 rows / 12,771,907-byte body, medians:

| component / method | ms |
|---|---|
| raw `stmt.iterate` only | 36.3 |
| + row-object build | 42.6 |
| + batch-1000 `JSON.stringify` (current) | 80.7 |
| + writes to in-process sink | ~80 (no measurable add) |
| per-row `JSON.stringify(obj)` | 111.3 |
| batch 100 / 5000 / 20000 | 87.4 / 86.3 / 89.9 |
| manual, `JSON.stringify` per string field | 185.7 |
| manual, regex fast-path escaper | 194.8 |
| manual, replace-map escaper | 202.0 |
| non-raw object iterate + batch | 118.0 |
| `stmt.all()` + whole stringify | 215.6 |

Split of the current path: cursor iteration ~45%, batch stringify
~47%, object build ~7%, writes ~0% (sink; socket/compression overlap
is separate). All manual variants are **byte-identical** (sha256 equal
on main and on the edge DB: quotes, backslashes, \u0001/\u001f/\u007f,
newlines/tabs, emoji/unicode, NULLs, 1e21 / 0.30000000000000004 /
2.675 floats, TEXT card_id/season) but 2.3–2.5x slower — V8's batched
`JSON.stringify` is already the cheap escaper. No cheaper
byte-identical approach found; batch size 1000 is fine. **No change.**

## 4. Startup populate (`rebuildMaterialized`)

Current statements at 2M (indexes present), medians, total **2666ms**:
season 411ms (`idx_season` covering scan), category 399ms
(`idx_category`), season_category 1210ms (**full table scan**),
buckets 230ms (`idx_timestamp` covering scan), meta 399ms (six scalar
subquery scans: COUNT(*) 11ms, season 61, category 49, season+cat 147
table scan, numeric-ts 51, bad-ts 67).

Variant A — one `GROUP BY s, c, day, bad` scan into a temp table
(table scan + temp B-tree; 2,688 groups at 2M), then derive all
counters/buckets/meta from the temp groups: temp build 1288ms,
derivations ~0ms, total **1289ms (-52%)**.
Variant B — `GROUP BY s, c, ts-kind` temp + separate bucket insert via
the timestamp index: 1099 + 230 = 1332ms (-50%). Folding the day
bucket into the single scan (A) beats a dedicated timestamp-index
bucket scan (B).

Equivalence: `trade_counts`/`trade_day_buckets`/`trade_meta` dumps
sha256-identical current vs A vs B on (a) main fixture, (b) edge DB
(meta cnt 6410, season 3230, category 5555, season_cat 2455, bucket
3880, bad_ts 1260), (c) a typeless-schema DB (REAL 5.0/-3.0 seasons,
integer and BLOB categories, TEXT and REAL timestamps, 1e19 season,
negative timestamp), and (d) empty trades (all-zero meta).

End-to-end first-start (fresh 2M copies, no pre-existing indexes),
3 alternating boot pairs to health: proto faster in all 3 pairs
(-1228 / -1512 / -1011ms; medians 12525 -> 11514ms), consistent with
the isolated 1377ms rebuild saving at 2M. Warm restart path is
unchanged (fingerprint consistent -> rebuild not called).

Estimated Unraid effect (assumption-labelled): if rebuild scales
linearly, ~22s -> ~11s at 16.4M, i.e. ~11s off the ~62s first start,
and ~52% off any future rebuild (DB swap, external DELETE, upgrade).
Zero storage (temp table dropped), zero insert cost. Temp-group count
is bounded by distinct (season × category × day × bad-flag); on real
data those dimensions are small and correlated, but a pathological
uncorrelated DB would make the temp table large — the counter tables
in the current code would be comparably large in that case.

## 5. Insert overhead

10k-row batches, direct transaction (= the `/api/insert` handler's
inner loop). Interleaved measurements (preferred over sequential
template runs, which showed layout/cache confounds):

- Triggers toggled ABAB on one current-schema copy: ON median 433ms
  vs OFF 277ms -> **triggers +156ms/10k (+56% over OFF)**.
- Templates interleaved: baseline 7 indexes 272ms vs 9 indexes 378ms
  -> **extra indexes (buyer_cover + card_timestamp) +106ms/10k**.
- Combined warm direct insert ≈ 270 + 106 + 156 ≈ 530ms/10k for the
  branch vs ~270ms upstream baseline (measured current warm batches
  500–581ms across runs): roughly 1.5–2x, triggers the larger share,
  then the two extra indexes. The trigger cost is mostly the four
  counter/bucket upserts themselves (small hot tables) plus meta
  updates; merging the six triggers into one would not remove those
  statements, so no safe micro-candidate was found.

API path observation: a 1,000-trade payload (153,769 bytes on this
fixture) returns **413** on both branch and upstream
(`express.json()` default 100kb limit — pre-existing; the cron sender
chunks at 1,000). Measured with 250-row chunks x40 = 10k trades:
current 1630ms vs upstream 1864ms, single run each — HTTP/JSON/fetch
overhead dominates at that chunk size and obscures the DB split, so
the interleaved direct-transaction numbers above are the attribution
to use. Nothing here is user-facing latency (cron batches).

## Ranked proposals

| # | candidate | expected gain | storage / CPU cost | risk | verdict |
|---|---|---|---|---|---|
| 1 | Single-pass `rebuildMaterialized` (temp GROUP BY s,c,day,bad) | rebuild -52% at 2M (2666->1289ms); est. ~8–11s off 62s first start at 16.4M; warm restart unchanged | 0 storage; 0 insert CPU; less startup CPU | Low: dumps identical on main/edge/typeless/empty; guards mirror old SQL expression-for-expression | **Prototyped** |
| 2 | Narrow seller cover `(seller, timestamp, category, season, price)` | groupsSell -93% fixture; active seller sum -48% index-only (mostExpensiveSale unchanged by planner); est. -10–20ms of 57–75ms wrapped | +0.54GB at 16.4M; +startup build; +1 index per insert | Low index-only; medium with two-step mostExpensive (tie-break differs — needs LIMIT-2 tie fallback) | Not prototyped (budget) |
| 3 | Narrow daily cover `(timestamp, season, category, price, buyer, seller)` | daily -82% fixture (118.7->21.2ms at 35.9k rows); est. 30–36 -> ~10–20ms | +0.74GB at 16.4M; +1 index per insert | Low (sha-identical) | Not prototyped (0.74GB for a 2/day/IP endpoint) |
| 4 | Materialized daily agg + buyer/seller dedup tables | daily ~1ms fixture | ~0.78GB scaled (fixture distinct ratio) + 2 dedup inserts/trade + rebuild | High: NULL-group PK semantics/sentinels, trigger maintenance | Reject |
| 5 | Manual per-field escaping in streaming trades | none — 2.3–2.5x slower, byte-identical | 0 | Medium (exotic-type fallbacks) for negative gain | Reject |
| 6 | Insert-path trigger consolidation | unproven, expected small (upserts remain) | 0 | Medium (fingerprint semantics) | Reject / no candidate |

## Prototype (candidate 1 only)

`app.js`: `rebuildMaterialized()` now does one temp-table GROUP BY
scan and derives counts/buckets/meta from it (`DROP TABLE IF EXISTS
temp._rebuild_grp` first and `DROP TABLE temp._rebuild_grp` last, so
a previously interrupted rebuild cannot wedge the next). No new
persistent tables/indexes/triggers, no env flags. Warm-restart
fingerprint path untouched.

Smoke (docker node:22, base 689a4ad copy vs proto, fresh main/edge/
empty DB copies): all PASS, zero failures —

- first-start materialized dumps identical on main (meta all
  2,000,000), edge (meta above) and empty (all-zero meta);
  `sqlite_master` object lists identical (21 objects);
- HTTP body sha256 identical: large `/api/trades?buyer=...&limit=-1`
  (12,771,907 bytes main / 952,828 edge), same fetch gzip-decompressed
  (content-encoding gzip both), small buyer/seller fetches, wrapped,
  daily, tradestotal season / season+category / minprice (counts;
  volatile `update` field excluded), deep page
  (`limit=50&page=5000`), nonexistent-buyer 500 body;
- warm restart boots fine both; proto API insert of 250 trades ->
  `tradestotal?category=common` +250 exactly and readable via
  `/api/trades?buyer=smoke_buyer_x` (250 rows).

Needs Unraid-scale validation: actual first-start delta on the 16.4M
DB (rebuild runs only when the fingerprint is inconsistent), and the
real distinct (season × category × day) group count underlying the
temp table. Percentages here are local fixture measurements.

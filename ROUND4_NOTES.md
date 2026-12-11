# Round 4 investigation: JS budget branch (on top of 9ca0f65)

Local only, no Unraid/push. Base verified: `9ca0f65` reachable; branch
`investigate/js-round4` created from it in a worktree.

Evidence: synthetic fixtures in docker `node:22`, DB copies on
container-local disk. Main fixture: 2M rows over 56 days (~35.7k/day),
hot party `war_dogs_iv`, categories `c/u/r/ur/e/l` weighted
(rare = 340,359 rows), seasons 1-8 (season 2 = 251,014 rows), mixed
int/float prices, prod-like typed schema. Plus a 140k tie-heavy DB
(35,163 rows at one timestamp, hour-boundary clusters), a 60.4k
typeless DB with TEXT/BLOB/NULL timestamps, an 80.1k DB with ~20%
negative timestamps, and an empty DB. **Timings are indicative only**
(docker medians/runs on container-local disk); plans, dbstat sizes,
hash parity and counter dumps are reliable.

## 1. Filtered deep seek via hour buckets — PROTOTYPED

New table `trade_hour_buckets(hour, kind, key, cnt)` with
`PRIMARY KEY(hour, kind, key)`, kinds `category`/`season`, derived with
the same CASE guards as `trade_counts` (valid integer season, TEXT
category lowercased, numeric timestamp; hour = `CAST(ts/3600 AS
INTEGER)`). Maintained exactly like the round-3 counters:

- `/api/insert`: the batched `stmtBatchGroups` rowid-range GROUP BY
  gains the hour dimension (selected as TEXT like day/season);
  `applyBatchCounters` applies one upsert per distinct
  (hour, category) / (hour, season) key in the same transaction.
- `rebuildMaterialized()`: the single-pass temp GROUP BY gains the
  hour dimension; both hour marginals derive from the temp groups.
- `trade_meta` gains `hour_category_cnt`/`hour_season_cnt`, maintained
  by the batch delta, reset by rebuild, and checked by the startup
  fingerprint against `SUM(cnt)` per kind. Pre-existing DBs get the
  columns by ALTER with a `-1` sentinel default (no real sum can
  match -1), so the first boot after upgrade always rebuilds once --
  even if the process died between the ALTER and the rebuild, where
  an empty hour table summing to 0 would otherwise pass.

Seek (DESC; ASC symmetric, see section 3): stream the per-kind bucket
rows in hour order (the PK index already provides that order),
accumulating in JS until `before + cnt > offset` -- the boundary
hour -- then the boundary row within (filter, hour) with
`ORDER BY timestamp DESC, rowid DESC` (ASC forms mirrored), then the
page with the parse()-bounded filter forms (`+category COLLATE
NOCASE = ?` / `+season = ?`) plus `(timestamp, rowid) <= boundary`,
`ORDER BY TIMESTAMP DESC`. Plans: bucket `SCAN ... USING INDEX
sqlite_autoindex_trade_hour_buckets_1`, boundary and main both
`SEARCH USING INDEX idx_trades_timestamp` -- identical steering and
tie order to parse() (timestamp-index scan; rowid DESC/ASC within a
timestamp).

Two measured deviations from the day-seek shape, both forced by scale:

- **Streaming accumulation instead of a SQL window.** The day seek's
  `SUM() OVER` is fine over <=2,922 day rows, but a per-key hour
  series reaches ~70k rows at an 8-year span and a window must visit
  every one: on a synthetic 490,896-row bucket table the window seek
  cost a flat ~38.6ms at any offset, while the early-stop stream
  cost 0.08ms at offset 10k, 0.61ms at 100k, 1.09ms at 200k and
  15.1ms at 2.7M (96% through the key). An added `(kind,key,hour)`
  index improved the stream only ~1.5x (0.04/0.37/0.75/9.9ms) for
  +12.4MB at that scale, so it is **not** included.
- **Threshold 5000, not 100000.** Parse() SQL medians at 2M rows:
  category=rare offset 100/1000/5000/10000/100000/200000 =
  0.6/13/46/65/724/1386ms; season=2 at 1000/5000/10000/100000/200000
  = 10/46/99/957/2022ms.
  The seek is ~1-2ms at every offset (HTTP end-to-end 3-12ms), so
  the crossover where parse() exceeds ~50ms is offset ~5000.

Gates mirror the existing seek, narrowed further where the hour
buckets' semantics require it. Anything failing a gate returns null
and parse() runs byte-identically (including its errors):

- `timestampsClean()` (filtered only): fresh meta read requiring
  bad_ts = 0 **and** no NULL timestamps
  (`cnt - bucket_cnt - bad_ts_cnt = 0`). NULL-timestamp rows are
  absent from the buckets but sort after numerics in DESC (before
  them in ASC), so a page crossing the numeric tail into NULL rows
  would return only its numeric prefix -- the unfiltered seek has
  exactly this pre-existing truncation (section 4); the filtered
  seek must not replicate it. Reading meta fresh (instead of the
  startup snapshot the unfiltered seek uses) means a deviant API
  batch of TEXT/NULL timestamps disables the seek immediately.
- Exactly one valid filter parameter: `category=<value normalizing
  (lowercase, spaces->'-') to common/uncommon/rare/ultra-rare/epic/
  legendary>` (fastCount normalization; code = 'ur' or first letter)
  or `season=<string whose Number() is an integer>` (parse()'s bind;
  `02`, `2.0`, ` 2 `, `+2`, `2e0` therefore seek and match, keys via
  `String(Number(...))`; unsafe magnitudes miss the bucket lookup
  and fall back). Filter and sort values must be strings --
  repeated-parameter arrays keep parse()'s existing 500s (verified).
- Shared canonical paging from the existing seek (TIMESTAMP sort
  only, `/^\d+$/` limit/page/offset, limit >= 1, offset from
  page*limit or the offset parameter), offset >= 5000.
- Boundary hour < 0 falls back (truncating CAST hour does not
  partition negative timestamps into the scanned range); ASC also
  falls back for hour 0, whose negative segment sorts first in ASC
  but outside the [0,3600) boundary range. (DESC hour 0 stays
  exact: the positive segment sorts first and a within-offset past
  it finds no boundary row and falls back.)

Headline fixture times (HTTP, first run per server; SQL medians in
the threshold table above):

| request (limit=50) | base (9ca0f65) | proto |
|---|---|---|
| category=rare offset=200000 | 1987ms | 7.7ms |
| season=2 offset=200000 | 2153ms | 11.5ms |
| category=rare offset=100000 | 853ms | 6.3ms |
| category=rare offset=10000 | 65ms | 4.7ms |
| category=rare last-50 page | 2225ms | 8.4ms |
| category=rare offset=4999 | 66ms | 62ms (parse, below gate) |
| category=rare at/beyond total | 2165-2397ms | 3093-3635ms (parse fallback, section 4) |

## 2. Costs

Storage (dbstat, heap + PK autoindex):

| scale | rows | bytes |
|---|---|---|
| 2M fixture (56 days, all key combos per hour) | 18,816 | 856,064 (45.5 B/row) |
| 16.4M rows, same 56-day span | 18,816 (per-hour keys already saturated) | ~0.86MB |
| 16.4M rows, 8-year span, 6 categories + 1 season/hour (synthetic table, measured) | 490,896 | 24,174,592 (49.2 B/row) |
| 8-year worst case, 6 categories + all 8 seasons every hour | 981,792 | ~45-48MB (extrapolated at 45.5-49.2 B/row; labelled assumption) |

Rebuild/populate delta at 2M rows: temp-group build 1116ms (old
shape) -> 1265ms (with hour), direct hour populate would be 1748ms
(two scans) so the single-pass derivation is the right form.
Alternating indexed-DB boots with meta deleted (3 reps each):
proto median 1774ms vs base 1575ms (**+~200ms**, ~+13% of rebuild).
Clean first-start (no indexes) totals overlap completely
(proto 9626/13283/14163ms, base 9524/12747/14644ms; index builds
dominate the variance), so no reliable clean-start delta beyond the
isolated rebuild delta. Warm restart (fingerprint incl. the two new
sums): proto 121-125ms vs base 119-122ms over 3 alternating reps --
negligible.

Insert delta (direct transaction, alternating reps with rollback,
10k rows; maintenance = group SELECT + upserts + meta delta):

| batch shape | base maint. | proto maint. | total tx base -> proto |
|---|---|---|---|
| timestamps within 1 hour (cron-like chunk) | 4.2ms | 5.0ms | 299ms -> 314ms medians (insert loop itself 295-309ms) |
| timestamps spread over 7 days | 5.1ms | 21.7ms | 341ms -> 348ms |

The 7-day spread is the worst realistic case (168 hours x up to 14
hour keys, ~8k GROUP BY rows); even there the delta is +17ms
per 10k against a 341ms insert loop dominated by the 9 indexes.
Cron chunks (1000 rows, minutes-to-hours span) sit near the 1-hour
row: ~+0.1ms per 1000 rows.

## 3. ASC deep pages — measured, and prototyped (trivially symmetric)

Base parse() ASC costs mirror DESC (SQL medians at 2M: rare ASC
100k/200k = 880/1498ms; season ASC = 941/2020ms), while unfiltered
ASC/DESC plain OFFSET is already ~2-2.5ms at 200k (index-entry
skipping without table lookups), so no unfiltered ASC seek is
warranted. The filtered ASC seek reuses the same buckets and clean
gate with the mirrored stream (hour ASC), boundary (`timestamp ASC,
rowid ASC`) and main (`>= boundary ORDER BY TIMESTAMP ASC`) forms.
HTTP: rare ASC offset=200000 1314ms -> 35ms (first, cold), season=2
ASC 1621ms -> 9.4ms; at-total ASC remains a parse fallback on both.
It is included because the symmetry held exactly in SQL simulation
(138/138 rowid-identical checks on the main fixture, 123/123 on the
tie DB, 126/126 on the negative-timestamp DB) and in HTTP parity --
with the one asymmetry found and guarded: ASC hour 0 (above).

## 4. Correctness

All comparisons are raw-body sha256 base (9ca0f65) vs proto on
identical DB copies, except tradestotal `update` strings and the
unbounded fetch noted below.

- Main fixture HTTP: 30 core shapes (deep filtered/unfiltered at
  10k-200k, page forms, last/at/beyond-total, `category=RARE`,
  `ultra rare`, `season=02/2.0`, `category=all/ALL`, limits 1/7/200,
  tradestotal x4) identical; 6 threshold shapes (4999/5000/1000)
  identical; 14 ASC shapes (incl. duplicate sort params -> identical
  500s, trailing-space sortorder -> parse's DESC default) identical;
  6 smoke shapes (large streamed buyer fetch 12.36MB identity,
  seller-20, wrapped, daily, nonexistent-buyer 500, small fetch)
  identical.
- Traps (35 shapes): identical status+body except
  `limit=-1&offset=20000` (320k rows): body length/sha differ by a
  few bytes run-to-run **including base-vs-base reruns**
  (52,742,268 -> 52,742,328 bytes) because convertTime() re-buckets
  "months ago" strings per row against wall-clock now; both servers
  take the identical parse() path there (gate rejects limit<1).
  Tradestotal bodies also differ across minute boundaries via the
  volatile `update` string (counts identical, verified by JSON).
  Trap set covered: category invalid/`r`/empty/trailing-space/
  leading-space (parse 500s and unfiltered fallthroughs preserved),
  season abc/2.5/all/empty/-1, two-filter and category=all+season,
  limit 50.0/0/-1, page abc/2.5, offset 20000.5/abc, sort price/
  bogus/asc-forms, unknown param, buyer/minprice extra filters,
  duplicated category/season/limit params (identical 500s).
- SQL rowid parity of the seek vs plain OFFSET (limit 50 plus
  1/7/200 variants; offsets at bucket boundaries ±1, ±limit,
  totals, beyond-end): main fixture DESC 138/138 and ASC 138/138;
  tie DB DESC 123/123 and ASC 123/123 (35k-row single-timestamp
  group, hour-boundary ±1s clusters); negative-timestamp DB
  DESC 126/126 and ASC 126/126. HTTP on those DBs: tie 18 shapes,
  negative 12, bad-timestamp typeless 9 (gate off: parse identical,
  incl. TEXT/BLOB/NULL timestamps), empty 7 -- all identical.
- Inserts, identical sequences on both servers:
  (a) 250-row normal + 24-row deviant batch (TEXT/float/NULL/huge
  seasons incl. 1e19 and 2^53+1, numeric/uppercase/non-ASCII/empty
  categories, TEXT/float/NULL/negative/1e24 timestamps,
  hour-boundary timestamps) + boolean-season batch (500 + rollback
  both) + 12,000-row season=5/rare bulk in 250-row chunks.
  Post-insert counts identical (rare 352,416; season2 251,061;
  season5 261,906) and all deep pages identical. On this DB the
  proto filtered seek is disabled by design after the deviant
  batch (fresh clean gate: bad/NULL timestamps present), so those
  pages are parse fallbacks on both (1.4-2.2s).
  (b) Clean scenario (250 + 12,000 rows only): counts identical
  (rare 352,401; season5 261,904), deep pages identical with the
  proto seek active (5-12ms vs base 0.9-2.9s), including near-end
  pages whose rows are the bulk-inserted old-hour rows.
  Final dumps after (a) and after (b)+deviant, in both scenarios
  ending with a deviant batch applied via the API with **no**
  intervening restart: trade_counts hash identical base-vs-proto
  (`c3cabd89fd0f40af`, 74 rows), trade_day_buckets hash identical
  (`d28b74fcfaf3de0f`), meta common fields identical, and
  trade_hour_buckets hash equals an independent direct-derivation
  SQL dump (`cab4e1a382896e42`, 18,828 rows; hour sums
  category 2,013,049 / season 2,013,048 = numeric-timestamp rows
  split by kind). Both the batch-maintenance and rebuild paths
  produce the identical hour table.
- External (direct-SQL) inserts while running, 777 recent
  rare/season=2 rows on identical copies: tradestotal stale on
  both servers until restart (counts unchanged, the documented
  round-3 trade). On the clean DB the proto deep filtered pages
  are likewise stale while running (pre-insert page sha) where
  base's parse() pages already reflect the rows -- the filtered
  seek joins tradestotal/day-seek in the counter-backed class:
  **stale for direct-SQL writes until restart, then exact**.
  After restart both rebuild (proto boot 1596ms, base 1394ms on
  the 2.01M DB), counts exact (+777: rare 353,178, season2
  251,823), all pages identical again, proto seek fast.

Residuals / rejected extensions:

- At/beyond-total filtered pages still fall through to parse()'s
  full timestamp scan (2.2-3.6s at 2M rows) because a null bucket
  seek falls back, mirroring the existing seek. Returning `[]`
  directly under the clean gate would fix that hole but would
  widen the external-insert stale window (a beyond-stale-total
  page would wrongly empty instead of falling back to fresh
  parse rows), so it is **not** included.
- Pre-existing base behavior found, not changed: the unfiltered
  day seek has the NULL-tail truncation described above (verified
  on the deviant DB: seek returns 10 rows where parse() returns
  11, the NULL-timestamp row dropped). It is untouched here to
  preserve byte-equality with 9ca0f65 on that edge; the filtered
  seek's clean gate avoids replicating it. A fix (clean gate for
  the unfiltered seek too) is a separate parity-breaking call.
- Negative-timestamp hours fall back to parse() (DESC hour<0,
  ASC hour<=0); prod timestamps are positive, and the fallback is
  exact, only slow, on such DBs.

## Ranked verdict

| # | candidate | gain (fixture) | cost | risk | verdict |
|---|---|---|---|---|---|
| 1 | Filtered deep seek via hour buckets (DESC + symmetric ASC), streaming cumulative, threshold 5000 | rare/season2 @200k: 1.4-2.0s SQL / 2.0-2.2s HTTP -> ~1-2ms SQL / 4-12ms HTTP; @10k: 65-99ms -> ~5ms; ASC same shape | 0.86MB @2M; ~24MB at 16.4M/8yr realistic (synthetic measured), ~48MB worst-case labelled; rebuild +~200ms @2M; insert maint. +0.8ms/10k (1h span) to +17ms/10k (7d span); warm boot +~2ms | Medium: new persistent table + meta migration (sentinel-forced one-time rebuild); gate parity proven across traps/ties/negatives/bad-ts/empty; direct-SQL writes stale until restart (same accepted class as counters) | **Prototyped** |
| 2 | Beyond-total short-circuit (`[]` on null bucket under clean gate) | at/beyond-total pages 2-3.6s -> ~1ms | 0 | Widens external-insert stale window to wrongly-empty pages | Rejected (fallback kept, mirrors existing seek) |
| 3 | Window-SQL bucket seek (existing day-seek form) | same seek result | 0 extra | Flat ~39ms scan at 8-year span vs streaming 0.08-15ms | Rejected in favour of streaming (measured on synthetic 491k-row table) |
| 4 | `(kind,key,hour)` index on hour buckets | streaming seek ~1.5x faster at 8yr span | +12.4MB @491k rows, +upsert maintenance | Low | Not included (gain too small vs storage) |
| 5 | Unfiltered seek NULL-tail fix | exactness on NULL-timestamp DBs only | 0 | Changes byte output vs 9ca0f65 on that edge (base truncates) | Separate call; documented, untouched |

Needs Unraid-scale validation: actual hour-bucket row count at prod
span (distinct categories/seasons per hour on real data decides
between ~24MB and the ~48MB bound), rebuild delta at 16.4M rows
(~+13% linear estimate), and confirmation that nothing writes
trades.db directly while the server runs -- if it does, filtered
deep pages join tradestotal as stale-until-restart for those rows
(verified exact after restart). API-inserted rows are maintained
in-transaction and immediate, including deviant batches.

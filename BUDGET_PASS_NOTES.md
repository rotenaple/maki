# Budget pass notes (on top of c3d7ea6)

Local evidence: synthetic fixture, 1.2M rows, hot buyer/seller `war_dogs_iv`
(60k buyer rows / 40k seller rows, all inside the 2025 wrapped window),
prod-like schema column order, Node v22.14.0 (repo better-sqlite3 12.6.2
does not support Node 26). Baseline = unmodified c3d7ea6 app.js run
side-by-side with each prototype change. Unraid reference numbers are from
backport4 (16.4M rows, hot buyer 583,987 rows / 90MB).

## Candidate investigation

### 1. Large identity fetch — IMPLEMENTED (streaming)
Component breakdown on the fixture (60k rows, 9.6MB):
`stmt.all()` ~131ms, whole-envelope `JSON.stringify` ~54ms, count query <1ms.
Alternatives measured in-process:
- iterate + per-row stringify + join: ~120ms
- iterate + batch-of-1000 stringify (row objects): ~102ms
- iterate raw arrays + object-build + batch stringify: ~77ms
- SQLite `json_group_array(json_object(...))`: ~57ms but **not byte-equal**:
  SQLite renders REAL `0.0` as `0.0`, JS renders `0` (and %!.15g float
  formatting can differ from JS shortest-round-trip for >15-digit values).
  Rejected for wire-format safety.
- manual per-row template strings: ~140-173ms. Rejected.

Implemented: for results with >5000 matching rows and no small explicit
limit (limit absent/<0/>5000), `/api/trades` streams: iterate batches of
1000, `JSON.stringify` each batch (same encoder/key order as `res.json`),
write envelope pieces with drain/close backpressure. Raw-array iteration
is used only after a runtime `stmt.columns()` check confirms the expected
`SELECT *` column order; otherwise plain row objects are iterated.
End-to-end local medians: identity 256->102ms, gzip 252->113ms,
seller-large 156->71ms. The compression middleware composes: its patched
`res.write`/`res.on('drain')` proxy to the zlib stream, verified gzip
hash-equal. Trade-offs: streamed responses are chunked with no
Content-Length/ETag (unknowable before production); errors before the
first write still return the legacy 500 JSON, errors mid-stream destroy
the socket (truncated body) instead.

Discovered upstream bug, preserved deliberately: for filtered queries the
legacy `tot` reads `.count` off a `SELECT *` first row (parse called
without method='count'), so it is `undefined`, `res.json` drops the
`count` key, and the body has no count field. The streamed envelope
reproduces this byte-for-byte (gate uses a separate proper COUNT only to
decide streaming). Same for the related legacy behaviors verified equal:
no-matching-buyer returns 500, zero-nation wrapped hangs (handler returns
without sending). Fixing any of these is a separate compatibility call.

### 2. Wrapped (~74ms Unraid) — IMPLEMENTED (single GROUP BY per side)
The handler ran 10 queries: per side COUNT, earliest, most-expensive,
top-category, top-season. Fixture per-query medians (60k buy / 40k sell):
buy side 1.8+0+3.4+10.7+6.4ms, sell side 0.8+0+13.2+13.7+8.9ms — the seller
side pays table lookups (no seller cover index). Options:
- One JS cursor scan per side computing everything: 57+48ms — slower than
  the 10 SQL queries (~59ms total). Rejected.
- `idx_trades_seller_cover` probe: build 3.5s/84MB at 1.2M rows
  (~1.1GB at 16.4M), sell queries roughly halve. Rejected on budget
  storage/startup/insert-cost grounds, consistent with c3d7ea6.
- Materialized per-party window counters via triggers: would need the
  hardcoded 2025 window baked into triggers plus fingerprint extensions;
  most-expensive still needs a scan. More machinery than the win.

Implemented: one `GROUP BY category, season` scan per side (10.3ms buy,
11.7ms sell locally) replaces COUNT+category+season (18.9ms / 23.4ms);
total/top-category/top-season derived in JS; earliest and most-expensive
queries unchanged. Tie probe showed SQLite's `ORDER BY count DESC LIMIT 1`
picks the *last* group on ties (derived first-max would mismatch), so a
tied top (category or season, per side) falls back to the original
dedicated queries — unique-max derivation is exact, ties are exact by
construction. Local wrapped median: ~71-79ms -> ~40-45ms.

### 3. Daily (~36ms Unraid) — investigated, no change
`COUNT(DISTINCT buyer/seller)` cannot be answered from day buckets, and a
day x season x category counter table would still leave a DISTINCT scan.
Locally (2,216 rows/day): full query 0.9ms vs 0.7ms without DISTINCTs —
the timestamp-index day scan itself dominates. With the 2/day/IP limiter
this is low-traffic; 30-50ms at Unraid scale is acceptable. No change.

### 4. Uncovered tradestotal combos — IMPLEMENTED (meta-versioned cache)
First-hit cost is unchanged (same COUNT SQL); repeats are served from an
in-memory Map (bounded 128, clear-all like stmtCache) keyed by SQL+binds
+ `trade_meta.cnt`. The insert triggers bump `cnt` on every INSERT from
any connection, so the entry invalidates on the next request after any
insert (verified via /api/insert and via a separate direct connection).
External UPDATE/DELETE do not move `cnt` — the same documented limitation
class as the existing trade_counts fingerprint, noted in code. Local:
season+minprice first ~107-149ms (same as baseline), repeats 82ms -> 1ms.

### 5. Clean-DB behavior
No new tables/indexes/triggers: DB object list after first start is
identical to baseline (9 indexes, trade_counts/buckets/meta, 6 triggers).
Clean first-start to health at 1.2M rows: alternating A/B runs
10.0-10.6s both variants (cold-cache runs 15.9-21.5s both variants);
warm restart ~0.34-0.48s both. Bulk insert parity: 50k-row transaction
2.86s (baseline-built DB) vs 3.07s (proto-built DB) — same triggers/indexes.

## Parity verification (local)
- Fixture shapes (large identity/gzip, seller-large, wrapped, daily,
  trades limit=20, deep paginated): raw-body sha256 identical
  baseline vs proto; tradestotal differs only in the volatile relative
  `update` minutes string (counts identical).
- Edge DB (6,200 rows: quotes/backslashes/newlines/control chars/unicode,
  NULLs in every column, float edges 1e21/0.30000000000000004/2.675,
  TEXT seasons): large identity and gzip (decompressed) hashes identical;
  unfiltered large identical; wrapped with NULL category/season groups
  identical; wrapped top-tie fixture identical (fallback path);
  nonexistent-buyer 500 identical; zero-nation wrapped hangs on both.
- Insert readback: API insert and external-connection insert both bust
  the tradestotal cache and are immediately visible to tradestotal,
  wrapped (incl. new most-expensive row), and /api/trades. Client abort
  mid-stream leaves the server healthy.

## Risks / needs Unraid-scale validation
- Percentages above are local (hot-buyer scoped shapes transfer best;
  absolute ms for full scans scale with the 16.4M-row DB). Expect the
  large-fetch win to hold proportionally (all()+stringify share grows
  with row count) but confirm on Unraid, including RSS during the 90MB
  fetch (streaming should keep heap near one 1000-row batch per request;
  concurrent large fetches are still bounded by the 30/30s limiter).
- Header delta to confirm acceptable with real clients/proxies:
  large streamed responses lose Content-Length and ETag (chunked).
  Gzip responses already had neither locally.
- Windows/loopback timing may differ from Linux/Unraid socket behavior;
  drain handling was verified functionally (identity+gzip+abort), not
  for slow WAN clients. A slow client now applies backpressure to DB
  iteration instead of buffering the whole result in memory — intended,
  but watch for long-held rate-limit slots under abusive slow reads.
- Wrapped derived category grouping assumes canonical lowercase category
  codes (as produced by the dataset and SQLite binary grouping); mixed
  case variants of the same code are not present in practice.

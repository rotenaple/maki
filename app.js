import Database from 'better-sqlite3'
import express from 'express'
import { join } from 'path'
import { parse } from './util/parse.js'
import { fileURLToPath } from 'url'
import { dirname } from 'path'
import { convertTime } from './util/convertTime.js'
import { rateLimit } from 'express-rate-limit'
import compression from 'compression'
import helmet from 'helmet'
import cors from 'cors'
import { logger } from './util/logger.js'
import 'dotenv/config.js'
import { minutes } from './util/timeSinceUpdate.js'
import { statSync } from 'fs'

const port = process.env.PORT || 3000

const db = new Database('trades.db')
db.pragma('journal_mode = WAL')
db.pragma('synchronous = NORMAL')
// Optional cache tuning for hosts serving the full database from disk;
// unset keeps SQLite's small defaults.
const cacheKb = parseInt(process.env.DB_CACHE_KB, 10)
if (Number.isFinite(cacheKb) && cacheKb > 0) {
  db.pragma(`cache_size = -${cacheKb}`)
}
const mmapBytes = parseInt(process.env.DB_MMAP_BYTES, 10)
if (Number.isFinite(mmapBytes) && mmapBytes > 0) {
  db.pragma(`mmap_size = ${mmapBytes}`)
}

db.exec(`
  CREATE INDEX IF NOT EXISTS idx_trades_buyer ON trades (buyer COLLATE NOCASE, timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_seller ON trades (seller COLLATE NOCASE, timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_timestamp ON trades (timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_card_id ON trades (card_id);
  CREATE INDEX IF NOT EXISTS idx_trades_category ON trades (category COLLATE NOCASE);
  CREATE INDEX IF NOT EXISTS idx_trades_season ON trades (season);
  CREATE INDEX IF NOT EXISTS idx_trades_price ON trades (price);
  CREATE INDEX IF NOT EXISTS idx_trades_card_timestamp ON trades (card_id, timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_buyer_cover ON trades (buyer COLLATE NOCASE, timestamp DESC, seller, card_id, category, price, season, card_name);
`)

// Only two indexes beyond the baseline set, each the sole server of a
// hot shape (measured by drop-one attribution on a 2M-row fixture):
// card_timestamp for cardid+season+sincetime polls, and the buyer
// cover for wrapped/buyer-fetch index-only scans. The timestamp
// cover and category/season/price composites served no shape once
// the materialized counters exist, so they are deliberately omitted
// to keep storage/insert/startup costs near upstream.

const stmts = {
  newestRecord: db.prepare('SELECT * FROM records ORDER BY last_updated DESC LIMIT 1'),
  latestTimestamp: db.prepare('SELECT timestamp FROM trades ORDER BY timestamp DESC LIMIT 1'),
  totalRows: db.prepare('SELECT COUNT(*) AS count FROM trades'),
  insertTrade: db.prepare(`
    INSERT INTO trades (buyer, seller, card_id, category, price, season, timestamp, card_name)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
  `),
  insertRecord: db.prepare('INSERT INTO records (records, last_updated) VALUES (?, ?)'),
  // One GROUP BY category,season scan per side replaces the separate
  // COUNT / category / season scans (three full party scans per side);
  // the handler derives total + top category + top season from the
  // <=24 groups and only falls back to the dedicated top queries
  // below when the derived top is tied (see trades-wrapped handler).
  wrappedGroupsBuy: db.prepare(
    `SELECT category, season, COUNT(*) as count FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY category, season`
  ),
  wrappedGroupsSell: db.prepare(
    `SELECT category, season, COUNT(*) as count FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY category, season`
  ),
  wrappedEarliestBuy: db.prepare(
    `SELECT * FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? ORDER BY timestamp ASC LIMIT 1`
  ),
  wrappedEarliestSell: db.prepare(
    `SELECT * FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? ORDER BY timestamp ASC LIMIT 1`
  ),
  wrappedMostExpensiveBuy: db.prepare(
    `SELECT * FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? ORDER BY price DESC LIMIT 1`
  ),
  wrappedMostExpensiveSale: db.prepare(
    `SELECT * FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? ORDER BY price DESC LIMIT 1`
  ),
  wrappedMostCategoryBuy: db.prepare(
    `SELECT category, COUNT(*) as count FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY category ORDER BY count DESC LIMIT 1`
  ),
  wrappedMostCategorySell: db.prepare(
    `SELECT category, COUNT(*) as count FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY category ORDER BY count DESC LIMIT 1`
  ),
  wrappedMostSeasonBuy: db.prepare(
    `SELECT season, COUNT(*) as count FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY season ORDER BY count DESC LIMIT 1`
  ),
  wrappedMostSeasonSell: db.prepare(
    `SELECT season, COUNT(*) as count FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY season ORDER BY count DESC LIMIT 1`
  ),
  dailyTrades: db.prepare(`
        SELECT
            ? AS trade_day,
            season,
            category,
            COUNT(*) AS total_trades,
            SUM(price) AS total_price,
            COUNT(DISTINCT buyer) AS total_buyers,
            COUNT(DISTINCT seller) AS total_sellers,
            SUM(CASE WHEN price = 0 THEN 1 ELSE 0 END) AS total_gifts
        FROM
            trades
        WHERE
            timestamp >= ? AND timestamp < ?
        GROUP BY
            season,
            category
      `),
}

// Cache for parse()-generated SQL (the SQL text embeds limit/offset/
// sort, so keys repeat across common request shapes). Bounded: the
// whole map is dropped when full rather than evicting one by one.
const stmtCache = new Map()
function prepareCached(sql) {
  let stmt = stmtCache.get(sql)
  if (!stmt) {
    if (stmtCache.size >= 128) stmtCache.clear()
    stmt = db.prepare(sql)
    stmtCache.set(sql, stmt)
  }
  return stmt
}

// Materialized single-equality counts (season, category, the
// season+category pair, seller+category and season+buyer),
// per-day timestamp buckets, and per-hour
// category/season buckets for the filtered deep seek (round 4). The
// typeof guards mirror the fast paths' matching rules: only
// integer-valued seasons, TEXT categories (counter key lowercased,
// like COLLATE NOCASE), TEXT sellers/buyers (key lowercased), and
// numeric timestamps are counted.
//
// Maintenance is handler-side and batched (round 3): /api/insert
// no longer relies on per-row INSERT triggers, which cost ~+156ms
// per 10k inserted rows on the local fixture (six trigger firings
// per row, each an upsert plus a meta UPDATE). Instead the handler
// group-aggregates the just-inserted rowid range in the same
// transaction (applyBatchCounters below) and applies one upsert per
// distinct season/category/season_category/day/hour key plus a
// single meta delta -- measured ~36% faster end-to-end at 10k rows and
// ~50% at 100k on the fixture, with counter dumps identical to the
// trigger version on main, edge, typed and typeless schemas. The
// grouping CASE expressions are copied from the trigger/rebuild
// guards and evaluated by SQLite over the stored rows, so column
// affinity conversions and deviant storage types (TEXT seasons,
// BLOBs, huge REAL seasons) classify exactly as the triggers did;
// classifying raw JS values in the handler does not (it misses
// affinity-converted values and CAST-saturating seasons).
//
// trade_meta is a one-row fingerprint (id = 1): total row count,
// the totals the counters/buckets should sum to, and the count of
// non-NULL non-numeric timestamps. The handler increments it once
// per batch alongside the counter upserts, and
// rebuildMaterialized() resets it from the aggregates it rebuilds
// from. Startup reconciles by comparing meta against COUNT(*) on
// trades and SUM(cnt) over the small materialized tables only --
// no typeof scans over trades.
//
// Limitation (same class as the Go port's fingerprint, widened by
// dropping the triggers): inserts made directly in SQL while the
// server is running do not move the counters or meta.cnt, so they
// are stale until the next restart -- which the fingerprint check
// catches (meta.cnt lags COUNT(*)) and rebuilds from, restoring
// exact counts. An external UPDATE that changes values without
// changing the row count still desyncs meta/counters undetected
// (e.g. season 'x' -> 5, or a numeric timestamp -> TEXT), as
// before; a lone external DELETE is still caught (meta.cnt ahead
// of COUNT(*)). The dataset is append-only. Databases created by
// the trigger version have its six triggers dropped here at boot;
// reverting to that version recreates them (DROP+CREATE there) and
// the handler-maintained meta/counters are already consistent.
db.exec(`
  CREATE TABLE IF NOT EXISTS trade_counts (
    kind TEXT NOT NULL, key TEXT NOT NULL, cnt INTEGER NOT NULL, PRIMARY KEY (kind, key));
  CREATE TABLE IF NOT EXISTS trade_day_buckets (
    day INTEGER PRIMARY KEY, cnt INTEGER NOT NULL);
  CREATE TABLE IF NOT EXISTS trade_hour_buckets (
    hour INTEGER NOT NULL, kind TEXT NOT NULL, key TEXT NOT NULL, cnt INTEGER NOT NULL,
    PRIMARY KEY (hour, kind, key));
  CREATE TABLE IF NOT EXISTS trade_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    cnt INTEGER NOT NULL,
    season_cnt INTEGER NOT NULL,
    category_cnt INTEGER NOT NULL,
    season_category_cnt INTEGER NOT NULL,
    bucket_cnt INTEGER NOT NULL,
    bad_ts_cnt INTEGER NOT NULL,
    hour_category_cnt INTEGER NOT NULL DEFAULT 0,
    hour_season_cnt INTEGER NOT NULL DEFAULT 0,
    seller_category_cnt INTEGER NOT NULL DEFAULT 0,
    season_buyer_cnt INTEGER NOT NULL DEFAULT 0);
  DROP TRIGGER IF EXISTS trg_trade_counts_season;
  DROP TRIGGER IF EXISTS trg_trade_counts_category;
  DROP TRIGGER IF EXISTS trg_trade_counts_season_category;
  DROP TRIGGER IF EXISTS trg_trade_day_buckets;
  DROP TRIGGER IF EXISTS trg_trade_meta_cnt;
  DROP TRIGGER IF EXISTS trg_trade_meta_bad_ts;
`)

// Databases created before the hour buckets (or the seller/buyer
// counters) existed get those meta columns here. The -1 default is
// a sentinel no real sum can match, so the fingerprint below always
// fails (and rebuilds) once after migration, even if the process
// dies between the ALTER and the rebuild -- the hour table is empty
// and sums to 0 at that point, which a 0 default would wrongly
// accept as consistent (likewise before the seller/buyer kinds).
{
  const metaColumns = new Set(db.prepare('PRAGMA table_info(trade_meta)').all().map(col => col.name))
  if (!metaColumns.has('hour_category_cnt'))
    db.exec('ALTER TABLE trade_meta ADD COLUMN hour_category_cnt INTEGER NOT NULL DEFAULT -1')
  if (!metaColumns.has('hour_season_cnt'))
    db.exec('ALTER TABLE trade_meta ADD COLUMN hour_season_cnt INTEGER NOT NULL DEFAULT -1')
  if (!metaColumns.has('seller_category_cnt'))
    db.exec('ALTER TABLE trade_meta ADD COLUMN seller_category_cnt INTEGER NOT NULL DEFAULT -1')
  if (!metaColumns.has('season_buyer_cnt'))
    db.exec('ALTER TABLE trade_meta ADD COLUMN season_buyer_cnt INTEGER NOT NULL DEFAULT -1')
}

// Batched counter maintenance for /api/insert (see the materialized
// tables comment above). Prepared here, after the tables exist.
// applyBatchCounters must run inside the insert transaction: it
// re-reads the just-inserted rowid range [firstRowid, lastRowid]
// (captured from insertTrade's lastInsertRowid per row; the handler
// runs synchronously on this single connection under the
// transaction's write lock, so no other insert can interleave into
// the range). The GROUP BY CASE keys are the old trigger guards
// evaluated over stored rows, so affinity conversions are already
// applied and classification matches the triggers exactly. Season,
// day and hour keys are selected as TEXT so absurd magnitudes (CAST
// saturating at int64 max) round-trip through JS without precision
// loss; the day/hour-bucket upserts bind the text back into the
// INTEGER PRIMARY KEY columns, which convert it to the exact integer.
const stmtBatchGroups = db.prepare(`
  SELECT
    CASE WHEN typeof(season) IN ('integer', 'real') AND season = CAST(season AS INTEGER)
      THEN CAST(CAST(season AS INTEGER) AS TEXT) END AS s,
    CASE WHEN typeof(category) = 'text' THEN lower(category) END AS c,
    CASE WHEN typeof(timestamp) IN ('integer', 'real')
      THEN CAST(CAST(timestamp / 86400 AS INTEGER) AS TEXT) END AS d,
    CASE WHEN typeof(timestamp) IN ('integer', 'real')
      THEN CAST(CAST(timestamp / 3600 AS INTEGER) AS TEXT) END AS h,
    CASE WHEN timestamp IS NOT NULL AND typeof(timestamp) NOT IN ('integer', 'real')
      THEN 1 ELSE 0 END AS bad,
    CASE WHEN typeof(seller) = 'text' THEN lower(seller) END AS sl,
    CASE WHEN typeof(buyer) = 'text' THEN lower(buyer) END AS bl,
    COUNT(*) AS cnt
  FROM trades
  WHERE rowid BETWEEN ? AND ?
  GROUP BY 1, 2, 3, 4, 5, 6, 7`)
const stmtUpsertCount = db.prepare(`
  INSERT INTO trade_counts (kind, key, cnt) VALUES (?, ?, ?)
  ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + excluded.cnt`)
const stmtUpsertBucket = db.prepare(`
  INSERT INTO trade_day_buckets (day, cnt) VALUES (?, ?)
  ON CONFLICT (day) DO UPDATE SET cnt = cnt + excluded.cnt`)
const stmtUpsertHourBucket = db.prepare(`
  INSERT INTO trade_hour_buckets (hour, kind, key, cnt) VALUES (?, ?, ?, ?)
  ON CONFLICT (hour, kind, key) DO UPDATE SET cnt = cnt + excluded.cnt`)
const stmtMetaDelta = db.prepare(`
  UPDATE trade_meta
  SET cnt = cnt + ?, season_cnt = season_cnt + ?, category_cnt = category_cnt + ?,
      season_category_cnt = season_category_cnt + ?, bucket_cnt = bucket_cnt + ?,
      bad_ts_cnt = bad_ts_cnt + ?, hour_category_cnt = hour_category_cnt + ?,
      hour_season_cnt = hour_season_cnt + ?, seller_category_cnt = seller_category_cnt + ?,
      season_buyer_cnt = season_buyer_cnt + ?
  WHERE id = 1`)

function applyBatchCounters(firstRowid, lastRowid, insertedCount) {
  const seasonMap = new Map()
  const categoryMap = new Map()
  const seasonCategoryMap = new Map()
  const dayMap = new Map()
  const hourCategoryMap = new Map()
  const hourSeasonMap = new Map()
  const sellerCategoryMap = new Map()
  const seasonBuyerMap = new Map()
  let seasonTot = 0
  let categoryTot = 0
  let seasonCategoryTot = 0
  let bucketTot = 0
  let badTsTot = 0
  let hourCategoryTot = 0
  let hourSeasonTot = 0
  let sellerCategoryTot = 0
  let seasonBuyerTot = 0
  for (const g of stmtBatchGroups.all(firstRowid, lastRowid)) {
    if (g.s !== null) {
      const key = String(g.s)
      seasonMap.set(key, (seasonMap.get(key) ?? 0) + g.cnt)
      seasonTot += g.cnt
    }
    if (g.c !== null) {
      categoryMap.set(g.c, (categoryMap.get(g.c) ?? 0) + g.cnt)
      categoryTot += g.cnt
    }
    if (g.s !== null && g.c !== null) {
      const key = `${g.s}|${g.c}`
      seasonCategoryMap.set(key, (seasonCategoryMap.get(key) ?? 0) + g.cnt)
      seasonCategoryTot += g.cnt
    }
    if (g.d !== null) {
      dayMap.set(g.d, (dayMap.get(g.d) ?? 0) + g.cnt)
      bucketTot += g.cnt
    }
    if (g.h !== null && g.c !== null) {
      const mapKey = `${g.h}|${g.c}`
      const entry = hourCategoryMap.get(mapKey)
      if (entry) entry.cnt += g.cnt
      else hourCategoryMap.set(mapKey, { hour: g.h, key: g.c, cnt: g.cnt })
      hourCategoryTot += g.cnt
    }
    if (g.h !== null && g.s !== null) {
      const mapKey = `${g.h}|${g.s}`
      const entry = hourSeasonMap.get(mapKey)
      if (entry) entry.cnt += g.cnt
      else hourSeasonMap.set(mapKey, { hour: g.h, key: String(g.s), cnt: g.cnt })
      hourSeasonTot += g.cnt
    }
    if (g.sl !== null && g.c !== null) {
      const key = `${g.sl}|${g.c}`
      sellerCategoryMap.set(key, (sellerCategoryMap.get(key) ?? 0) + g.cnt)
      sellerCategoryTot += g.cnt
    }
    if (g.s !== null && g.bl !== null) {
      const key = `${g.s}|${g.bl}`
      seasonBuyerMap.set(key, (seasonBuyerMap.get(key) ?? 0) + g.cnt)
      seasonBuyerTot += g.cnt
    }
    if (g.bad === 1) badTsTot += g.cnt
  }
  for (const [key, cnt] of seasonMap) stmtUpsertCount.run('season', key, cnt)
  for (const [key, cnt] of categoryMap) stmtUpsertCount.run('category', key, cnt)
  for (const [key, cnt] of seasonCategoryMap) stmtUpsertCount.run('season_category', key, cnt)
  for (const [day, cnt] of dayMap) stmtUpsertBucket.run(day, cnt)
  for (const { hour, key, cnt } of hourCategoryMap.values()) stmtUpsertHourBucket.run(hour, 'category', key, cnt)
  for (const { hour, key, cnt } of hourSeasonMap.values()) stmtUpsertHourBucket.run(hour, 'season', key, cnt)
  for (const [key, cnt] of sellerCategoryMap) stmtUpsertCount.run('seller_category', key, cnt)
  for (const [key, cnt] of seasonBuyerMap) stmtUpsertCount.run('season_buyer', key, cnt)
  stmtMetaDelta.run(
    insertedCount, seasonTot, categoryTot, seasonCategoryTot, bucketTot, badTsTot, hourCategoryTot, hourSeasonTot,
    sellerCategoryTot, seasonBuyerTot
  )
}

function rebuildMaterialized() {
  // Single trades scan: group by (valid season, lowercased text
  // category, day bucket, hour bucket, bad-timestamp flag, lowercased
  // text seller, lowercased text buyer) into a temp table, then
  // derive every counter, bucket, and meta total from those groups.
  // The CASE keys mirror the per-kind guards
  // exactly: a row failing a guard lands in the NULL group for that
  // dimension and is excluded only from the kinds whose guard it
  // fails (e.g. a TEXT season still counts toward its category and
  // bucket). Measured ~2x faster than the previous ten-scan
  // populate at 2M rows; dump-identical on main + edge fixtures.
  db.exec(`
    DELETE FROM trade_counts;
    DELETE FROM trade_day_buckets;
    DELETE FROM trade_hour_buckets;
    DROP TABLE IF EXISTS temp._rebuild_grp;
    CREATE TEMP TABLE _rebuild_grp AS
    SELECT
      CASE WHEN typeof(season) IN ('integer', 'real') AND season = CAST(season AS INTEGER)
        THEN CAST(season AS INTEGER) END AS s,
      CASE WHEN typeof(category) = 'text' THEN lower(category) END AS c,
      CASE WHEN typeof(timestamp) IN ('integer', 'real')
        THEN CAST(timestamp / 86400 AS INTEGER) END AS d,
      CASE WHEN typeof(timestamp) IN ('integer', 'real')
        THEN CAST(timestamp / 3600 AS INTEGER) END AS h,
      CASE WHEN timestamp IS NOT NULL AND typeof(timestamp) NOT IN ('integer', 'real')
        THEN 1 ELSE 0 END AS bad,
      CASE WHEN typeof(seller) = 'text' THEN lower(seller) END AS sl,
      CASE WHEN typeof(buyer) = 'text' THEN lower(buyer) END AS bl,
      COUNT(*) AS cnt
    FROM trades
    GROUP BY 1, 2, 3, 4, 5, 6, 7;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'season', CAST(s AS TEXT), SUM(cnt) FROM _rebuild_grp WHERE s IS NOT NULL GROUP BY s;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'category', c, SUM(cnt) FROM _rebuild_grp WHERE c IS NOT NULL GROUP BY c;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'season_category', CAST(s AS TEXT) || '|' || c, SUM(cnt) FROM _rebuild_grp
      WHERE s IS NOT NULL AND c IS NOT NULL GROUP BY s, c;
    INSERT INTO trade_day_buckets (day, cnt)
      SELECT d, SUM(cnt) FROM _rebuild_grp WHERE d IS NOT NULL GROUP BY d;
    INSERT INTO trade_hour_buckets (hour, kind, key, cnt)
      SELECT h, 'category', c, SUM(cnt) FROM _rebuild_grp
      WHERE h IS NOT NULL AND c IS NOT NULL GROUP BY h, c;
    INSERT INTO trade_hour_buckets (hour, kind, key, cnt)
      SELECT h, 'season', CAST(s AS TEXT), SUM(cnt) FROM _rebuild_grp
      WHERE h IS NOT NULL AND s IS NOT NULL GROUP BY h, s;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'seller_category', sl || '|' || c, SUM(cnt) FROM _rebuild_grp
      WHERE sl IS NOT NULL AND c IS NOT NULL GROUP BY sl, c;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'season_buyer', CAST(s AS TEXT) || '|' || bl, SUM(cnt) FROM _rebuild_grp
      WHERE s IS NOT NULL AND bl IS NOT NULL GROUP BY s, bl;
    INSERT OR REPLACE INTO trade_meta
      (id, cnt, season_cnt, category_cnt, season_category_cnt, bucket_cnt, bad_ts_cnt,
       hour_category_cnt, hour_season_cnt, seller_category_cnt, season_buyer_cnt)
    SELECT 1,
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE s IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE c IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE s IS NOT NULL AND c IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE d IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE bad = 1),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE h IS NOT NULL AND c IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE h IS NOT NULL AND s IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE sl IS NOT NULL AND c IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE s IS NOT NULL AND bl IS NOT NULL);
    DROP TABLE temp._rebuild_grp;
  `)
}

// Fingerprint check: meta (maintained by the /api/insert handler's
// batched upserts) must agree with COUNT(*) and with the sums of
// the materialized tables. Any external DELETE, or a direct-SQL
// INSERT that bypassed the handler, desyncs meta.cnt vs COUNT(*)
// and forces a rebuild; the *_cnt fields catch counter/meta drift
// in either direction.
function metaFingerprintConsistent() {
  const meta = db
    .prepare(
      'SELECT cnt, season_cnt, category_cnt, season_category_cnt, bucket_cnt, hour_category_cnt, hour_season_cnt, seller_category_cnt, season_buyer_cnt FROM trade_meta WHERE id = 1'
    )
    .get()
  if (!meta) return false
  const sum = sql => db.prepare(sql).get().n
  return (
    meta.cnt === sum('SELECT COUNT(*) AS n FROM trades') &&
    meta.season_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'season'`) &&
    meta.category_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'category'`) &&
    meta.season_category_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'season_category'`) &&
    meta.bucket_cnt === sum('SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_day_buckets') &&
    meta.hour_category_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_hour_buckets WHERE kind = 'category'`) &&
    meta.hour_season_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_hour_buckets WHERE kind = 'season'`) &&
    meta.seller_category_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'seller_category'`) &&
    meta.season_buyer_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'season_buyer'`)
  )
}

if (!metaFingerprintConsistent()) rebuildMaterialized()

// The bucket deep-seek assumes every non-NULL timestamp is numeric
// (TEXT timestamps sort before numbers in DESC order and would
// invalidate bucket boundaries). Taken from the fingerprint after
// reconcile instead of a typeof scan over trades.
const metaAfterReconcile = db.prepare('SELECT bad_ts_cnt FROM trade_meta WHERE id = 1').get()
const timestampsNumeric = !!metaAfterReconcile && metaAfterReconcile.bad_ts_cnt === 0

// The filtered deep seek (below) is stricter: NULL timestamps are
// absent from the hour buckets but sort after every numeric value
// in TIMESTAMP DESC (and before them in ASC), so a page crossing
// from the numeric tail into NULL-timestamp rows would come back
// with only its numeric prefix. Requiring no bad and no NULL
// timestamps (cnt - numeric bucket total - bad = NULL count, all
// maintained by the insert handler) makes the hour buckets
// partition every row. Read fresh from meta per request so a
// deviant API batch of TEXT/NULL timestamps disables the seek
// immediately instead of at the next restart.
const stmtMetaSeekGate = db.prepare('SELECT cnt, bucket_cnt, bad_ts_cnt FROM trade_meta WHERE id = 1')
function timestampsClean() {
  const meta = stmtMetaSeekGate.get()
  return !!meta && meta.bad_ts_cnt === 0 && meta.cnt - meta.bucket_cnt - meta.bad_ts_cnt === 0
}

const app = express()
app.set('trust proxy', 1)

const limiter = rateLimit({
  windowMs: 30 * 1000,
  max: 50,
  message: { error: 'Rate limit exceeded', status: 429 },
})

const __filename = fileURLToPath(import.meta.url)
const __dirname = dirname(__filename)

// Level 1: trade JSON compresses ~20:1 either way (the threshold
// still suppresses compression of small bodies), for far less CPU
// on large fetches than the default level.
app.use(compression({ level: 1 }))
app.use(
  helmet({
    crossOriginResourcePolicy: { policy: 'cross-origin' },
    crossOriginOpenerPolicy: { policy: 'unsafe-none' },
  })
)
app.use(cors())
app.use(express.static(join(__dirname + '/public')))
app.use(express.json())

const validParameters = [
  'buyer',
  'seller',
  'cardid',
  'category',
  'minprice',
  'maxprice',
  'price',
  'season',
  'beforetime',
  'sincetime',
]

// Fast paths over the materialized tables above. Both return null
// (count) / undefined (page) whenever the request shape is anything
// else, so callers fall back to the parse()-generated SQL unchanged
// (including its trap behavior for odd parameter values).
const tradeCategories = ['common', 'uncommon', 'rare', 'ultra-rare', 'epic', 'legendary'] // mirrors util/parse.js
const stmtCountLookup = db.prepare('SELECT cnt FROM trade_counts WHERE kind = ? AND key = ?')
const stmtBucketSeek = db.prepare(`
  SELECT day, before_cnt FROM (
    SELECT day, cnt, (SUM(cnt) OVER (ORDER BY day DESC) - cnt) AS before_cnt FROM trade_day_buckets
  ) WHERE before_cnt + cnt > ? ORDER BY before_cnt ASC LIMIT 1`)
const stmtBoundaryRow = db.prepare(`
  SELECT timestamp AS ts, rowid AS rid FROM trades
  WHERE timestamp >= ? AND timestamp < ? ORDER BY timestamp DESC, rowid DESC LIMIT 1 OFFSET ?`)
// Streamed (not windowed) cumulative seek: a per-key hour series
// runs to ~70k rows at an 8-year span, and a SUM() OVER window must
// visit every one of them (~39ms measured on a synthetic 491k-row
// bucket table), while the PRIMARY KEY already orders rows by hour
// so a JS accumulation can stop at the boundary hour (0.08ms at
// offset 10000, ~1ms at 200000, ~15ms within 4% of the key total
// on the same synthetic table; no extra index needed).
const stmtHourBucketStreamDesc = db.prepare(`
  SELECT hour, cnt FROM trade_hour_buckets WHERE kind = ? AND key = ? ORDER BY hour DESC`)
const stmtHourBucketStreamAsc = db.prepare(`
  SELECT hour, cnt FROM trade_hour_buckets WHERE kind = ? AND key = ? ORDER BY hour ASC`)
const stmtHourBoundaryCategory = db.prepare(`
  SELECT timestamp AS ts, rowid AS rid FROM trades
  WHERE +category COLLATE NOCASE = ? AND timestamp >= ? AND timestamp < ?
  ORDER BY timestamp DESC, rowid DESC LIMIT 1 OFFSET ?`)
const stmtHourBoundarySeason = db.prepare(`
  SELECT timestamp AS ts, rowid AS rid FROM trades
  WHERE +season = ? AND timestamp >= ? AND timestamp < ?
  ORDER BY timestamp DESC, rowid DESC LIMIT 1 OFFSET ?`)
const stmtHourBoundaryCategoryAsc = db.prepare(`
  SELECT timestamp AS ts, rowid AS rid FROM trades
  WHERE +category COLLATE NOCASE = ? AND timestamp >= ? AND timestamp < ?
  ORDER BY timestamp ASC, rowid ASC LIMIT 1 OFFSET ?`)
const stmtHourBoundarySeasonAsc = db.prepare(`
  SELECT timestamp AS ts, rowid AS rid FROM trades
  WHERE +season = ? AND timestamp >= ? AND timestamp < ?
  ORDER BY timestamp ASC, rowid ASC LIMIT 1 OFFSET ?`)

function fastCount(query) {
  const filterKeys = Object.keys(query).filter(key => validParameters.includes(key))
  const seasonNumber = filterKeys.includes('season') ? Number(query.season) : undefined
  const seasonOk = seasonNumber !== undefined && Number.isInteger(seasonNumber)
  let categoryCode
  if (filterKeys.includes('category')) {
    const normalized = String(query.category).toLowerCase().replaceAll(' ', '-')
    if (tradeCategories.includes(normalized)) categoryCode = (normalized === 'ultra-rare' ? 'ur' : normalized[0]).toLowerCase()
  }
  if (filterKeys.length === 1 && filterKeys[0] === 'season' && seasonOk) {
    return stmtCountLookup.get('season', String(seasonNumber))?.cnt ?? 0
  }
  if (filterKeys.length === 1 && filterKeys[0] === 'category' && categoryCode) {
    return stmtCountLookup.get('category', categoryCode)?.cnt ?? 0
  }
  if (filterKeys.length === 2 && seasonOk && categoryCode) {
    return stmtCountLookup.get('season_category', `${seasonNumber}|${categoryCode}`)?.cnt ?? 0
  }
  // Party pairs: parse() binds seller/buyer with spaces -> '_' under
  // COLLATE NOCASE and skips the bind for '', 'all' (any case) etc.,
  // so only a real ASCII string maps to a stored lower() key; every
  // other shape (arrays, empty/'all', non-ASCII -- SQLite lower()/
  // NOCASE fold ASCII only) falls through to parse() unchanged. The
  // category part reuses categoryCode above, i.e. the code parse()
  // binds for a known category name. Season additionally must be a
  // string naming a safe integer, so String(Number(...)) is the
  // exact CAST key stored for int-valued seasons.
  const partyKey = value =>
    typeof value === 'string' &&
    value !== '' &&
    value.toLowerCase() !== 'all' &&
    !/[^\x00-\x7F]/.test(value)
      ? value.replaceAll(' ', '_').toLowerCase()
      : null
  if (
    filterKeys.length === 2 &&
    filterKeys.includes('seller') &&
    filterKeys.includes('category') &&
    typeof query.category === 'string' &&
    categoryCode
  ) {
    const sellerKey = partyKey(query.seller)
    if (sellerKey !== null) {
      return stmtCountLookup.get('seller_category', `${sellerKey}|${categoryCode}`)?.cnt ?? 0
    }
  }
  if (
    filterKeys.length === 2 &&
    filterKeys.includes('season') &&
    filterKeys.includes('buyer') &&
    seasonOk &&
    Number.isSafeInteger(seasonNumber) &&
    typeof query.season === 'string' &&
    query.season !== ''
  ) {
    const buyerKey = partyKey(query.buyer)
    if (buyerKey !== null) {
      return stmtCountLookup.get('season_buyer', `${seasonNumber}|${buyerKey}`)?.cnt ?? 0
    }
  }
  return undefined
}

// Canonical TIMESTAMP paging shared by both deep seeks (the
// filtered seek also allows ASC, via allowAsc). Anything parse()
// would interpret differently (odd limit/page/offset formats,
// other sort columns/orders) returns null here so the caller
// falls through to parse() unchanged.
function deepPaging(query, allowAsc = false) {
  if (query.sortval && String(query.sortval).toUpperCase() !== 'TIMESTAMP') return null
  let asc = false
  if (query.sortorder) {
    const sortOrder = String(query.sortorder).toUpperCase()
    if (sortOrder === 'ASC' && allowAsc) asc = true
    else if (sortOrder !== 'DESC') return null
  }
  const limitStr = query.limit ?? '50'
  const pageStr = query.page ?? '1'
  if (!/^\d+$/.test(limitStr) || !/^\d+$/.test(pageStr)) return null
  const limit = Number(limitStr)
  if (limit < 1) return null
  let offset
  if (query.offset !== undefined) {
    if (!/^\d+$/.test(query.offset)) return null
    offset = Number(query.offset)
  } else {
    offset = (Number(pageStr) - 1) * limit
  }
  return { limit, offset, asc }
}

// Deep unfiltered TIMESTAMP DESC pages (offset >= 100000) would
// otherwise step the timestamp index through every skipped row.
// Seek via day buckets to the exact boundary row, then stream from
// it with OFFSET 0. Anything unusual returns null (normal path).
function deepPageOffset(query) {
  if (!timestampsNumeric) return null
  for (const key of Object.keys(query)) {
    if (validParameters.includes(key)) {
      if (!(key === 'category' && String(query.category).toLowerCase() === 'all')) return null
    } else if (!['page', 'limit', 'sortval', 'sortorder', 'offset'].includes(key)) {
      return null
    }
  }
  const paging = deepPaging(query)
  return paging && paging.offset >= 100000 ? paging : null
}

function deepSeekPage(limit, offset) {
  const bucket = stmtBucketSeek.get(offset)
  if (!bucket) return null
  const dayStart = bucket.day * 86400
  const boundary = stmtBoundaryRow.get(dayStart, dayStart + 86400, offset - bucket.before_cnt)
  if (!boundary) return null
  return convertTime(
    prepareCached(`SELECT * FROM trades WHERE (timestamp, rowid) <= (?,?) ORDER BY TIMESTAMP DESC LIMIT ${limit} OFFSET 0`).all(
      boundary.ts,
      boundary.rid
    )
  )
}

// Deep single-filter TIMESTAMP pages (DESC, and ASC by the
// symmetric stream/boundary/main forms): parse() streams the
// timestamp index and table-lookups every skipped row to test the
// filter (~1.4s at offset 200k for category=rare on the 2M local
// fixture; ~65ms already at offset 10000), where the unfiltered
// seek above does not apply. The hour-bucket seek mirrors it
// per (kind, key): cumulative buckets to the boundary hour, the
// boundary row within (filter, hour) via the timestamp index, then
// the page from the boundary row with the same +filter forms
// parse() emits for bounded queries, so the plan and tie order
// (timestamp index scan, rowid DESC within a timestamp for DESC,
// rowid ASC for ASC) are unchanged. The gate is deliberately
// narrower than parse():
// exactly one valid filter parameter, a category that normalizes
// to a known code (the fastCount normalization) or a season whose
// Number() is an integer (parse()'s bind), string-typed filter
// and sort values only (arrays keep parse()'s existing errors), plus the
// shared canonical paging above. Anything else -- invalid or
// 'all' categories, non-integer seasons, extra filters, odd
// page/limit/offset formats -- returns null and parse() runs
// exactly as before. Offset threshold 5000: measured parse()
// cost on the fixture is ~46ms at offset 5000 (10-13ms at 1000,
// <1ms at 100) while the seek's bucket stream stops within the
// first few hours at small offsets and the whole seek stays
// ~1-2ms, so 5000 is where parse() crosses the ~50ms range the
// seek exists to avoid.
const FILTERED_DEEP_MIN_OFFSET = 5000
function deepFilteredPageOffset(query) {
  if (!timestampsClean()) return null
  const filterKeys = []
  for (const key of Object.keys(query)) {
    if (validParameters.includes(key)) filterKeys.push(key)
    else if (!['page', 'limit', 'sortval', 'sortorder', 'offset'].includes(key)) return null
  }
  if (filterKeys.length !== 1) return null
  let kind, key, seasonNumber
  if (filterKeys[0] === 'category') {
    if (typeof query.category !== 'string') return null
    const normalized = query.category.toLowerCase().replaceAll(' ', '-')
    if (!tradeCategories.includes(normalized)) return null
    kind = 'category'
    key = normalized === 'ultra-rare' ? 'ur' : normalized[0]
  } else if (filterKeys[0] === 'season') {
    if (typeof query.season !== 'string' || query.season === '') return null
    seasonNumber = Number(query.season)
    if (!Number.isInteger(seasonNumber)) return null
    kind = 'season'
    key = String(seasonNumber)
  } else {
    return null
  }
  // deepPaging coerces sort values via String() (shared with the
  // unfiltered seek); for the filtered shapes require real strings
  // so repeated-parameter arrays keep parse()'s existing errors.
  if (query.sortval !== undefined && typeof query.sortval !== 'string') return null
  if (query.sortorder !== undefined && typeof query.sortorder !== 'string') return null
  const paging = deepPaging(query, true)
  return paging && paging.offset >= FILTERED_DEEP_MIN_OFFSET ? { ...paging, kind, key, seasonNumber } : null
}

function deepSeekFilteredPage({ limit, offset, kind, key, seasonNumber, asc }) {
  let bucket = null
  let beforeCnt = 0
  for (const row of (asc ? stmtHourBucketStreamAsc : stmtHourBucketStreamDesc).iterate(kind, key)) {
    if (beforeCnt + row.cnt > offset) {
      bucket = { hour: row.hour, before_cnt: beforeCnt }
      break
    }
    beforeCnt += row.cnt
  }
  // A negative boundary hour falls back: the truncating CAST hour
  // groups negative timestamps below the [hour*3600, +3600) range
  // the boundary query scans. Hour 0 needs care by direction: DESC
  // stays exact (its positive segment sorts first within the hour,
  // and a within-offset past the positive rows finds no boundary
  // row and falls back), but ASC sorts hour 0's negative segment
  // first, which the [0, 3600) boundary range would misread as its
  // positive rows -- so ASC falls back for hour 0 as well.
  if (!bucket || bucket.hour < 0 || (asc && bucket.hour === 0)) return null
  const hourStart = bucket.hour * 3600
  const within = offset - bucket.before_cnt
  const boundary =
    kind === 'category'
      ? (asc ? stmtHourBoundaryCategoryAsc : stmtHourBoundaryCategory).get(key, hourStart, hourStart + 3600, within)
      : (asc ? stmtHourBoundarySeasonAsc : stmtHourBoundarySeason).get(seasonNumber, hourStart, hourStart + 3600, within)
  if (!boundary) return null
  const filterSql = kind === 'category' ? '+category COLLATE NOCASE = (?)' : '+season = (?)'
  const sql = `SELECT * FROM trades WHERE ${filterSql} AND (timestamp, rowid) ${asc ? '>=' : '<='} (?,?) ORDER BY TIMESTAMP ${asc ? 'ASC' : 'DESC'} LIMIT ${limit} OFFSET 0`
  return convertTime(prepareCached(sql).all(kind === 'category' ? key : seasonNumber, boundary.ts, boundary.rid))
}

// Result cache for tradestotal shapes the materialized counters do
// not cover (price=, ranges, season+price, ...), keyed by the SQL,
// its binds, and trade_meta.cnt. /api/insert bumps cnt once per
// batch (applyBatchCounters), so a cached count is reused only
// while handler inserts are quiescent and is recomputed on the
// first request after any batch. Direct-SQL inserts while the
// server is running do not move cnt (stale until restart rebuilds,
// see the materialized tables comment) -- the same documented
// limitation class as the trade_counts fingerprint above. Bounded
// like stmtCache.
const countResultCache = new Map()
const stmtMetaCnt = db.prepare('SELECT cnt FROM trade_meta WHERE id = 1')
function cachedCount(sqlQuery) {
  const meta = stmtMetaCnt.get()
  if (!meta) return prepareCached(sqlQuery[2]).get(...sqlQuery[1]).total_count
  const key = meta.cnt + '|' + sqlQuery[2] + '|' + JSON.stringify(sqlQuery[1])
  let tot = countResultCache.get(key)
  if (tot === undefined) {
    tot = prepareCached(sqlQuery[2]).get(...sqlQuery[1]).total_count
    if (countResultCache.size >= 128) countResultCache.clear()
    countResultCache.set(key, tot)
  }
  return tot
}

// Summarize wrapped GROUP BY category,season rows into a total and
// the top category/season. Ties at the top are flagged: the ORDER BY
// count DESC LIMIT 1 queries pick a sorter-dependent winner on ties
// (measured: the last group in category/season order), which a
// first-max scan here does not replicate, so the caller falls back
// to those queries in the tied case only. With a unique maximum the
// derived winner is necessarily the same row the queries return.
function summarizeWrappedGroups(groups) {
  let total = 0
  const byCategory = new Map()
  const bySeason = new Map()
  for (const g of groups) {
    total += g.count
    byCategory.set(g.category, (byCategory.get(g.category) ?? 0) + g.count)
    bySeason.set(g.season, (bySeason.get(g.season) ?? 0) + g.count)
  }
  const top = map => {
    let best = null
    let tied = false
    for (const [key, count] of map) {
      if (!best || count > best.count) {
        best = { key, count }
        tied = false
      } else if (count === best.count) {
        tied = true
      }
    }
    return { best, tied }
  }
  const cat = top(byCategory)
  const sea = top(bySeason)
  return { total, cat: cat.best, catTied: cat.tied, season: sea.best, seasonTied: sea.tied }
}

// Large /api/trades results (rows beyond this count, with no small
// explicit limit) are identical in shape to the small path but
// streamed: on the 16M-row database a single-buyer fetch is ~584k
// rows / 90MB, and materializing the row array plus one giant
// JSON.stringify string dominated that request (~1.9s on Unraid,
// vs ~0.9s for the Go port). Streaming iterates the statement in
// batches of 1000, JSON.stringifies each batch (the same encoder
// res.json uses, on objects with the same key order), and writes
// the envelope pieces in order, so the bytes are unchanged while a
// slow or fast client overlaps the remaining DB/stringify work and
// peak JS heap stays near one batch instead of the whole result.
// Column order for the raw fast path is verified per statement at
// runtime; if SELECT * ever returns different columns we iterate
// plain row objects instead. Trade-off: the streamed response has
// no Content-Length/ETag (neither is knowable before the rows are
// produced) and is sent chunked; the compression middleware sees
// the same writes and compresses incrementally as before.
const STREAM_MIN_ROWS = 5000
const tradeRowColumns = ['buyer', 'card_id', 'category', 'price', 'season', 'seller', 'timestamp', 'card_name']

async function streamTrades(res, sqlQuery, tot, lastUpdated) {
  const stmt = db.prepare(sqlQuery[0])
  const columns = stmt.columns()
  const useRaw =
    columns.length === tradeRowColumns.length && columns.every((column, i) => column.name === tradeRowColumns[i])
  if (useRaw) stmt.raw(true)
  const rows = useRaw ? stmt.iterate(...sqlQuery[1]) : prepareCached(sqlQuery[0]).iterate(...sqlQuery[1])

  res.status(200)
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  // Mirror res.json key-dropping for undefined values exactly: the
  // legacy tot above is undefined for filtered queries (see the
  // /api/trades handler), and res.json omits the count key then.
  res.write(tot === undefined ? '{"trades":[' : `{"count":${JSON.stringify(tot)},"trades":[`)

  let first = true
  let batch = []
  const flush = async () => {
    if (!batch.length) return
    const chunk = (first ? '' : ',') + JSON.stringify(batch).slice(1, -1)
    batch = []
    first = false
    if (!res.write(chunk)) {
      await new Promise(resolve => {
        const done = () => {
          res.removeListener('drain', done)
          res.removeListener('close', done)
          resolve()
        }
        res.once('drain', done)
        res.once('close', done)
      })
    }
  }
  for (const row of rows) {
    batch.push(
      useRaw
        ? { buyer: row[0], card_id: row[1], category: row[2], price: row[3], season: row[4], seller: row[5], timestamp: row[6], card_name: row[7] }
        : row
    )
    if (batch.length >= 1000) {
      await flush()
      // Yield between batches so other requests (e.g. /api/health)
      // interleave during a large fetch instead of waiting for the
      // whole stream; flush() above still awaits drain first, so
      // backpressure behavior is unchanged.
      await new Promise(resolve => setImmediate(() => resolve()))
    }
  }
  await flush()
  res.end(`],"last_updated":${JSON.stringify(lastUpdated)}}`)
}

app.get('/api/tradestotal', limiter, async (req, res) => {
  try {
    const origin = req.headers['x-origin']
    const queryParameters = req.query
    if (
      queryParameters?.category &&
      typeof queryParameters.category === 'string' &&
      queryParameters.category.toLowerCase() === 'all'
    ) {
      delete queryParameters.category
    }
    const page = queryParameters.page ? parseInt(queryParameters.page) + 1 : 1
    const sqlQuery = parse(queryParameters, 50, page, 'count')
    const newestRecord = stmts.newestRecord.get()
    let tot = fastCount(req.query)
    if (tot === undefined) {
      tot =
        Object.keys(req.query).filter(key => validParameters.includes(key)).length > 0
          ? cachedCount(sqlQuery)
          : newestRecord.records
    }
    if (Array.isArray(tot)) tot = tot[0] ? tot[0].total_count : 0
    logger.info(
      {
        type: 'api',
        route: 'tradestotal',
        page: page,
        query: req.query,
        origin: origin === 'frontend' ? 'frontend' : 'api',
      },
      'Trades Total Hit'
    )
    res.send({ count: tot, update: minutes(newestRecord.last_updated) })
  } catch (error) {
    const origin = req.headers['x-origin']
    logger.error(
      {
        type: 'api',
        params: req.query,
        error: error.message,
        origin: origin === 'frontend' ? 'frontend' : 'api',
      },
      `An error occured on the /tradestotal route`
    )

    return res.status(500).json({ error: error.message })
  }
})

app.get('/api/trades-paginated', limiter, async (req, res) => {
  try {
    const origin = req.headers['x-origin']
    const page = req.query.page ? parseInt(req.query.page) : 1
    let data = null
    const deep = deepPageOffset(req.query)
    if (deep) data = deepSeekPage(deep.limit, deep.offset)
    if (!data) {
      const filteredDeep = deepFilteredPageOffset(req.query)
      if (filteredDeep) data = deepSeekFilteredPage(filteredDeep)
    }
    if (!data) {
      const sqlQuery = parse(req.query, 50, page)
      data = convertTime(prepareCached(sqlQuery[0]).all(...sqlQuery[1]))
    }
    logger.info(
      {
        type: 'api',
        route: 'trades-paginated',
        page: page,
        query: req.query,
        origin: origin === 'frontend' ? 'frontend' : 'api',
      },
      'Trades-paginated hit'
    )
    res.send(data)
  } catch (error) {
    const origin = req.headers['x-origin']
    logger.error(
      {
        type: 'api',
        params: req.query,
        error: error.message,
        origin: origin === 'frontend' ? 'frontend' : 'api',
      },
      `An error occured on the /trades-paginated route`
    )

    return res.status(500).json({ error: error.message })
  }
})

const tradesLimiter = rateLimit({
  windowMs: 30 * 1000,
  max: 30,
  message: { error: 'Rate limit exceeded', status: 429 },
})

app.get('/api/trades', tradesLimiter, async (req, res) => {
  try {
    const sqlQuery = parse(req.query, 1000)
    const newestRecord = stmts.newestRecord.get()
    const tot =
      Object.keys(req.query).filter(key => validParameters.includes(key)).length > 0
        ? prepareCached(sqlQuery[2]).get(...sqlQuery[1]).count
        : newestRecord.records
    logger.info(
      {
        type: 'api',
        route: 'trades',
        query: sqlQuery[0],
        origin: 'api',
      },
      'Trades hit'
    )
    const requestedLimit = req.query.limit !== undefined ? parseInt(req.query.limit, 10) : NaN
    let largeResult = false
    if (!Number.isFinite(requestedLimit) || requestedLimit < 0 || requestedLimit > STREAM_MIN_ROWS) {
      // Gate on the true matching-row count. The legacy tot above
      // cannot be used: sqlQuery[2] here is a SELECT * (parse was
      // called without method 'count'), so .count on its first row
      // is undefined for filtered queries and the res.json envelope
      // silently drops the count key -- behavior the streamed path
      // reproduces byte-for-byte in streamTrades. (With no matching
      // row the legacy expression above already threw into the 500
      // catch before reaching this point, as before.)
      let matching = tot
      if (Object.keys(req.query).filter(key => validParameters.includes(key)).length > 0) {
        const countQuery = parse(req.query, 1000, undefined, 'count')
        matching = prepareCached(countQuery[2]).get(...countQuery[1]).total_count
      }
      largeResult = typeof matching === 'number' && matching > STREAM_MIN_ROWS
    }
    if (!largeResult) {
      const data = prepareCached(sqlQuery[0]).all(...sqlQuery[1])
      return res.json({ count: tot, trades: data, last_updated: newestRecord.last_updated })
    }
    return await streamTrades(res, sqlQuery, tot, newestRecord.last_updated)
  } catch (error) {
    logger.error(
      {
        type: 'api',
        params: req.query,
        error: error.message,
        origin: 'api',
      },
      `An error occured on the /trades route`
    )

    if (res.headersSent) {
      // Streaming already started: the status line and envelope prefix
      // are on the wire, so surface a truncated body instead of
      // trying to send a 500 JSON error over it.
      res.destroy(error)
      return
    }
    return res.status(500).json({ error: error.message })
  }
})

const wrappedLimiter = rateLimit({
  windowMs: 60 * 1000,
  max: 5,
  message: { error: 'Rate limit exceeded', status: 429 },
})

app.get('/api/trades-wrapped', wrappedLimiter, async (req, res) => {
  let { nation } = req.query
  nation = nation.toLowerCase().replaceAll(' ', '_')

  try {
    const startTimestamp = 1735689600
    const endTimestamp = 1767225599

    const buySummary = summarizeWrappedGroups(
      stmts.wrappedGroupsBuy.all(String(nation), startTimestamp, endTimestamp)
    )
    const sellSummary = summarizeWrappedGroups(
      stmts.wrappedGroupsSell.all(String(nation), startTimestamp, endTimestamp)
    )
    const buyTot = buySummary.total
    const sellTot = sellSummary.total
    if (buyTot === 0 && sellTot === 0) return { buyTot: 0, sellTot: 0 }

    const earliestBuy = stmts.wrappedEarliestBuy.get(nation, startTimestamp, endTimestamp)
    const earliestSell = stmts.wrappedEarliestSell.get(nation, startTimestamp, endTimestamp)

    const mostExpensiveBuy = stmts.wrappedMostExpensiveBuy.get(nation, startTimestamp, endTimestamp)
    const mostExpensiveSale = stmts.wrappedMostExpensiveSale.get(nation, startTimestamp, endTimestamp)

    // Derived tops unless tied at the top (see summarizeWrappedGroups);
    // the dedicated queries remain the fallback for tied/empty sides.
    const mostTradedCategory =
      buySummary.catTied || !buySummary.cat
        ? stmts.wrappedMostCategoryBuy.get(nation, startTimestamp, endTimestamp) || { rarity: '', count: 0 }
        : { category: buySummary.cat.key, count: buySummary.cat.count }
    const mostTradedCategorySold =
      sellSummary.catTied || !sellSummary.cat
        ? stmts.wrappedMostCategorySell.get(nation, startTimestamp, endTimestamp) || { rarity: '', count: 0 }
        : { category: sellSummary.cat.key, count: sellSummary.cat.count }

    const mostTradedSeason =
      buySummary.seasonTied || !buySummary.season
        ? stmts.wrappedMostSeasonBuy.get(nation, startTimestamp, endTimestamp) || { season: 4, count: 0 }
        : { season: buySummary.season.key, count: buySummary.season.count }
    const mostTradedSeasonSold =
      sellSummary.seasonTied || !sellSummary.season
        ? stmts.wrappedMostSeasonSell.get(nation, startTimestamp, endTimestamp) || { season: 4, count: 0 }
        : { season: sellSummary.season.key, count: sellSummary.season.count }

    res.json({
      buyTot,
      sellTot,
      earliestBuy,
      earliestSell,
      mostExpensiveBuy,
      mostExpensiveSale,
      mostTradedCategory: { rarity: mostTradedCategory.category || '', count: mostTradedCategory.count },
      mostTradedSeason,
      mostTradedCategorySold: {
        rarity: mostTradedCategorySold.category || '',
        count: mostTradedCategorySold.count,
      },
      mostTradedSeasonSold,
    })
  } catch (err) {
    console.error('Error in /trades-wrapped:', err)
    res.status(500).json({ error: err.message })
  }
})

const dailyLimiter = rateLimit({
  windowMs: 24 * 60 * 60 * 1000,
  max: 2,
  message: { error: 'Daily limit exceeded', status: 429 },
})

app.get('/api/daily', dailyLimiter, async (req, res) => {
  try {
    const day = req.query.day

    if (!day || !/^\d{4}-\d{2}-\d{2}$/.test(day)) {
      return res.status(400).json({ error: 'Invalid date format. Expected YYYY-MM-DD.' })
    }

    const startOfDay = Math.floor(new Date(`${day}T00:00:00Z`).getTime() / 1000)
    const endOfDay = startOfDay + 86400

    const query = stmts.dailyTrades.all(day, startOfDay, endOfDay)

    logger.info(
      {
        type: 'api',
        route: 'trades-daily',
        query: day,
        origin: 'api',
      },
      'Trades hit'
    )

    const count = query.length
    return res.json({ trades: query, count: count })
  } catch (error) {
    logger.error(
      {
        type: 'api',
        params: req.query,
        error: error.message,
        origin: 'api',
      },
      'An error occurred on the /daily route'
    )

    return res.status(500).json({ error: error.message })
  }
})

app.get('/api/health', async (req, res) => {
  res.status(200).send()
})

const downloadLimiter = rateLimit({
  windowMs: 24 * 60 * 60 * 1000,
  max: 1,
  message: { error: 'Daily limit exceeded', status: 429 },
})

app.get('/api/download/db', downloadLimiter, (req, res, message) => {
  const filePath = join(__dirname, 'trades.db')
  if (message.destroyed) {
    logger.info('User aborted download request for db')
    return
  }

  const stats = statSync(filePath)

  res.download(filePath, err => {
    if (err) {
      logger.error(
        {
          type: 'api',
          params: req.query,
          origin: 'api',
        },
        `An error occured while downloading the database`
      )
      res.status(404).send('File not found')
    } else {
      logger.info(
        {
          type: 'api',
          size: stats.size,
          origin: 'api',
        },
        'Database downloaded'
      )
    }
  })
})

const validApiKey = process.env.API_KEY

function checkApiKey(req) {
  const apiKey = req.headers['x-api-key']
  if (!apiKey || apiKey !== validApiKey) {
    return false
  }
  return true
}

app.post('/api/insert', async (req, res) => {
  if (!checkApiKey(req)) {
    return res.status(403).send('Forbidden: Invalid API Key')
  }

  const trades = req.body.trades

  try {
    db.transaction(() => {
      let firstRowid = null
      let lastRowid = null
      trades.forEach(trade => {
        const info = stmts.insertTrade.run(
          trade.buyer,
          trade.seller,
          trade.card_id,
          trade.category,
          trade.price,
          trade.season,
          trade.timestamp,
          trade.card_name
        )
        if (firstRowid === null) firstRowid = info.lastInsertRowid
        lastRowid = info.lastInsertRowid
      })

      // Batched replacement for the old per-row INSERT triggers:
      // counter/bucket/meta maintenance for exactly the rows just
      // inserted, in this same transaction (a throw above or in
      // applyBatchCounters rolls back trades, counters and meta
      // together, as the triggers did). An empty batch inserts no
      // rows and applies no delta, as before.
      if (firstRowid !== null) applyBatchCounters(firstRowid, lastRowid, trades.length)

      const current_timestamp = Math.round(Date.now() / 1000)
      const num_rows = stmts.totalRows.get().count
      const new_record = [num_rows, current_timestamp]
  
      stmts.insertRecord.run(new_record)
    })()

    res.status(200).send('Trades inserted successfully')
  } catch (error) {
    logger.error({ error, origin: 'api' }, 'Error inserting trades into database')
    res.status(500).send('Error inserting trades')
  }
})

app.get('/api/latest-timestamp', (req, res) => {
  if (!checkApiKey(req)) {
    return res.status(403).send('Forbidden: Invalid API Key')
  }

  const newestRecord = stmts.latestTimestamp.get()

  if (!newestRecord || !newestRecord.timestamp) {
    return res.json({ sincetime: 1522549492 })
  }

  const sincetime = newestRecord.timestamp + 1
  return res.json({ sincetime })
})

app.listen(port, () => {
  logger.info(`App started and listening on ${port}`)
})

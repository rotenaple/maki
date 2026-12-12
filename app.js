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

const dbPath = process.env.TRADES_DB_PATH || 'trades.db'
const db = new Database(dbPath)
db.pragma('journal_mode = WAL')
db.pragma('synchronous = NORMAL')

db.exec(`
  CREATE INDEX IF NOT EXISTS idx_trades_buyer ON trades (buyer COLLATE NOCASE, timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_seller ON trades (seller COLLATE NOCASE, timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_timestamp ON trades (timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_card_id ON trades (card_id);
  CREATE INDEX IF NOT EXISTS idx_trades_category ON trades (category COLLATE NOCASE);
  CREATE INDEX IF NOT EXISTS idx_trades_season ON trades (season);
  CREATE INDEX IF NOT EXISTS idx_trades_price ON trades (price);
  CREATE INDEX IF NOT EXISTS idx_trades_card_timestamp ON trades (card_id, timestamp);
  -- No seller cover: seller-side volume is a fraction of buyer-side
  -- (~3x fewer rows for the reference nation), so the plain seller
  -- index plus lookups is enough; a cover would cost similar storage.
  CREATE INDEX IF NOT EXISTS idx_trades_buyer_cover ON trades (buyer COLLATE NOCASE, timestamp DESC, seller, card_id, category, price, season, card_name);
`)

const stmts = {
  newestRecord: db.prepare('SELECT * FROM records ORDER BY last_updated DESC LIMIT 1'),
  latestTimestamp: db.prepare('SELECT timestamp FROM trades ORDER BY timestamp DESC LIMIT 1'),
  totalRows: db.prepare('SELECT COUNT(*) AS count FROM trades'),
  insertTrade: db.prepare(`
    INSERT INTO trades (buyer, seller, card_id, category, price, season, timestamp, card_name)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
  `),
  insertRecord: db.prepare('INSERT INTO records (records, last_updated) VALUES (?, ?)'),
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

const warnedOnce = new Set()
function warnOnce(key, msg) {
  if (warnedOnce.has(key)) return
  warnedOnce.add(key)
  logger.warn(msg)
}

const stmtCache = new Map()
function prepareCached(sql) {
  let stmt = stmtCache.get(sql)
  if (!stmt) {
    if (stmtCache.size >= 128) {
      stmtCache.clear()
      warnOnce('stmtcache-clear', 'statement cache full (128): cleared, possible query-shape thrashing')
    }
    stmt = db.prepare(sql)
    stmtCache.set(sql, stmt)
  }
  return stmt
}

// Restart rebuilds counters when the meta fingerprint disagrees;
// value-only UPDATEs do not move the fingerprint and go undetected.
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
    season_buyer_cnt INTEGER NOT NULL DEFAULT 0,
    price_cnt INTEGER NOT NULL DEFAULT 0,
    category_price_cnt INTEGER NOT NULL DEFAULT 0,
    season_price_cnt INTEGER NOT NULL DEFAULT 0,
    season_category_price_cnt INTEGER NOT NULL DEFAULT 0);
  DROP TRIGGER IF EXISTS trg_trade_counts_season;
  CREATE TRIGGER trg_trade_counts_season AFTER INSERT ON trades
  WHEN typeof(NEW.season) IN ('integer', 'real') AND NEW.season = CAST(NEW.season AS INTEGER)
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt) VALUES ('season', CAST(CAST(NEW.season AS INTEGER) AS TEXT), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET season_cnt = season_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_counts_category;
  CREATE TRIGGER trg_trade_counts_category AFTER INSERT ON trades
  WHEN typeof(NEW.category) = 'text'
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt) VALUES ('category', lower(NEW.category), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET category_cnt = category_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_counts_season_category;
  CREATE TRIGGER trg_trade_counts_season_category AFTER INSERT ON trades
  WHEN typeof(NEW.season) IN ('integer', 'real') AND NEW.season = CAST(NEW.season AS INTEGER) AND typeof(NEW.category) = 'text'
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt)
    VALUES ('season_category', CAST(CAST(NEW.season AS INTEGER) AS TEXT) || '|' || lower(NEW.category), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET season_category_cnt = season_category_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_day_buckets;
  CREATE TRIGGER trg_trade_day_buckets AFTER INSERT ON trades
  WHEN typeof(NEW.timestamp) IN ('integer', 'real')
  BEGIN
    INSERT INTO trade_day_buckets (day, cnt) VALUES (CAST(NEW.timestamp / 86400 AS INTEGER), 1)
    ON CONFLICT (day) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET bucket_cnt = bucket_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_meta_cnt;
  CREATE TRIGGER trg_trade_meta_cnt AFTER INSERT ON trades
  BEGIN
    UPDATE trade_meta SET cnt = cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_meta_bad_ts;
  CREATE TRIGGER trg_trade_meta_bad_ts AFTER INSERT ON trades
  WHEN NEW.timestamp IS NOT NULL AND typeof(NEW.timestamp) NOT IN ('integer', 'real')
  BEGIN
    UPDATE trade_meta SET bad_ts_cnt = bad_ts_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_hour_category;
  CREATE TRIGGER trg_trade_hour_category AFTER INSERT ON trades
  WHEN typeof(NEW.timestamp) IN ('integer', 'real') AND typeof(NEW.category) = 'text'
  BEGIN
    INSERT INTO trade_hour_buckets (hour, kind, key, cnt)
    VALUES (CAST(NEW.timestamp / 3600 AS INTEGER), 'category', lower(NEW.category), 1)
    ON CONFLICT (hour, kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET hour_category_cnt = hour_category_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_hour_season;
  CREATE TRIGGER trg_trade_hour_season AFTER INSERT ON trades
  WHEN typeof(NEW.timestamp) IN ('integer', 'real') AND typeof(NEW.season) IN ('integer', 'real') AND NEW.season = CAST(NEW.season AS INTEGER)
  BEGIN
    INSERT INTO trade_hour_buckets (hour, kind, key, cnt)
    VALUES (CAST(NEW.timestamp / 3600 AS INTEGER), 'season', CAST(CAST(NEW.season AS INTEGER) AS TEXT), 1)
    ON CONFLICT (hour, kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET hour_season_cnt = hour_season_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_counts_seller_category;
  CREATE TRIGGER trg_trade_counts_seller_category AFTER INSERT ON trades
  WHEN typeof(NEW.seller) = 'text' AND typeof(NEW.category) = 'text'
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt) VALUES ('seller_category', lower(NEW.seller) || '|' || lower(NEW.category), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET seller_category_cnt = seller_category_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_counts_season_buyer;
  CREATE TRIGGER trg_trade_counts_season_buyer AFTER INSERT ON trades
  WHEN typeof(NEW.season) IN ('integer', 'real') AND NEW.season = CAST(NEW.season AS INTEGER) AND typeof(NEW.buyer) = 'text'
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt) VALUES ('season_buyer', CAST(CAST(NEW.season AS INTEGER) AS TEXT) || '|' || lower(NEW.buyer), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET season_buyer_cnt = season_buyer_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_counts_price;
  CREATE TRIGGER trg_trade_counts_price AFTER INSERT ON trades
  WHEN typeof(NEW.price) IN ('integer', 'real') AND ABS(NEW.price) < 1e15
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt) VALUES ('price', CAST(CAST(ROUND(NEW.price * 100) AS INTEGER) AS TEXT), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET price_cnt = price_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_counts_category_price;
  CREATE TRIGGER trg_trade_counts_category_price AFTER INSERT ON trades
  WHEN typeof(NEW.price) IN ('integer', 'real') AND ABS(NEW.price) < 1e15 AND typeof(NEW.category) = 'text'
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt) VALUES ('category_price', lower(NEW.category) || '|' || CAST(CAST(ROUND(NEW.price * 100) AS INTEGER) AS TEXT), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET category_price_cnt = category_price_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_counts_season_price;
  CREATE TRIGGER trg_trade_counts_season_price AFTER INSERT ON trades
  WHEN typeof(NEW.price) IN ('integer', 'real') AND ABS(NEW.price) < 1e15 AND typeof(NEW.season) IN ('integer', 'real') AND NEW.season = CAST(NEW.season AS INTEGER)
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt) VALUES ('season_price', CAST(CAST(NEW.season AS INTEGER) AS TEXT) || '|' || CAST(CAST(ROUND(NEW.price * 100) AS INTEGER) AS TEXT), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET season_price_cnt = season_price_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_counts_season_category_price;
  CREATE TRIGGER trg_trade_counts_season_category_price AFTER INSERT ON trades
  WHEN typeof(NEW.price) IN ('integer', 'real') AND ABS(NEW.price) < 1e15 AND typeof(NEW.season) IN ('integer', 'real') AND NEW.season = CAST(NEW.season AS INTEGER) AND typeof(NEW.category) = 'text'
  BEGIN
    INSERT INTO trade_counts (kind, key, cnt) VALUES ('season_category_price', CAST(CAST(NEW.season AS INTEGER) AS TEXT) || '|' || lower(NEW.category) || '|' || CAST(CAST(ROUND(NEW.price * 100) AS INTEGER) AS TEXT), 1)
    ON CONFLICT (kind, key) DO UPDATE SET cnt = cnt + 1;
    UPDATE trade_meta SET season_category_price_cnt = season_category_price_cnt + 1 WHERE id = 1;
  END;
  DROP TRIGGER IF EXISTS trg_trade_meta_bad_price;
`)

// Absent per-kind columns get sentinel -1, which matches no real sum,
// so the fingerprint check fails and rebuildMaterialized() runs.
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
  if (!metaColumns.has('price_cnt'))
    db.exec('ALTER TABLE trade_meta ADD COLUMN price_cnt INTEGER NOT NULL DEFAULT -1')
  if (!metaColumns.has('category_price_cnt'))
    db.exec('ALTER TABLE trade_meta ADD COLUMN category_price_cnt INTEGER NOT NULL DEFAULT -1')
  if (!metaColumns.has('season_price_cnt'))
    db.exec('ALTER TABLE trade_meta ADD COLUMN season_price_cnt INTEGER NOT NULL DEFAULT -1')
  if (!metaColumns.has('season_category_price_cnt'))
    db.exec('ALTER TABLE trade_meta ADD COLUMN season_category_price_cnt INTEGER NOT NULL DEFAULT -1')
}

function rebuildMaterialized() {
  // A failed guard lands in that dimension's NULL group only (e.g. a TEXT
  // season still counts toward category and bucket).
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
      CASE WHEN typeof(price) IN ('integer', 'real') AND ABS(price) < 1e15
        THEN CAST(CAST(ROUND(price * 100) AS INTEGER) AS TEXT) END AS pc,
      COUNT(*) AS cnt
    FROM trades
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8;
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
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'price', pc, SUM(cnt) FROM _rebuild_grp
      WHERE pc IS NOT NULL GROUP BY pc;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'category_price', c || '|' || pc, SUM(cnt) FROM _rebuild_grp
      WHERE c IS NOT NULL AND pc IS NOT NULL GROUP BY c, pc;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'season_price', CAST(s AS TEXT) || '|' || pc, SUM(cnt) FROM _rebuild_grp
      WHERE s IS NOT NULL AND pc IS NOT NULL GROUP BY s, pc;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'season_category_price', CAST(s AS TEXT) || '|' || c || '|' || pc, SUM(cnt) FROM _rebuild_grp
      WHERE s IS NOT NULL AND c IS NOT NULL AND pc IS NOT NULL GROUP BY s, c, pc;
    INSERT OR REPLACE INTO trade_meta
      (id, cnt, season_cnt, category_cnt, season_category_cnt, bucket_cnt, bad_ts_cnt,
       hour_category_cnt, hour_season_cnt, seller_category_cnt, season_buyer_cnt,
       price_cnt, category_price_cnt, season_price_cnt, season_category_price_cnt)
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
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE s IS NOT NULL AND bl IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE pc IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE c IS NOT NULL AND pc IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE s IS NOT NULL AND pc IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE s IS NOT NULL AND c IS NOT NULL AND pc IS NOT NULL);
    DROP TABLE temp._rebuild_grp;
  `)
}

function metaFingerprintConsistent() {
  const meta = db
    .prepare(
      'SELECT cnt, season_cnt, category_cnt, season_category_cnt, bucket_cnt, hour_category_cnt, hour_season_cnt, seller_category_cnt, season_buyer_cnt, price_cnt, category_price_cnt, season_price_cnt, season_category_price_cnt FROM trade_meta WHERE id = 1'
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
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'season_buyer'`) &&
    meta.price_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'price'`) &&
    meta.category_price_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'category_price'`) &&
    meta.season_price_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'season_price'`) &&
    meta.season_category_price_cnt ===
      sum(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE kind = 'season_category_price'`)
  )
}

if (!metaFingerprintConsistent()) {
  logger.warn('materialized counters missing or stale (fingerprint mismatch); rebuilding (slow on large databases)')
  rebuildMaterialized()
}

// Exact-price short-circuit set, rebuilt with the counters at startup.
const knownPriceCents = new Set(
  db.prepare("SELECT CAST(key AS INTEGER) AS cents FROM trade_counts WHERE kind = 'price'").all().map(row => row.cents)
)

// Deep seeks assume no non-NULL TEXT timestamps (read from meta).
const metaAfterReconcile = db.prepare('SELECT bad_ts_cnt FROM trade_meta WHERE id = 1').get()
const timestampsNumeric = !!metaAfterReconcile && metaAfterReconcile.bad_ts_cnt === 0

// Filtered seek also requires no NULL timestamps (buckets must
// partition every row).
const stmtMetaSeekGate = db.prepare('SELECT cnt, bucket_cnt, bad_ts_cnt FROM trade_meta WHERE id = 1')
function timestampsClean() {
  const meta = stmtMetaSeekGate.get()
  return !!meta && meta.bad_ts_cnt === 0 && meta.cnt - meta.bucket_cnt - meta.bad_ts_cnt === 0
}

if (!timestampsNumeric)
  logger.warn(
    `unfiltered deep seek disabled: ${metaAfterReconcile?.bad_ts_cnt ?? '?'} rows have non-numeric timestamps`
  )
if (!timestampsClean())
  logger.warn('filtered deep seek disabled: NULL or non-numeric timestamps present (buckets do not partition all rows)')

const streamDb = new Database(dbPath, { readonly: true })

const app = express()
app.set('trust proxy', 1)

const limiter = rateLimit({
  windowMs: 30 * 1000,
  max: 50,
  message: { error: 'Rate limit exceeded', status: 429 },
})

const __filename = fileURLToPath(import.meta.url)
const __dirname = dirname(__filename)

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

const tradeCategories = ['common', 'uncommon', 'rare', 'ultra-rare', 'epic', 'legendary'] // mirrors util/parse.js
const stmtCountLookup = db.prepare('SELECT cnt FROM trade_counts WHERE kind = ? AND key = ?')
const stmtBucketSeek = db.prepare(`
  SELECT day, before_cnt FROM (
    SELECT day, cnt, (SUM(cnt) OVER (ORDER BY day DESC) - cnt) AS before_cnt FROM trade_day_buckets
  ) WHERE before_cnt + cnt > ? ORDER BY before_cnt ASC LIMIT 1`)
const stmtBoundaryRow = db.prepare(`
  SELECT timestamp AS ts, rowid AS rid FROM trades
  WHERE timestamp >= ? AND timestamp < ? ORDER BY timestamp DESC, rowid DESC LIMIT 1 OFFSET ?`)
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
  const priceKeys = filterKeys.filter(k => (k === 'price' || k === 'minprice' || k === 'maxprice') && query[k])
  if (priceKeys.length > 0 && priceKeys.length === filterKeys.length) {
    if (priceKeys.length === 1 && priceKeys[0] === 'price') {
      const v = Number(query.price)
      if (Number.isFinite(v)) {
        const cents = Math.round(v * 100)
        if (Math.abs(v * 100 - cents) < 1e-6) return stmtCountLookup.get('price', String(cents))?.cnt ?? 0
      }
      return undefined
    }
    if (!priceKeys.includes('price')) {
      const loRaw = priceKeys.includes('minprice') ? Number(query.minprice) : null
      const hiRaw = priceKeys.includes('maxprice') ? Number(query.maxprice) : null
      if ((loRaw !== null && !Number.isFinite(loRaw)) || (hiRaw !== null && !Number.isFinite(hiRaw))) return undefined
      const lo = loRaw === null ? null : Math.ceil(loRaw * 100 - 1e-6)
      const hi = hiRaw === null ? null : Math.floor(hiRaw * 100 + 1e-6)
      if (lo !== null && hi !== null && hi < lo) return 0
      const where = [`kind = 'price'`]
      const binds = []
      if (lo !== null) {
        where.push('CAST(key AS INTEGER) >= ?')
        binds.push(lo)
      }
      if (hi !== null) {
        where.push('CAST(key AS INTEGER) <= ?')
        binds.push(hi)
      }
      return prepareCached(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE ${where.join(' AND ')}`).get(...binds).n
    }
  }
  if (priceKeys.length > 0) {
    const otherKeys = filterKeys.filter(k => !priceKeys.includes(k))
    const hasCategory = otherKeys.includes('category')
    const hasSeason = otherKeys.includes('season')
    if (
      otherKeys.length >= 1 &&
      otherKeys.length <= 2 &&
      otherKeys.every(k => k === 'category' || k === 'season') &&
      (!hasCategory || (typeof query.category === 'string' && categoryCode)) &&
      (!hasSeason ||
        (seasonOk &&
          Number.isSafeInteger(seasonNumber) &&
          typeof query.season === 'string' &&
          query.season !== ''))
    ) {
      const kind =
        hasCategory && hasSeason ? 'season_category_price' : hasCategory ? 'category_price' : 'season_price'
      const prefix = hasSeason
        ? hasCategory
          ? `${seasonNumber}|${categoryCode}|`
          : `${seasonNumber}|`
        : `${categoryCode}|`
      if (priceKeys.length === 1 && priceKeys[0] === 'price') {
        const v = Number(query.price)
        if (Number.isFinite(v)) {
          const cents = Math.round(v * 100)
          if (Math.abs(v * 100 - cents) < 1e-6) return stmtCountLookup.get(kind, `${prefix}${cents}`)?.cnt ?? 0
        }
      } else if (!priceKeys.includes('price')) {
        const loRaw = priceKeys.includes('minprice') ? Number(query.minprice) : null
        const hiRaw = priceKeys.includes('maxprice') ? Number(query.maxprice) : null
        if ((loRaw === null || Number.isFinite(loRaw)) && (hiRaw === null || Number.isFinite(hiRaw))) {
          const lo = loRaw === null ? null : Math.ceil(loRaw * 100 - 1e-6)
          const hi = hiRaw === null ? null : Math.floor(hiRaw * 100 + 1e-6)
          if (lo !== null && hi !== null && hi < lo) return 0
          const where = [`kind = ?`, `key >= ?`, `key < ?`]
          const binds = [kind, prefix, prefix + '\x7f']
          if (lo !== null) {
            where.push('CAST(substr(key, ? + 1) AS INTEGER) >= ?')
            binds.push(prefix.length, lo)
          }
          if (hi !== null) {
            where.push('CAST(substr(key, ? + 1) AS INTEGER) <= ?')
            binds.push(prefix.length, hi)
          }
          return prepareCached(`SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_counts WHERE ${where.join(' AND ')}`).get(...binds).n
        }
      }
    }
  }
  return undefined
}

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
  if (!bucket) {
    warnOnce('deep-unfiltered-nobucket', 'deep unfiltered seek found no bucket (offset beyond data): falling back to parse() scan')
    return null
  }
  const dayStart = bucket.day * 86400
  const boundary = stmtBoundaryRow.get(dayStart, dayStart + 86400, offset - bucket.before_cnt)
  if (!boundary) {
    warnOnce('deep-unfiltered-noboundary', 'deep unfiltered seek found no boundary row: falling back to parse() scan')
    return null
  }
  return convertTime(
    prepareCached(`SELECT * FROM trades WHERE (timestamp, rowid) <= (?,?) ORDER BY TIMESTAMP DESC LIMIT ${limit} OFFSET 0`).all(
      boundary.ts,
      boundary.rid
    )
  )
}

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
  // deepPaging() String()-coerces sorts; require strings here so
  // repeated-parameter arrays reach parse()'s error path.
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
  // Negative boundary hours fall back (CAST-hour grouping does not
  // match [hour*3600, +3600) ranges for negative timestamps).
  if (!bucket || bucket.hour < 0 || (asc && bucket.hour === 0)) {
    warnOnce('deep-filtered-nobucket', 'filtered deep seek found no usable bucket: falling back to parse() scan')
    return null
  }
  const hourStart = bucket.hour * 3600
  const within = offset - bucket.before_cnt
  const boundary =
    kind === 'category'
      ? (asc ? stmtHourBoundaryCategoryAsc : stmtHourBoundaryCategory).get(key, hourStart, hourStart + 3600, within)
      : (asc ? stmtHourBoundarySeasonAsc : stmtHourBoundarySeason).get(seasonNumber, hourStart, hourStart + 3600, within)
  if (!boundary) {
    warnOnce('deep-filtered-noboundary', 'filtered deep seek found no boundary row: falling back to parse() scan')
    return null
  }
  const filterSql = kind === 'category' ? '+category COLLATE NOCASE = (?)' : '+season = (?)'
  const sql = `SELECT * FROM trades WHERE ${filterSql} AND (timestamp, rowid) ${asc ? '>=' : '<='} (?,?) ORDER BY TIMESTAMP ${asc ? 'ASC' : 'DESC'} LIMIT ${limit} OFFSET 0`
  return convertTime(prepareCached(sql).all(kind === 'category' ? key : seasonNumber, boundary.ts, boundary.rid))
}

const countResultCache = new Map()
const stmtMetaCnt = db.prepare('SELECT cnt FROM trade_meta WHERE id = 1')

// Pin fallback COUNTs to the most selective equality index
// (cardid > buyer > seller); counting is plan-invariant.
function pinnedCountSql(sql, query) {
  const idx = query.cardid
    ? 'idx_trades_card_timestamp'
    : query.buyer
      ? 'idx_trades_buyer_cover'
      : query.seller
        ? 'idx_trades_seller'
        : null
  return idx ? sql.replace('FROM trades', `FROM trades INDEXED BY ${idx}`) : sql
}

function cachedCount(sqlQuery, query) {
  const sql = pinnedCountSql(sqlQuery[2], query)
  const meta = stmtMetaCnt.get()
  if (!meta) return prepareCached(sql).get(...sqlQuery[1]).total_count
  const key = meta.cnt + '|' + sql + '|' + JSON.stringify(sqlQuery[1])
  let tot = countResultCache.get(key)
  if (tot === undefined) {
    tot = prepareCached(sql).get(...sqlQuery[1]).total_count
    if (countResultCache.size >= 128) {
      countResultCache.clear()
      warnOnce('countcache-clear', 'tradestotal count cache full (128): cleared, possible query-shape thrashing')
    }
    countResultCache.set(key, tot)
  }
  return tot
}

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

const STREAM_MIN_ROWS = 5000
const tradeRowColumns = ['buyer', 'card_id', 'category', 'price', 'season', 'seller', 'timestamp', 'card_name']

async function streamTrades(res, sqlQuery, tot, lastUpdated) {
  const stmt = streamDb.prepare(sqlQuery[0])
  const columns = stmt.columns()
  const useRaw =
    columns.length === tradeRowColumns.length && columns.every((column, i) => column.name === tradeRowColumns[i])
  if (useRaw) stmt.raw(true)
  else warnOnce('stream-nonraw', 'streaming fetch fell back to object iteration (SELECT * column order mismatch)')
  const rows = useRaw ? stmt.iterate(...sqlQuery[1]) : streamDb.prepare(sqlQuery[0]).iterate(...sqlQuery[1])

  // On client abort, finalize the cursor: an abandoned iterate()
  // statement holds the connection's read snapshot and poisons the
  // next write transaction (inserts fail 500 until restart).
  let aborted = false
  const onClose = () => {
    aborted = true
    try {
      rows.return()
    } catch {
    }
  }
  res.once('close', onClose)

  res.status(200)
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  // tot is undefined for filtered queries; res.json omits the count key
  // then, so omit it here too.
  res.write(tot === undefined ? '{"trades":[' : `{"count":${JSON.stringify(tot)},"trades":[`)

  let first = true
  let batch = []
  const flush = async () => {
    if (!batch.length || aborted) return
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
    if (aborted) break
    batch.push(
      useRaw
        ? { buyer: row[0], card_id: row[1], category: row[2], price: row[3], season: row[4], seller: row[5], timestamp: row[6], card_name: row[7] }
        : row
    )
    if (batch.length >= 1000) {
      await flush()
      await new Promise(resolve => setImmediate(() => resolve()))
    }
  }
  await flush()
  res.removeListener('close', onClose)
  try {
    rows.return()
  } catch {
  }
  if (!aborted) res.end(`],"last_updated":${JSON.stringify(lastUpdated)}}`)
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
    const sqlQuery = parse(queryParameters, 50, page, 'count', knownPriceCents)
    const newestRecord = stmts.newestRecord.get()
    let tot = fastCount(req.query)
    if (tot === undefined) {
      const filterKeyList = Object.keys(req.query).filter(key => validParameters.includes(key))
      if (filterKeyList.length > 0)
        warnOnce(
          'fastcount:' + [...filterKeyList].sort().join(','),
          `tradestotal fast path miss for filters [${[...filterKeyList].sort().join(',')}]: falling back to SQL COUNT`
        )
      tot =
        Object.keys(req.query).filter(key => validParameters.includes(key)).length > 0
          ? cachedCount(sqlQuery, req.query)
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
      const sqlQuery = parse(req.query, 50, page, undefined, knownPriceCents)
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
    const sqlQuery = parse(req.query, 1000, undefined, undefined, knownPriceCents)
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
      let matching = fastCount(req.query)
      if (matching === undefined) {
        matching = tot
        if (Object.keys(req.query).filter(key => validParameters.includes(key)).length > 0) {
          const countQuery = parse(req.query, 1000, undefined, 'count', knownPriceCents)
          matching = prepareCached(pinnedCountSql(countQuery[2], req.query)).get(...countQuery[1]).total_count
        }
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
      // Headers already sent: a 500 body cannot follow the streamed
      // prefix, so destroy the socket.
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
      trades.forEach(trade => {
        stmts.insertTrade.run(
          trade.buyer,
          trade.seller,
          trade.card_id,
          trade.category,
          trade.price,
          trade.season,
          trade.timestamp,
          trade.card_name
        )
        knownPriceCents.add(Math.round(trade.price * 100))
      })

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

app.get('/api/records/:nation', limiter, async (req, res) => {
  let { nation } = req.params
  nation = nation.toLowerCase().replaceAll(' ', '_')

  try {
    const trades = db
      .prepare(
        `SELECT * FROM trades WHERE (buyer COLLATE NOCASE = ? OR seller COLLATE NOCASE = ?) AND timestamp BETWEEN ? AND ? ORDER BY timestamp DESC`
      )
      .all(String(nation), String(nation), 1683763200, 1712879999)

    let bank = 0
    const cards = {}

    for (const trade of trades) {
      if (trade.buyer.toLowerCase() === trade.seller.toLowerCase()) continue

      const isBuyer = trade.buyer.toLowerCase() === nation
      const key = `${trade.card_id}-${trade.season}`

      if (isBuyer) {
        bank -= trade.price
        if (!cards[key])
          cards[key] = {
            card_id: trade.card_id,
            card_name: trade.card_name,
            season: trade.season,
            category: trade.category,
            count: 0,
          }
        cards[key].count += 1
      } else {
        bank += trade.price > 10 ? trade.price - (trade.price - 10) * 0.1 : trade.price
        if (!cards[key])
          cards[key] = {
            card_id: trade.card_id,
            card_name: trade.card_name,
            season: trade.season,
            category: trade.category,
            count: 0,
          }
        cards[key].count -= 1
      }
    }

    bank = Math.max(bank, 0)
    const retained = Object.values(cards).filter(c => c.count > 0)

    logger.info(
      {
        type: 'api',
        route: 'records',
        nation,
        tradeCount: trades.length,
        origin: 'api',
      },
      'Records hit'
    )

    res.json({ nation, bank: Math.round(bank * 100) / 100, cards: retained, trades })
  } catch (error) {
    logger.error(
      {
        type: 'api',
        params: req.params,
        error: error.message,
        origin: 'api',
      },
      'An error occurred on the /records/:nation route'
    )
    res.status(500).json({ error: error.message })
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

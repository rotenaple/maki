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
  wrappedBuyCount: db.prepare(
    `SELECT COUNT(*) as buyTot FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ?`
  ),
  wrappedSellCount: db.prepare(
    `SELECT COUNT(*) as sellTot FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ?`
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

// Restart rebuilds counters when the meta fingerprint disagrees;
// value-only UPDATEs do not move the fingerprint and go undetected.
db.exec(`
  CREATE TABLE IF NOT EXISTS trade_counts (
    kind TEXT NOT NULL, key TEXT NOT NULL, cnt INTEGER NOT NULL, PRIMARY KEY (kind, key));
  CREATE TABLE IF NOT EXISTS trade_day_buckets (
    day INTEGER PRIMARY KEY, cnt INTEGER NOT NULL);
  CREATE TABLE IF NOT EXISTS trade_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    cnt INTEGER NOT NULL,
    season_cnt INTEGER NOT NULL,
    category_cnt INTEGER NOT NULL,
    season_category_cnt INTEGER NOT NULL,
    bucket_cnt INTEGER NOT NULL,
    bad_ts_cnt INTEGER NOT NULL);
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
`)

function rebuildMaterialized() {
  // A failed guard lands in that dimension's NULL group only (e.g. a TEXT
  // season still counts toward category and bucket).
  db.exec(`
    DELETE FROM trade_counts;
    DELETE FROM trade_day_buckets;
    DROP TABLE IF EXISTS temp._rebuild_grp;
    CREATE TEMP TABLE _rebuild_grp AS
    SELECT
      CASE WHEN typeof(season) IN ('integer', 'real') AND season = CAST(season AS INTEGER)
        THEN CAST(season AS INTEGER) END AS s,
      CASE WHEN typeof(category) = 'text' THEN lower(category) END AS c,
      CASE WHEN typeof(timestamp) IN ('integer', 'real')
        THEN CAST(timestamp / 86400 AS INTEGER) END AS d,
      CASE WHEN timestamp IS NOT NULL AND typeof(timestamp) NOT IN ('integer', 'real')
        THEN 1 ELSE 0 END AS bad,
      COUNT(*) AS cnt
    FROM trades
    GROUP BY 1, 2, 3, 4;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'season', CAST(s AS TEXT), SUM(cnt) FROM _rebuild_grp WHERE s IS NOT NULL GROUP BY s;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'category', c, SUM(cnt) FROM _rebuild_grp WHERE c IS NOT NULL GROUP BY c;
    INSERT INTO trade_counts (kind, key, cnt)
      SELECT 'season_category', CAST(s AS TEXT) || '|' || c, SUM(cnt) FROM _rebuild_grp
      WHERE s IS NOT NULL AND c IS NOT NULL GROUP BY s, c;
    INSERT INTO trade_day_buckets (day, cnt)
      SELECT d, SUM(cnt) FROM _rebuild_grp WHERE d IS NOT NULL GROUP BY d;
    INSERT OR REPLACE INTO trade_meta
      (id, cnt, season_cnt, category_cnt, season_category_cnt, bucket_cnt, bad_ts_cnt)
    SELECT 1,
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE s IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE c IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE s IS NOT NULL AND c IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE d IS NOT NULL),
      (SELECT COALESCE(SUM(cnt), 0) FROM _rebuild_grp WHERE bad = 1);
    DROP TABLE temp._rebuild_grp;
  `)
}

function metaFingerprintConsistent() {
  const meta = db
    .prepare('SELECT cnt, season_cnt, category_cnt, season_category_cnt, bucket_cnt FROM trade_meta WHERE id = 1')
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
    meta.bucket_cnt === sum('SELECT COALESCE(SUM(cnt), 0) AS n FROM trade_day_buckets')
  )
}

if (!metaFingerprintConsistent()) rebuildMaterialized()

// Deep seeks assume no non-NULL TEXT timestamps (read from meta).
const metaAfterReconcile = db.prepare('SELECT bad_ts_cnt FROM trade_meta WHERE id = 1').get()
const timestampsNumeric = !!metaAfterReconcile && metaAfterReconcile.bad_ts_cnt === 0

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
  return undefined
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
  if (query.sortval && String(query.sortval).toUpperCase() !== 'TIMESTAMP') return null
  if (query.sortorder && String(query.sortorder).toUpperCase() !== 'DESC') return null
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
  return offset >= 100000 ? { limit, offset } : null
}

function deepSeekPage(limit, offset) {
  const bucket = stmtBucketSeek.get(offset)
  if (!bucket) return null
  const dayStart = bucket.day * 86400
  const boundary = stmtBoundaryRow.get(dayStart, dayStart + 86400, offset - bucket.before_cnt)
  if (!boundary) return null
  return convertTime(
    db
      .prepare(`SELECT * FROM trades WHERE (timestamp, rowid) <= (?,?) ORDER BY TIMESTAMP DESC LIMIT ${limit} OFFSET 0`)
      .all(boundary.ts, boundary.rid)
  )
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
          ? prepareCached(sqlQuery[2]).get(...sqlQuery[1]).total_count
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
    const data = prepareCached(sqlQuery[0]).all(...sqlQuery[1])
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
    return res.json({ count: tot, trades: data, last_updated: newestRecord.last_updated })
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

    const { buyTot } = stmts.wrappedBuyCount.get(String(nation), startTimestamp, endTimestamp)
    const { sellTot } = stmts.wrappedSellCount.get(String(nation), startTimestamp, endTimestamp)
    if (buyTot === 0 && sellTot === 0) return { buyTot: 0, sellTot: 0 }

    const earliestBuy = stmts.wrappedEarliestBuy.get(nation, startTimestamp, endTimestamp)
    const earliestSell = stmts.wrappedEarliestSell.get(nation, startTimestamp, endTimestamp)

    const mostExpensiveBuy = stmts.wrappedMostExpensiveBuy.get(nation, startTimestamp, endTimestamp)
    const mostExpensiveSale = stmts.wrappedMostExpensiveSale.get(nation, startTimestamp, endTimestamp)

    const mostTradedCategory = stmts.wrappedMostCategoryBuy.get(nation, startTimestamp, endTimestamp) || { rarity: '', count: 0 }
    const mostTradedCategorySold =
      stmts.wrappedMostCategorySell.get(nation, startTimestamp, endTimestamp) || { rarity: '', count: 0 }

    const mostTradedSeason = stmts.wrappedMostSeasonBuy.get(nation, startTimestamp, endTimestamp) || { season: 4, count: 0 }
    const mostTradedSeasonSold =
      stmts.wrappedMostSeasonSell.get(nation, startTimestamp, endTimestamp) || { season: 4, count: 0 }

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

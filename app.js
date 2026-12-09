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

// Deployment branches may point the database at a mounted data directory
// instead of the working directory. Unset keeps the original behaviour.
const db = new Database(process.env.TRADES_DB_PATH || 'trades.db')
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
  CREATE INDEX IF NOT EXISTS idx_trades_category_timestamp ON trades (category COLLATE NOCASE, timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_season_timestamp ON trades (season, timestamp);
  CREATE INDEX IF NOT EXISTS idx_trades_price_timestamp ON trades (price, timestamp);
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
}

// Every trade price is a multiple of 0.01; remembering which values
// actually occur lets exact-price queries skip the scan when they
// can't match. Kept current by the insert handler below.
const knownPriceCents = new Set(
  db.prepare('SELECT DISTINCT price FROM trades').all().map(row => Math.round(row.price * 100))
)

const app = express()
// Number of proxies between clients and this process. 1 covers the usual
// Cloudflare Tunnel -> cloudflared -> maki path; a deployment that also
// reverse-proxies through an internal Caddy should set 2 (or have Caddy
// overwrite X-Forwarded-For with CF-Connecting-IP and keep 1).
const trustProxyHops = parseInt(process.env.TRUST_PROXY_HOPS || '1', 10)
app.set('trust proxy', Number.isFinite(trustProxyHops) ? trustProxyHops : 1)

// Trusted server-side callers on the same host (e.g. flag-classifier
// reading via the container network) skip the public limits when they
// present the shared secret. Unset secret disables the bypass.
const internalBypass = req =>
  !!process.env.INTERNAL_API_SECRET && req.headers['x-internal-secret'] === process.env.INTERNAL_API_SECRET

const limiter = rateLimit({
  windowMs: 30 * 1000,
  max: 50,
  skip: internalBypass,
  message: { error: 'Rate limit exceeded', status: 429 },
})

const __filename = fileURLToPath(import.meta.url)
const __dirname = dirname(__filename)

app.use(compression())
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
    let tot =
      Object.keys(req.query).filter(key => validParameters.includes(key)).length > 0
        ? db.prepare(sqlQuery[2]).get(...sqlQuery[1]).total_count
        : newestRecord.records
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
    const sqlQuery = parse(req.query, 50, page, undefined, knownPriceCents)
    const data = convertTime(db.prepare(sqlQuery[0]).all(...sqlQuery[1]))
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
  skip: internalBypass,
  message: { error: 'Rate limit exceeded', status: 429 },
})

// Serialize trades in chunks from a single cursor, yielding to the event
// loop between chunks so a large fetch doesn't stall everything else
// while it is assembled. The assembled body is byte-identical to
// JSON.stringify of the row objects.
const TRADE_COLUMNS = 'buyer, seller, card_id, category, price, season, timestamp, card_name'
const SAFE_STRING = /^[^"\\\u0000-\u001f]*$/
const jsonString = v => (v === null || v === undefined ? 'null' : SAFE_STRING.test(v) ? '"' + v + '"' : JSON.stringify(v))
const jsonNumber = v => (v === null || v === undefined || !Number.isFinite(v) ? 'null' : String(v))
function tradeRowJson(r) {
  return `{"buyer":${jsonString(r[0])},"seller":${jsonString(r[1])},"card_id":${jsonNumber(r[2])},"category":${jsonString(r[3])},"price":${jsonNumber(r[4])},"season":${jsonNumber(r[5])},"timestamp":${jsonNumber(r[6])},"card_name":${jsonString(r[7])}}`
}
async function tradesJsonParts(innerSql, params) {
  const parts = []
  let chunk = []
  let first = true
  for (const row of db.prepare(innerSql).raw(true).iterate(...params)) {
    chunk.push((first ? '' : ',') + tradeRowJson(row))
    first = false
    if (chunk.length >= 1000) {
      parts.push(chunk.join(''))
      chunk = []
      await new Promise(resolve => setImmediate(resolve))
    }
  }
  if (chunk.length) parts.push(chunk.join(''))
  return parts
}

app.get('/api/trades', tradesLimiter, async (req, res) => {
  try {
    const sqlQuery = parse(req.query, 1000, undefined, undefined, knownPriceCents)
    const newestRecord = stmts.newestRecord.get()
    const tot =
      Object.keys(req.query).filter(key => validParameters.includes(key)).length > 0
        ? db.prepare(sqlQuery[2]).get(...sqlQuery[1]).count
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
    const innerSql = sqlQuery[0].replace('SELECT *', `SELECT ${TRADE_COLUMNS}`)
    const parts = await tradesJsonParts(innerSql, sqlQuery[1])
    const envelope =
      tot === undefined
        ? `{"trades":[${parts.join('')}],"last_updated":${newestRecord.last_updated}}`
        : `{"count":${tot},"trades":[${parts.join('')}],"last_updated":${newestRecord.last_updated}}`
    return res.set('Content-Type', 'application/json; charset=utf-8').send(envelope)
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
  skip: internalBypass,
  message: { error: 'Rate limit exceeded', status: 429 },
})

app.get('/api/trades-wrapped', wrappedLimiter, async (req, res) => {
  let { nation } = req.query
  nation = nation.toLowerCase().replaceAll(' ', '_')

  try {
    const startTimestamp = 1735689600
    const endTimestamp = 1767225599

    const { buyTot } = db
      .prepare(`SELECT COUNT(*) as buyTot FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ?`)
      .get(String(nation), startTimestamp, endTimestamp)
    const { sellTot } = db
      .prepare(`SELECT COUNT(*) as sellTot FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ?`)
      .get(String(nation), startTimestamp, endTimestamp)
    if (buyTot === 0 && sellTot === 0) return { buyTot: 0, sellTot: 0 }

    const earliestBuy = db
      .prepare(
        `SELECT * FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? ORDER BY timestamp ASC LIMIT 1`
      )
      .get(nation, startTimestamp, endTimestamp)
    const earliestSell = db
      .prepare(
        `SELECT * FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? ORDER BY timestamp ASC LIMIT 1`
      )
      .get(nation, startTimestamp, endTimestamp)

    const mostExpensiveBuy = db
      .prepare(
        `SELECT * FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? ORDER BY price DESC LIMIT 1`
      )
      .get(nation, startTimestamp, endTimestamp)
    const mostExpensiveSale = db
      .prepare(
        `SELECT * FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? ORDER BY price DESC LIMIT 1`
      )
      .get(nation, startTimestamp, endTimestamp)

    const mostTradedCategory = db
      .prepare(
        `SELECT category, COUNT(*) as count FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY category ORDER BY count DESC LIMIT 1`
      )
      .get(nation, startTimestamp, endTimestamp) || { rarity: '', count: 0 }
    const mostTradedCategorySold = db
      .prepare(
        `SELECT category, COUNT(*) as count FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY category ORDER BY count DESC LIMIT 1`
      )
      .get(nation, startTimestamp, endTimestamp) || { rarity: '', count: 0 }

    const mostTradedSeason = db
      .prepare(
        `SELECT season, COUNT(*) as count FROM trades WHERE buyer COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY season ORDER BY count DESC LIMIT 1`
      )
      .get(nation, startTimestamp, endTimestamp) || { season: 4, count: 0 }
    const mostTradedSeasonSold = db
      .prepare(
        `SELECT season, COUNT(*) as count FROM trades WHERE seller COLLATE NOCASE = ? AND timestamp BETWEEN ? AND ? GROUP BY season ORDER BY count DESC LIMIT 1`
      )
      .get(nation, startTimestamp, endTimestamp) || { season: 4, count: 0 }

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

const JUNK_PRICES = { c: 0.01, u: 0.05, r: 0.1, ur: 0.2, e: 0.5, l: 1 }

function medianOf(values) {
  const sorted = [...values].sort((a, b) => a - b)
  const mid = sorted.length >> 1
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2
}

function roundMarketValue(value) {
  return value >= 10 ? Math.round(value) : Math.round(value * 20) / 20
}

// NationStates market value for a card: median price of the most recent
// paid trade from each of the latest 24 directional (seller, buyer)
// pairs, gifts and self-trades excluded. Below 12 pairs NS shows a
// rarity junk price instead of a median.
app.get('/api/card-mv', tradesLimiter, async (req, res) => {
  try {
    const cardid = Number(req.query.cardid)
    if (!Number.isInteger(cardid)) {
      return res.status(400).json({ error: 'Invalid parameter cardid' })
    }
    let season = null
    if (req.query.season !== undefined) {
      season = Number(req.query.season)
      if (!Number.isInteger(season)) {
        return res.status(400).json({ error: 'Invalid parameter season' })
      }
    }
    const seasonCond = season === null ? '' : 'AND season = ?'
    const params = season === null ? [cardid] : [cardid, season]
    const pairs = db
      .prepare(`
        WITH latest AS (
          SELECT buyer, seller, price, timestamp, rowid AS rid,
            ROW_NUMBER() OVER (
              PARTITION BY LOWER(seller), LOWER(buyer),
                CASE WHEN buyer IS NULL OR seller IS NULL OR buyer = '' OR seller = '' THEN rowid END
              ORDER BY timestamp DESC, rowid DESC
            ) AS rn
          FROM trades
          WHERE card_id = ? ${seasonCond}
            AND price > 0
            AND NOT (buyer IS NOT NULL AND seller IS NOT NULL AND LOWER(buyer) = LOWER(seller))
        )
        SELECT buyer, seller, price, timestamp FROM latest
        WHERE rn = 1
        ORDER BY timestamp DESC, rid DESC
        LIMIT 24
      `)
      .all(...params)
    const catRow = db
      .prepare(`SELECT category FROM trades WHERE card_id = ? ${seasonCond} ORDER BY timestamp DESC LIMIT 1`)
      .get(...params)
    const junkPrice = JUNK_PRICES[String(catRow?.category ?? 'c').toLowerCase()] ?? JUNK_PRICES.c
    const median = pairs.length ? medianOf(pairs.map(p => p.price)) : null
    const junkApplied = pairs.length < 12
    logger.info(
      { type: 'api', route: 'card-mv', cardid, season, origin: 'api' },
      'Card MV hit'
    )
    return res.json({
      cardid,
      season,
      mv: junkApplied ? junkPrice : roundMarketValue(median),
      median_price: median,
      junk_price_applied: junkApplied,
      sample_size: pairs.length,
      pairs,
    })
  } catch (error) {
    logger.error(
      { type: 'api', params: req.query, error: error.message, origin: 'api' },
      `An error occured on the /card-mv route`
    )
    return res.status(500).json({ error: error.message })
  }
})

const dailyLimiter = rateLimit({
  windowMs: 24 * 60 * 60 * 1000,
  max: 2,
  skip: internalBypass,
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

    const query = db
      .prepare(
        `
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
      `
      )
      .all(day, startOfDay, endOfDay)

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
  skip: internalBypass,
  message: { error: 'Daily limit exceeded', status: 429 },
})

app.get('/api/download/db', downloadLimiter, (req, res, message) => {
  const filePath = process.env.TRADES_DB_PATH || join(__dirname, 'trades.db')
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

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
    let tot =
      Object.keys(req.query).filter(key => validParameters.includes(key)).length > 0
        ? prepareCached(sqlQuery[2]).get(...sqlQuery[1]).total_count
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
    const sqlQuery = parse(req.query, 50, page)
    const data = convertTime(prepareCached(sqlQuery[0]).all(...sqlQuery[1]))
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

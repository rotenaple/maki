const apiParameters = ['page', 'sortval', 'limit', 'sortorder', 'offset']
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

export function parse(params, limit, page, method, knownPrices) {
  const keys = Object.keys(params)
  const queryParams = []
  const sqlConditions = []
  const categories = ['common', 'uncommon', 'rare', 'ultra-rare', 'epic', 'legendary']
  // Bounded queries stream the timestamp index (see deep seeks in app.js).
  const requestedLimit = params.limit !== undefined ? parseInt(params.limit, 10) : NaN
  const effectiveLimit = Number.isFinite(requestedLimit) ? requestedLimit : parseInt(limit) ? limit : 1000
  const boundedQuery = method !== 'count' && effectiveLimit >= 0
  keys.forEach(param => {
    if (!validParameters.includes(param) && !apiParameters.includes(param)) {
      throw new Error('Invalid parameter ' + param)
    }

    if (!apiParameters.includes(param) && params[param]) {
      let paramValue = params[param]
      if (param === 'category') {
        if (categories.includes(params['category'].toLowerCase().replaceAll(' ', '-'))) {
          paramValue =
            params['category'].toLowerCase().replaceAll(' ', '-') === 'ultra-rare' ? 'ur' : params['category'][0]
          sqlConditions.push(boundedQuery ? `+category COLLATE NOCASE = (?)` : `category COLLATE NOCASE = (?)`)
        }
      } else if (param === 'price' && knownPrices && String(params[param]).toLowerCase() !== 'all') {
        const centsValue = Number(params[param]) * 100
        const cents = Math.round(centsValue)
        if (Number.isFinite(centsValue) && Math.abs(centsValue - cents) < 1e-6 && knownPrices.has(cents)) {
          sqlConditions.push(method === 'count' ? `price = (?)` : `+price = (?)`)
        } else {
          sqlConditions.push(`1 = 0`)
          paramValue = 'all'
        }
      } else if (param === 'minprice') {
        sqlConditions.push(`price >= (?)`)
      } else if (param === 'maxprice') {
        sqlConditions.push(boundedQuery ? `+price <= CAST((?) AS NUMERIC)` : `price <= (?)`)
      } else if (param === 'beforetime') {
        const dateObject = new Date(params.beforetime)
        paramValue = Math.floor(dateObject.getTime() / 1000).toString()
        sqlConditions.push(`timestamp < (?)`)
      } else if (param === 'sincetime') {
        const dateObject = new Date(params.sincetime)
        paramValue = Math.floor(dateObject.getTime() / 1000).toString()
        sqlConditions.push(`timestamp >= (?)`)
      } else {
        const column = param === 'cardid' ? 'card_id' : param
        sqlConditions.push(
          column === 'card_id'
            ? `${column} = (?)`
            : column === 'season' || column === 'price'
              ? `${method === 'count' ? '' : '+'}${column} = (?)`
              : `${column} COLLATE NOCASE = (?)`
        )
      }
      if (param === 'seller' || param === 'buyer') {
        paramValue = paramValue.replaceAll(' ', '_')
      }

      let sqlQuery = 'SELECT * FROM trades'
      if (sqlConditions.length > 0) {
        sqlQuery += ` WHERE ${sqlConditions.join(' AND ')}`
      }
      const bindValue =
        (param === 'season' || param === 'price') && !Number.isNaN(Number(paramValue))
          ? Number(paramValue)
          : paramValue
      if (paramValue.toLowerCase() !== 'all') queryParams.push(bindValue)
    }
  })
  let sqlQuery = `SELECT ${method === 'count' ? 'COUNT(*) AS total_count' : '*'} FROM trades`
  if (sqlConditions.length > 0) {
    sqlQuery += ` WHERE ${sqlConditions.join(' AND ')}`
  }
  const allowedSortColumns = ['TIMESTAMP', 'PRICE', 'SEASON', 'CATEGORY', 'CARD_ID', 'BUYER', 'SELLER']
  const allowedSortOrders = ['ASC', 'DESC']
  const sortVal = allowedSortColumns.includes(params['sortval']?.toUpperCase()) ? params['sortval'].toUpperCase() : 'TIMESTAMP'
  const sortOrder = allowedSortOrders.includes(params['sortorder']?.toUpperCase()) ? params['sortorder'].toUpperCase() : 'DESC'
  sqlQuery += ` ORDER BY ${sortVal} ${sortOrder}`
  limit = params.limit ? params.limit : parseInt(limit) ? limit : 1000
  const offset = params.offset ? parseInt(params.offset) : page ? (page - 1) * limit : 0

  const limitSqlQuery = `${sqlQuery} LIMIT ${limit} OFFSET ${offset}`

  return [limitSqlQuery, queryParams, sqlQuery]
}

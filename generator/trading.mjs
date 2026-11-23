const baseUrl = process.env.TIMEPLUS_URL || 'http://timeplus:3218'
const historyMinutes = Number(process.env.TRADING_HISTORY_MIN) || 30
const stepMs = 100
const liveBatchTicks = 10
const maxLag = 1
const retentionMs = 60 * 60 * 1000
const commitDelayMs = 3000

const instruments = [
    { s: 'AAPL', name: 'Apple', sector: 'Technology', cls: 'Equity', p: 228, d: 2, vol: 0.00008, beta: 0.8, tps: 1.0, lot: 100 },
    { s: 'MSFT', name: 'Microsoft', sector: 'Technology', cls: 'Equity', p: 431, d: 2, vol: 0.00007, beta: 0.7, tps: 0.9, lot: 100 },
    { s: 'NVDA', name: 'NVIDIA', sector: 'Semiconductors', cls: 'Equity', p: 141, d: 2, vol: 0.00014, beta: 1.3, tps: 1.4, lot: 100 },
    { s: 'AMD', name: 'AMD', sector: 'Semiconductors', cls: 'Equity', p: 164, d: 2, vol: 0.00015, beta: 1.2, tps: 1.0, lot: 100 },
    { s: 'TSLA', name: 'Tesla', sector: 'Automotive', cls: 'Equity', p: 352, d: 2, vol: 0.00018, beta: 1.5, tps: 1.4, lot: 100 },
    { s: 'JPM', name: 'JPMorgan', sector: 'Financials', cls: 'Equity', p: 243, d: 2, vol: 0.00006, beta: 0.9, tps: 0.7, lot: 100 },
    { s: 'EURUSD', name: 'Euro / US Dollar', sector: 'Majors', cls: 'FX', p: 1.0845, d: 5, vol: 0.00003, beta: -0.2, tps: 1.6, lot: 100000 },
    { s: 'USDJPY', name: 'US Dollar / Yen', sector: 'Majors', cls: 'FX', p: 154.4, d: 3, vol: 0.00003, beta: 0.2, tps: 1.4, lot: 100000 },
    { s: 'XAUUSD', name: 'Gold', sector: 'Metals', cls: 'Commodity', p: 2701, d: 2, vol: 0.00005, beta: -0.4, tps: 0.8, lot: 1 },
    { s: 'BTCUSD', name: 'Bitcoin', sector: 'Crypto', cls: 'Crypto', p: 90500, d: 2, vol: 0.00022, beta: 1.1, tps: 2.0, lot: 0.01 },
    { s: 'ETHUSD', name: 'Ethereum', sector: 'Crypto', cls: 'Crypto', p: 3120, d: 2, vol: 0.00028, beta: 1.2, tps: 1.6, lot: 0.1 },
]

const sizeBuckets = [
    { bucket: 0, label: 'under 5k', min: 0 },
    { bucket: 1, label: '5k to 20k', min: 5000 },
    { bucket: 2, label: '20k to 60k', min: 20000 },
    { bucket: 3, label: '60k to 120k', min: 60000 },
    { bucket: 4, label: 'over 120k', min: 120000 },
]

const venues = [
    { v: 'NSDQ', lag: 0 },
    { v: 'ARCA', lag: 0 },
    { v: 'BATS', lag: 1 },
]

const pad = (value, width) => String(value).padStart(width, '0')

const formatTime = (ms) => {
    const d = new Date(ms)
    return (
        `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1, 2)}-${pad(d.getUTCDate(), 2)} ` +
        `${pad(d.getUTCHours(), 2)}:${pad(d.getUTCMinutes(), 2)}:${pad(d.getUTCSeconds(), 2)}.${pad(d.getUTCMilliseconds(), 3)}`
    )
}

const parseTime = (text) => Date.parse(`${text.replace(' ', 'T')}Z`)

const gauss = () => {
    let u = 0
    let v = 0
    while (u === 0) u = Math.random()
    while (v === 0) v = Math.random()
    return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v)
}

const round = (value, decimals) => Math.round(value * 10 ** decimals) / 10 ** decimals

const query = async (sql) => {
    const response = await fetch(`${baseUrl}/?default_format=JSONEachRow`, { method: 'POST', body: sql })
    const text = await response.text()
    if (!response.ok) throw new Error(`${sql.slice(0, 80)} -> ${text.slice(0, 300)}`)
    return text
        .split('\n')
        .filter((line) => line.length > 0)
        .map((line) => JSON.parse(line))
}

const ingest = async (stream, columns, data) => {
    for (let i = 0; i < data.length; i += 20000) {
        const response = await fetch(`${baseUrl}/proton/v1/ingest/streams/${stream}`, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ columns, data: data.slice(i, i + 20000) }),
        })
        if (!response.ok) throw new Error(`ingest ${stream} failed with HTTP ${response.status}: ${(await response.text()).slice(0, 200)}`)
    }
}

const regimeAt = (t) => {
    const minute = Math.floor(t / 60000) % 12
    if (minute === 9 || minute === 10) return { vol: 4, spread: 4, impact: 3, flow: 3 }
    if (minute < 4) return { vol: 0.6, spread: 0.8, impact: 0.8, flow: 0.7 }
    return { vol: 1, spread: 1, impact: 1, flow: 1 }
}

const loadResumePoint = async () => {
    // table() lags the live log, so wait for the last writes to become visible before reading the latest time
    await new Promise((resolve) => setTimeout(resolve, commitDelayMs))
    const [{ last }] = await query('SELECT max(_tp_time) AS last FROM table(quotes)')
    const lastMs = parseTime(last)
    if (!(lastMs > Date.now() - retentionMs)) return null
    const mids = await query(
        "SELECT symbol, arg_max((bid + ask) / 2, _tp_time) AS mid FROM table(quotes) WHERE venue = 'NSDQ' GROUP BY symbol",
    )
    return { lastMs, mids: new Map(mids.map((row) => [row.symbol, row.mid])) }
}

export const startTrading = async () => {
    await ingest(
        'instruments',
        ['symbol', 'name', 'sector', 'asset_class', 'position'],
        instruments.map((i, index) => [i.s, i.name, i.sector, i.cls, index]),
    )
    await ingest(
        'size_buckets',
        ['bucket', 'label', 'min_notional'],
        sizeBuckets.map((b) => [b.bucket, b.label, b.min]),
    )

    const resume = await loadResumePoint()
    const state = instruments.map((i) => ({ ...i, mid: resume?.mids.get(i.s) ?? i.p, history: [] }))
    let market = 0

    const tick = (t, out) => {
        const regime = regimeAt(t)
        market = 0.6 * market + 0.00002 * regime.vol * gauss()
        for (const x of state) {
            x.mid *= 1 + x.beta * market + x.vol * regime.vol * gauss()
            x.history.push(x.mid)
            if (x.history.length > maxLag + 1) x.history.shift()
            for (const venue of venues) {
                const vmid = x.history[Math.max(0, x.history.length - 1 - venue.lag)]
                const half = vmid * (0.00007 + 0.0001 * Math.random()) * regime.spread
                const bid = round(vmid - half, x.d)
                const ask = round(vmid + half, x.d)
                out.quotes.push([formatTime(t + venue.lag), x.s, venue.v, bid, ask, round(50 + Math.random() * 400, 0), round(50 + Math.random() * 400, 0)])
                const count = Math.random() < (x.tps * regime.flow * stepMs) / 1000 ? 1 : 0
                for (let k = 0; k < count; k++) {
                    const buy = Math.random() < 0.5 + 0.2 * Math.tanh(market * 60000)
                    const block = Math.random() < 0.04
                    const qty = round(Math.exp(gauss() * 1.1) * x.lot * (block ? 12 : 1), x.lot < 1 ? 3 : 0)
                    const impact = vmid * 0.00004 * regime.impact * Math.sqrt(qty / x.lot) * (0.5 + Math.random())
                    const price = round(buy ? ask + impact : bid - impact, x.d)
                    out.trades.push([formatTime(t + venue.lag + 5 + k), x.s, venue.v, price, qty, buy ? 'buy' : 'sell'])
                }
            }
        }
    }

    const flush = async (out) => {
        out.trades.sort((a, b) => (a[0] < b[0] ? -1 : 1))
        out.quotes.sort((a, b) => (a[0] < b[0] ? -1 : 1))
        await ingest('quotes', ['_tp_time', 'symbol', 'venue', 'bid', 'ask', 'bid_size', 'ask_size'], out.quotes)
        await ingest('trades', ['_tp_time', 'symbol', 'venue', 'price', 'qty', 'side'], out.trades)
    }

    const emptyBatch = () => ({ trades: [], quotes: [] })
    const historyStart = Date.now() - historyMinutes * 60000
    let t = Math.ceil((resume ? Math.max(resume.lastMs + stepMs, historyStart) : historyStart) / stepMs) * stepMs
    let out = emptyBatch()
    while (t < Date.now() - stepMs) {
        tick(t, out)
        t += stepMs
        if (t % 2000 === 0) {
            await flush(out)
            out = emptyBatch()
        }
    }
    await flush(out)
    console.log(`trading history loaded up to ${formatTime(t)}`)

    let batch = emptyBatch()
    let batchTicks = 0
    for (;;) {
        const wait = t + stepMs - Date.now()
        if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait))
        tick(t, batch)
        t += stepMs
        batchTicks += 1
        if (batchTicks < liveBatchTicks) continue
        try {
            await flush(batch)
        } catch (error) {
            console.error(error.message)
        }
        batch = emptyBatch()
        batchTicks = 0
    }
}

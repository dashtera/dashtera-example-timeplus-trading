import { startTrading } from './trading.mjs'

startTrading().catch((err) => {
    console.error(err.message)
    process.exit(1)
})

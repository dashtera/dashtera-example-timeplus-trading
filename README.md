# Timeplus trading dashboard: live execution costs, candles and volatility

A Dashtera example: a simulated market of 11 instruments on 3 venues streams into Timeplus, which joins every trade to the quote in force, builds the candles and compares venues, all live in SQL. The dashboard shows which instruments are jumpy, the price with indicators, what trading costs by order size, and where two venues disagree. A volatile burst comes round every 12 minutes, so there is always something to watch.

https://github.com/user-attachments/assets/190fded9-6752-48ef-a45a-8e861e634043

This repository runs Timeplus, the market simulator and the Dashtera gateway on your own machine with Docker Compose. The gateway is already set up here: it connects your local Timeplus to [Dashtera](https://dashtera.com/), so you don't install anything else. Then build your own dashboard from it, like the one we built, shown above.

## Requirements

- A Dashtera account. You can use the free trial for this: [start at dashtera.com](https://dashtera.com/).
- Docker (Docker Desktop on Windows and macOS, Docker Engine on Linux).

## Get the data into Dashtera

1. **Clone this repository:**

   ```sh
   git clone https://github.com/dashtera/dashtera-example-timeplus-trading.git
   cd dashtera-example-timeplus-trading
   ```

2. **Create a gateway in Dashtera** as described in the [Dashtera documentation](https://docs.dashtera.com/). You only create it on the Dashtera side: the gateway software itself is already in this repository's `docker-compose.yml`, with the Timeplus connection configured. Put the new gateway's Gateway ID and Secret Key in `gateway/config/config.toml`; that links the two.
3. **Start everything:**

   ```sh
   docker compose up -d
   ```

   The first start creates the streams and views, and the simulator fills the last 30 minutes, which takes about a minute. The gateway container connects to Dashtera with your ID and key, and a connection named **Trading desk (Timeplus)** appears under your gateway.

Timeplus is also on `localhost:3218` if you want to try queries in its own client, for example `docker compose exec timeplus proton-client`.

To stop: `docker compose down`. Timeplus keeps its data in memory-backed storage capped at 900 MB, so it uses no disk space and the data is gone when the container stops. After a restart the schema and the live data come back within a minute, and the generator refills the last 30 minutes when you run `docker compose up -d`.

## The data

All data is simulated, so there is no real market data and no licence to worry about. The tickers are labels only. Timeplus keeps one hour of data.

**The market.** AAPL, MSFT, NVDA, AMD, TSLA, JPM, EURUSD, USDJPY, XAUUSD, BTCUSD and ETHUSD trade on three venues, NSDQ, ARCA and BATS. NSDQ and ARCA quote in step, and BATS lags by 100 ms. About 330 quotes and 37 trades arrive per second. All instruments follow a shared market move scaled by their sensitivity, plus their own random move.

**The cycle**, repeated every 12 minutes by the clock (the clock minute modulo 12):

| Minutes | Market | What happens |
| --- | --- | --- |
| 0 to 3 | Calm | Small moves, tight spreads |
| 4 to 8 and 11 | Normal | |
| 9 and 10 | Volatile | 4 times the volatility and spread, 3 times the trading, larger price impact |

Trades fill at the far side of the quote plus a price impact that grows with order size. That is the one place where the model decides the answer, so the dashboard shows how the technique works, not a finding about real markets.

**Streams and views.** Everything the dashboard shows is computed in Timeplus:

| Name | What it is |
| --- | --- |
| `quotes` | `symbol`, `venue`, `bid`, `ask`, `bid_size`, `ask_size` |
| `trades` | `symbol`, `venue`, `price`, `qty`, `side` |
| `instruments` | `symbol`, `name`, `sector`, `asset_class`, `position` (0 to 10) |
| `size_buckets` | `bucket` (0 to 4), `label`, `min_notional` in USD |
| `trades_enriched` | Every trade joined to the quote in force at that moment and to `instruments`, with `bid`, `ask`, `mid` and `slippage_bps` |
| `venue_gap` | `symbol` and `gap_bps`: NSDQ bid against BATS ask in basis points |
| `ohlc_1s`, `ohlc_1m` | `symbol`, `open`, `high`, `low`, `close`, `volume`, `turnover`, `trades` |

`slippage_bps` is what a trade paid compared with the midpoint of the quote in force, in basis points (1 bps is 0.01 percent), signed so that positive always means the trader paid more. Every stream has `_tp_time`, the event time.

## Starter queries

Create these as **Real-time monitoring** queries on the **Trading desk (Timeplus)** connection. The `SETTINGS seek_to` part makes Timeplus replay the recent past first and then keep following live, so a chart opens full.

**Venue gap as a line chart:**

```sql
SELECT _tp_time AS time, gap_bps FROM venue_gap WHERE symbol = 'BTCUSD' SETTINGS seek_to = '-5m'
```

Use a Line Chart with `time` on X and `gap_bps` on Y.

**Candles for one instrument:**

```sql
SELECT _tp_time AS time, open, high, low, close, volume FROM ohlc_1s WHERE symbol = 'NVDA' SETTINGS seek_to = '-10m'
```

Use a Trader panel: `time` as Date, then Open, High, Low, Close and Volume to their slots. Indicators are added from the panel's toolbar.

**Slippage per trade, sized by order size:**

```sql
SELECT _tp_time AS time, slippage_bps, qty FROM trades_enriched WHERE symbol = 'NVDA' SETTINGS seek_to = '-10m'
```

Use a Line Chart with a Point series: `time` on X, `slippage_bps` on Y and `qty` as Size.

## How we built ours

One tab with four panels, from four datasets.

**The Timeplus techniques behind it:**

- **A streaming ASOF join** matches each trade to the quote in force at its time and the same instrument and venue, and joins the result to the reference stream `instruments`. It runs continuously as a materialized view, so every trade is enriched once.
- **A second ASOF join** compares NSDQ with BATS for the same instrument, which is where the venue gap comes from.
- **Materialized views build the candles once**, and the one-minute candles are built from the one-second ones. Dashtera only reads them.
- **`SETTINGS seek_to`** replays recent history and keeps following live in one query.
- **Windows:** `tumble` for fixed windows and `hop` for sliding ones.

**Datasets**, all real-time queries on one connection:

Volatility matrix, turned into a matrix by ticking "Convert Data to Matrix Format". One row per second, one column per instrument, on a log scale so quiet periods still show detail:

```sql
SELECT window_start AS time,
  log(1 + max_if((high - low) / close * 10000, symbol = 'AAPL')) AS `AAPL`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'MSFT')) AS `MSFT`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'NVDA')) AS `NVDA`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'AMD')) AS `AMD`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'TSLA')) AS `TSLA`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'JPM')) AS `JPM`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'EURUSD')) AS `EURUSD`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'USDJPY')) AS `USDJPY`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'XAUUSD')) AS `XAUUSD`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'BTCUSD')) AS `BTCUSD`,
  log(1 + max_if((high - low) / close * 10000, symbol = 'ETHUSD')) AS `ETHUSD`
FROM tumble(ohlc_1s, 1s) GROUP BY window_start, window_end SETTINGS seek_to = '-10m'
```

NVDA OHLC:

```sql
SELECT _tp_time AS time, open, high, low, close, volume FROM ohlc_1s WHERE symbol = 'NVDA' SETTINGS seek_to = '-10m'
```

Slippage surface, also a matrix. One row per second, one column per order-size bucket (under 5k, 5k to 20k, 20k to 60k, 60k to 120k and over 120k USD), each a 10 second sliding average for equities:

```sql
SELECT window_start AS time,
  avg_if(slippage_bps, price * qty < 5000) AS `<5k`,
  avg_if(slippage_bps, price * qty >= 5000 AND price * qty < 20000) AS `5k-20k`,
  avg_if(slippage_bps, price * qty >= 20000 AND price * qty < 60000) AS `20k-60k`,
  avg_if(slippage_bps, price * qty >= 60000 AND price * qty < 120000) AS `60k-120k`,
  avg_if(slippage_bps, price * qty >= 120000) AS `>120k`
FROM hop(trades_enriched, 1s, 10s) WHERE asset_class = 'Equity' GROUP BY window_start, window_end SETTINGS seek_to = '-5m'
```

Venue gap BTC:

```sql
SELECT _tp_time AS time, gap_bps FROM venue_gap WHERE symbol = 'BTCUSD' SETTINGS seek_to = '-5m'
```

**Panels:**

| Panel | Dashtera feature | Dataset |
| --- | --- | --- |
| Price swing per second, 11 instruments | Heatmap Scrolling Grid on the matrix, with a palette | Volatility matrix |
| NVDA 1 s candles | Trader panel, with Bollinger Bands, volume and RSI added from the toolbar | NVDA OHLC |
| Overpay vs fair price by order size | Surface Scrolling Grid on the matrix, with the default palette fill | Slippage surface |
| BTC cross-venue gap | Line Chart | Venue gap BTC |

The heatmap rows and the surface size axis are labelled with the column names of the matrix. That is why the queries quote their column aliases (`` AS `AAPL` ``, `` AS `<5k` ``): the alias is the label. In the axis settings of both charts, "Category ticks" is set to "Use data headers". Dashtera draws a label for each row when there is room and skips some on a short chart.

## Ideas for your own version

- **Slippage by sector.** One line per sector, from the enriched trades:

  ```sql
  SELECT window_start AS time,
    avg_if(slippage_bps, sector = 'Semiconductors') AS semis,
    avg_if(slippage_bps, sector = 'Crypto') AS crypto,
    avg_if(slippage_bps, sector = 'Technology') AS tech
  FROM tumble(trades_enriched, 10s) GROUP BY window_start, window_end SETTINGS seek_to = '-10m'
  ```

- **Venue disagreement per instrument**, as a heatmap. Tick "Convert Data to Matrix Format" for a matrix, then use a Heatmap Scrolling Grid and set "Category ticks" to "Use data headers" on its Y axis, so the rows are named:

  ```sql
  SELECT window_start AS time,
    avg_if(abs(gap_bps), symbol = 'BTCUSD') AS `BTCUSD`,
    avg_if(abs(gap_bps), symbol = 'ETHUSD') AS `ETHUSD`,
    avg_if(abs(gap_bps), symbol = 'NVDA') AS `NVDA`
  FROM tumble(venue_gap, 5s) GROUP BY window_start, window_end SETTINGS seek_to = '-10m'
  ```

- **Other indicators** on the candles: moving averages, MACD or the money flow oscillators, all from the Trader panel's indicator search.
- **A one-minute view**, from `ohlc_1m`, for a longer history.
- **Your own instruments**: add rows to `instruments` and to the `instruments` list in `generator/trading.mjs`.

## Troubleshooting

- See what the containers are doing: `docker compose logs timeplus`, `docker compose logs generator` and `docker compose logs gateway`. The generator prints `trading history loaded` when it has filled the history.
- For gateway problems, see the troubleshooting section of the [Dashtera documentation](https://docs.dashtera.com/).
- A chart opens empty: the query needs `SETTINGS seek_to = '-10m'` (or another window). Without it Timeplus only sends rows that arrive after the chart opens.
- Check that data arrives:

  ```sh
  docker compose exec timeplus proton-client --query "SELECT count() FROM table(trades_enriched)"
  ```

- To start over with an empty database: `docker compose down`, then `docker compose up -d`. Nothing is stored on disk.

## Licence

The files in this repository are released under the MIT licence, see [LICENSE](LICENSE). All data is generated by the simulator in `generator/`, so there is no third-party data or attribution.

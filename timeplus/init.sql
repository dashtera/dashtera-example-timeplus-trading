CREATE STREAM IF NOT EXISTS instruments(
    symbol string,
    name string,
    sector string,
    asset_class string,
    position int32
)
PRIMARY KEY symbol
SETTINGS mode = 'versioned_kv';

CREATE STREAM IF NOT EXISTS size_buckets(
    bucket int32,
    label string,
    min_notional float64
)
PRIMARY KEY bucket
SETTINGS mode = 'versioned_kv';

CREATE STREAM IF NOT EXISTS trades(
    symbol low_cardinality(string),
    venue low_cardinality(string),
    price float64,
    qty float64,
    side low_cardinality(string)
)
TTL to_datetime(_tp_time) + INTERVAL 1 HOUR
SETTINGS logstore_retention_ms = 3600000, logstore_codec = 'zstd', old_parts_lifetime = 30;

CREATE STREAM IF NOT EXISTS quotes(
    symbol low_cardinality(string),
    venue low_cardinality(string),
    bid float64,
    ask float64,
    bid_size float64,
    ask_size float64
)
TTL to_datetime(_tp_time) + INTERVAL 1 HOUR
SETTINGS logstore_retention_ms = 3600000, logstore_codec = 'zstd', old_parts_lifetime = 30;

CREATE STREAM IF NOT EXISTS trades_enriched(
    symbol low_cardinality(string),
    venue low_cardinality(string),
    side low_cardinality(string),
    price float64,
    qty float64,
    bid float64,
    ask float64,
    mid float64,
    slippage_bps float64,
    sector string,
    asset_class string
)
TTL to_datetime(_tp_time) + INTERVAL 1 HOUR
SETTINGS logstore_retention_ms = 3600000, logstore_codec = 'zstd', old_parts_lifetime = 30;

CREATE STREAM IF NOT EXISTS venue_gap(
    symbol low_cardinality(string),
    gap_bps float64
)
TTL to_datetime(_tp_time) + INTERVAL 1 HOUR
SETTINGS logstore_retention_ms = 3600000, logstore_codec = 'zstd', old_parts_lifetime = 30;

CREATE STREAM IF NOT EXISTS ohlc_1s(
    symbol low_cardinality(string),
    open float64,
    high float64,
    low float64,
    close float64,
    volume float64,
    turnover float64,
    trades uint64
)
TTL to_datetime(_tp_time) + INTERVAL 1 HOUR
SETTINGS logstore_retention_ms = 3600000, logstore_codec = 'zstd', old_parts_lifetime = 30;

CREATE STREAM IF NOT EXISTS ohlc_1m(
    symbol low_cardinality(string),
    open float64,
    high float64,
    low float64,
    close float64,
    volume float64,
    turnover float64,
    trades uint64
)
TTL to_datetime(_tp_time) + INTERVAL 1 HOUR
SETTINGS logstore_retention_ms = 3600000, logstore_codec = 'zstd', old_parts_lifetime = 30;

CREATE MATERIALIZED VIEW IF NOT EXISTS trades_enriched_mv INTO trades_enriched AS
SELECT t._tp_time AS _tp_time, t.symbol AS symbol, t.venue AS venue, t.side AS side, t.price AS price, t.qty AS qty,
    q.bid AS bid, q.ask AS ask, (q.bid + q.ask) / 2 AS mid,
    if(t.side = 'buy', 1, -1) * (t.price - (q.bid + q.ask) / 2) / ((q.bid + q.ask) / 2) * 10000 AS slippage_bps,
    i.sector AS sector, i.asset_class AS asset_class
FROM trades AS t
ASOF JOIN quotes AS q ON t.symbol = q.symbol AND t.venue = q.venue AND t._tp_time >= q._tp_time
JOIN instruments AS i ON t.symbol = i.symbol
SETTINGS keep_versions = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS venue_gap_mv INTO venue_gap AS
SELECT a._tp_time AS _tp_time, a.symbol AS symbol, (a.bid - b.ask) / ((a.bid + b.ask) / 2) * 10000 AS gap_bps
FROM (SELECT * FROM quotes WHERE venue = 'NSDQ') AS a
ASOF JOIN (SELECT * FROM quotes WHERE venue = 'BATS') AS b ON a.symbol = b.symbol AND a._tp_time >= b._tp_time
SETTINGS keep_versions = 100;

CREATE MATERIALIZED VIEW IF NOT EXISTS ohlc_1s_mv INTO ohlc_1s AS
SELECT window_start AS _tp_time, symbol, earliest(price) AS open, max(price) AS high, min(price) AS low,
    latest(price) AS close, sum(qty) AS volume, sum(price * qty) AS turnover, count() AS trades
FROM tumble(trades, 1s)
GROUP BY window_start, window_end, symbol;

CREATE MATERIALIZED VIEW IF NOT EXISTS ohlc_1m_mv INTO ohlc_1m AS
SELECT window_start AS _tp_time, symbol, earliest(open) AS open, max(high) AS high, min(low) AS low,
    latest(close) AS close, sum(volume) AS volume, sum(turnover) AS turnover, sum(trades) AS trades
FROM tumble(ohlc_1s, 1m)
GROUP BY window_start, window_end, symbol;

-- Reference rows, so a restarted Timeplus gets them back together with the streams
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('AAPL', 'Apple', 'Technology', 'Equity', 0);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('MSFT', 'Microsoft', 'Technology', 'Equity', 1);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('NVDA', 'NVIDIA', 'Semiconductors', 'Equity', 2);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('AMD', 'AMD', 'Semiconductors', 'Equity', 3);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('TSLA', 'Tesla', 'Automotive', 'Equity', 4);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('JPM', 'JPMorgan', 'Financials', 'Equity', 5);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('EURUSD', 'Euro / US Dollar', 'Majors', 'FX', 6);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('USDJPY', 'US Dollar / Yen', 'Majors', 'FX', 7);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('XAUUSD', 'Gold', 'Metals', 'Commodity', 8);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('BTCUSD', 'Bitcoin', 'Crypto', 'Crypto', 9);
INSERT INTO instruments (symbol, name, sector, asset_class, position) VALUES ('ETHUSD', 'Ethereum', 'Crypto', 'Crypto', 10);
INSERT INTO size_buckets (bucket, label, min_notional) VALUES (0, 'under 5k', 0);
INSERT INTO size_buckets (bucket, label, min_notional) VALUES (1, '5k to 20k', 5000);
INSERT INTO size_buckets (bucket, label, min_notional) VALUES (2, '20k to 60k', 20000);
INSERT INTO size_buckets (bucket, label, min_notional) VALUES (3, '60k to 120k', 60000);
INSERT INTO size_buckets (bucket, label, min_notional) VALUES (4, 'over 120k', 120000);

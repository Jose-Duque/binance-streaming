-- 1) Candles das últimas 6 horas (gráfico de linha/candle por símbolo)
SELECT symbol, window_start, open, high, low, close, vwap, volume
FROM workspace.binance_gold.ohlc_1m
WHERE window_start >= current_timestamp() - INTERVAL 6 HOURS
ORDER BY symbol, window_start;

-- 2) Volume financeiro por hora
SELECT symbol, date_trunc('HOUR', window_start) AS hora, SUM(quote_volume) AS volume_usdt, SUM(trade_count) AS trades
FROM workspace.binance_gold.ohlc_1m
WHERE window_start >= current_timestamp() - INTERVAL 24 HOURS
GROUP BY symbol, date_trunc('HOUR', window_start)
ORDER BY hora;

-- 3) Pressão compradora (% do volume agredido na compra)
SELECT symbol, date_trunc('HOUR', window_start) AS hora,
       ROUND(100 * SUM(taker_buy_volume) / SUM(volume), 2) AS pct_compra_agressora
FROM workspace.binance_gold.ohlc_1m
WHERE window_start >= current_timestamp() - INTERVAL 24 HOURS
GROUP BY symbol, date_trunc('HOUR', window_start)
ORDER BY hora;

-- 4) Frescor dos dados (monitorar atraso do pipeline)
SELECT symbol, MAX(window_start) AS ultimo_candle,
       timestampdiff(MINUTE, MAX(window_start), current_timestamp()) AS atraso_min
FROM workspace.binance_gold.ohlc_1m
GROUP BY symbol;
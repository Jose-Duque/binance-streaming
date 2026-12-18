import asyncio
import json
import logging
import os
import signal
import time

import websockets
from confluent_kafka import KafkaException, Producer

# --- Config ---------------------------------------------------------------
# Não use hardcoded: leia do ambiente (12-factor).
WS_URL = os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
SYMBOLS = [s.strip().upper() for s in os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT").split(",") if s.strip()]
TOPIC_TRADES = os.getenv("TOPIC_TRADES", "trades.raw")
TOPIC_TICKER = os.getenv("TOPIC_TICKER", "ticker.raw")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

# --- Log ------------------------------------------------------------------
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("binance-producer")

# --- Rotas ----------------------------------------------------------------
# Cada evento ("e") da Binance mapeia para (tópico, função de normalização).
ROUTES = {
    "trade": (TOPIC_TRADES, None),   # preenchido abaixo, após definir as funções
    "24hrTicker": (TOPIC_TICKER, None),
}

def build_url():
    streams = "/".join(f"{s.lower()}@trade" for s in SYMBOLS) + "/" + "/".join(
        f"{s.lower()}@ticker" for s in SYMBOLS
    )
    return f"{WS_URL}/stream?streams={streams}"

def now_ms():
    return int(time.time() * 1000)

def normalize_trade(d):
    return {
        "event_type": "trade",
        "event_time": d["E"],
        "symbol": d["s"],
        "trade_id": d["t"],
        "price": d["p"],
        "quantity": d["q"],
        "trade_time": d["T"],
        "is_buyer_maker": d["m"],
        "ingested_at": now_ms(),
    }

def normalize_ticker(d):
    return {
        "event_type": "ticker",
        "event_time": d["E"],
        "symbol": d["s"],
        "price_change": d["p"],
        "price_change_pct": d["P"],
        "last_price": d["c"],
        "open_price": d["o"],
        "high_price": d["h"],
        "low_price": d["l"],
        "base_volume": d["v"],
        "quote_volume": d["q"],
        "trade_count": d["n"],
        "ingested_at": now_ms(),
    }

# Preenche as funções nas rotas (após defini-las)
ROUTES["trade"] = (TOPIC_TRADES, normalize_trade)
ROUTES["24hrTicker"] = (TOPIC_TICKER, normalize_ticker)

def publish(producer, topic, payload):
    key = payload["symbol"].encode()
    producer.produce(
        topic,
        key=key,
        value=json.dumps(payload).encode(),
        on_delivery=on_delivery,
    )
    producer.poll(0)

def on_delivery(err, msg):
    if err is not None:
        log.error("falha ao entregar: %s", err)

async def stream(producer, stop):
    backoff = 1
    while not stop.is_set():
        url = build_url()
        try:
            log.info("conectando em %s", url)
            async with websockets.connect(url, ping_interval=20, ping_timeout=60, max_queue=10_000) as ws:
                backoff = 1
                async for raw in ws:
                    data = json.loads(raw).get("data", {})
                    route = ROUTES.get(data.get("e"))
                    if route is None:
                        continue
                    topic, normalize = route
                    publish(producer, topic, normalize(data))
                    if stop.is_set():
                        break
        except (websockets.WebSocketException, OSError, KafkaException) as exc:
            log.warning("conexão perdida (%s), reconectando em %ss", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

async def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "binance-producer",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 50,
        "batch.size": 131072,
        "delivery.timeout.ms": 120000,
    })
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    task = asyncio.create_task(stream(producer, stop))
    await stop.wait()
    task.cancel()
    log.info("encerrando, enviando mensagens pendentes")
    producer.flush(15)

if __name__ == "__main__":
    asyncio.run(main())
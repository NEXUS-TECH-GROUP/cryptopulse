import csv
import json
import os
import socket
import time
from datetime import datetime, timezone
import pika
import psycopg2
import redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server

WORKER_ID = socket.gethostname()
USD_TO_PKR = float(os.getenv("USD_TO_PKR", "278.50"))
REDIS_CHANNEL = os.getenv("REDIS_CHANNEL", "market_ticks_channel")
MAX_RETRIES = 3

BATCHES_PROCESSED = Counter(
    "cryptopulse_worker_batches_processed_total",
    "Total batches processed by worker",
    ["worker_id", "status"],
)
DLQ_SENT = Counter(
    "cryptopulse_worker_dlq_total",
    "Total batches routed to DLQ",
    ["worker_id"],
)
BATCH_LATENCY = Histogram(
    "cryptopulse_worker_batch_duration_seconds",
    "Batch processing latency",
    ["worker_id"],
)
ACTIVE_WORKERS = Gauge(
    "cryptopulse_worker_up",
    "Worker liveness gauge",
    ["worker_id"],
)
ACTIVE_WORKERS.labels(worker_id=WORKER_ID).set(1)


def get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "cryptopulse"),
        user=os.getenv("POSTGRES_USER", "pulseuser"),
        password=os.getenv("POSTGRES_PASS", "pulsepass"),
    )


def get_redis_client():
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
    )


def parse_iso_utc(ts_val):
    if ts_val is None or ts_val == "":
        raise ValueError("Missing timestamp")
    if isinstance(ts_val, (int, float)):
        return datetime.fromtimestamp(
            ts_val / 1000.0 if ts_val > 1e12 else ts_val,
            tz=timezone.utc,
        )
    dt = datetime.fromisoformat(str(ts_val).strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compute_liquidity_tier(volume_usd: float) -> str:
    if volume_usd >= 1_000_000_000:
        return "HIGH"
    if volume_usd >= 100_000_000:
        return "MEDIUM"
    return "LOW"


def compute_momentum_signal(change_pct: float) -> str:
    if change_pct > 2.0:
        return "BULLISH"
    if change_pct < -2.0:
        return "BEARISH"
    return "NEUTRAL"


def extract_records(source: str, raw_path: str, fx_rate: float):
    if fx_rate <= 0:
        raise ValueError("Invalid USD_TO_PKR rate")

    rows = []

    if source == "coingecko":
        with open(raw_path, "r", encoding="utf-8") as f:
            payload = json.load(f)
        if not isinstance(payload, list) or len(payload) == 0:
            raise ValueError("CoinGecko payload must be a non-empty list")

        for item in payload:
            sym = str(item.get("symbol", "")).upper().strip()
            if "current_price" not in item or item["current_price"] is None:
                raise ValueError("Missing current_price in CoinGecko record")
            if "last_updated" not in item or not item["last_updated"]:
                raise ValueError("Missing last_updated in CoinGecko record")

            price_usd = float(item["current_price"])
            vol_usd = float(item.get("total_volume") if item.get("total_volume") is not None else 0.0)
            chg_24h = float(
                item.get("price_change_percentage_24h")
                if item.get("price_change_percentage_24h") is not None
                else 0.0
            )
            recorded_at = parse_iso_utc(item["last_updated"])

            if not sym or price_usd <= 0 or vol_usd < 0:
                raise ValueError("Invalid CoinGecko numeric/symbol values")

            rows.append((sym, source, recorded_at, price_usd, vol_usd, chg_24h))

    elif source == "coincap":
        with open(raw_path, "r", encoding="utf-8") as f:
            payload = json.load(f)
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list) or len(payload["data"]) == 0:
            raise ValueError("CoinCap payload missing non-empty data list")

        ts_utc = parse_iso_utc(
            payload.get("timestamp", datetime.now(timezone.utc).timestamp() * 1000)
        )
        for item in payload["data"]:
            sym = str(item.get("symbol", "")).upper().strip()
            if "priceUsd" not in item or item["priceUsd"] is None:
                raise ValueError("Missing priceUsd in CoinCap record")

            price_usd = float(item["priceUsd"])
            vol_usd = float(item.get("volumeUsd24Hr") if item.get("volumeUsd24Hr") is not None else 0.0)
            chg_24h = float(
                item.get("changePercent24Hr") if item.get("changePercent24Hr") is not None else 0.0
            )

            if not sym or price_usd <= 0 or vol_usd < 0:
                raise ValueError("Invalid CoinCap numeric/symbol values")

            rows.append((sym, source, ts_utc, price_usd, vol_usd, chg_24h))

    elif source == "csv_inbox":
        with open(raw_path, "r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            if not reader.fieldnames:
                raise ValueError("CSV missing headers")
            required_cols = {"asset_symbol", "fill_price_usd", "quantity_base", "recorded_at"}
            if not required_cols.issubset(set(c.strip() for c in reader.fieldnames)):
                raise ValueError(f"CSV missing required columns: {required_cols}")

            for item in reader:
                sym = str(item.get("asset_symbol", "")).upper().strip()
                src = str(item.get("source") or source).strip()
                price_usd = float(item["fill_price_usd"])
                qty = float(item["quantity_base"])
                recorded_at = parse_iso_utc(item["recorded_at"])

                if not sym or not src or price_usd <= 0 or qty <= 0:
                    raise ValueError("Invalid CSV row values")

                vol_usd = price_usd * qty
                rows.append((sym, src, recorded_at, price_usd, vol_usd, 0.0))

        if len(rows) == 0:
            raise ValueError("CSV contains no data rows")

    else:
        raise ValueError(f"Unsupported source: {source}")

    # Intra-batch deduplication on (asset_symbol, source, recorded_at)
    deduped = {}
    for sym, src, rec_at, price_usd, vol_usd, chg_24h in rows:
        key = (sym, src, rec_at)
        deduped[key] = (
            sym,
            src,
            rec_at,
            round(price_usd, 6),
            round(price_usd * fx_rate, 2),
            round(vol_usd / 1_000_000.0, 4),
            round(chg_24h, 4),
            compute_liquidity_tier(vol_usd),
            compute_momentum_signal(chg_24h),
        )

    return list(deduped.values())


def update_batch_state(pg_conn, batch_id: str, status: str, attempts: int):
    with pg_conn:
        with pg_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batches
                SET status = %s, attempts = %s, updated_at = NOW()
                WHERE batch_id = %s
                """,
                (status, attempts, batch_id),
            )


def process_message(ch, method, properties, body, pg_conn, r_client):
    start_t = time.time()
    msg = json.loads(body.decode("utf-8"))
    batch_id = msg["batch_id"]
    source = msg["source"]
    raw_path = msg["raw_path"]
    fx_rate = float(msg.get("usd_to_pkr", USD_TO_PKR))
    attempt = int(msg.get("attempt", 1))

    update_batch_state(pg_conn, batch_id, "processing", attempt)

    try:
        records = extract_records(source, raw_path, fx_rate)

        with pg_conn:
            with pg_conn.cursor() as cur:
                for rec in records:
                    cur.execute(
                        """
                        INSERT INTO market_ticks (
                            asset_symbol, source, recorded_at, price_usd, price_pkr,
                            volume_m_usd, change_24h_pct, liquidity_tier, momentum_signal
                        )
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (asset_symbol, source, recorded_at)
                        DO UPDATE SET
                            price_usd = EXCLUDED.price_usd,
                            price_pkr = EXCLUDED.price_pkr,
                            volume_m_usd = EXCLUDED.volume_m_usd,
                            change_24h_pct = EXCLUDED.change_24h_pct,
                            liquidity_tier = EXCLUDED.liquidity_tier,
                            momentum_signal = EXCLUDED.momentum_signal,
                            ingested_at = NOW()
                        """,
                        rec,
                    )

        update_batch_state(pg_conn, batch_id, "done", attempt)
        ch.basic_ack(delivery_tag=method.delivery_tag)

        for rec in records:
            event = {
                "batch_id": batch_id,
                "asset_symbol": rec[0],
                "source": rec[1],
                "recorded_at": rec[2].isoformat(),
                "price_usd": rec[3],
                "price_pkr": rec[4],
                "volume_m_usd": rec[5],
                "change_24h_pct": rec[6],
                "liquidity_tier": rec[7],
                "momentum_signal": rec[8],
            }
            r_client.publish(REDIS_CHANNEL, json.dumps(event))

        BATCHES_PROCESSED.labels(worker_id=WORKER_ID, status="success").inc()
        BATCH_LATENCY.labels(worker_id=WORKER_ID).observe(time.time() - start_t)
        print(f"[{WORKER_ID}] Committed {batch_id} ({len(records)} rows)")

    except Exception as exc:
        print(f"[{WORKER_ID}] Error on {batch_id} (attempt {attempt}): {exc}")
        try:
            pg_conn.rollback()
        except Exception:
            pass

        if attempt < MAX_RETRIES:
            update_batch_state(pg_conn, batch_id, "pending", attempt)
            msg["attempt"] = attempt + 1
            ch.basic_publish(
                exchange="",
                routing_key="batches.raw",
                body=json.dumps(msg).encode("utf-8"),
                properties=pika.BasicProperties(delivery_mode=2),
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)
            BATCHES_PROCESSED.labels(worker_id=WORKER_ID, status="retry").inc()
        else:
            update_batch_state(pg_conn, batch_id, "failed", attempt)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            DLQ_SENT.labels(worker_id=WORKER_ID).inc()
            BATCHES_PROCESSED.labels(worker_id=WORKER_ID, status="dlq").inc()


def main():
    start_http_server(8001)
    pg_conn = get_pg_conn()
    r_client = get_redis_client()

    creds = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "pulseuser"),
        os.getenv("RABBITMQ_PASS", "pulsepass"),
    )
    params = pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        credentials=creds,
        heartbeat=60,
        connection_attempts=10,
        retry_delay=3,
    )

    while True:
        try:
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.basic_qos(prefetch_count=1)

            ch.exchange_declare(exchange="dlx.exchange", exchange_type="direct", durable=True)
            ch.queue_declare(queue="batches.dlq", durable=True)
            ch.queue_bind(queue="batches.dlq", exchange="dlx.exchange", routing_key="batches.dlq")

            ch.queue_declare(
                queue="batches.raw",
                durable=True,
                arguments={
                    "x-dead-letter-exchange": "dlx.exchange",
                    "x-dead-letter-routing-key": "batches.dlq",
                },
            )

            def callback(ch_ref, method, properties, body):
                process_message(ch_ref, method, properties, body, pg_conn, r_client)

            ch.basic_consume(queue="batches.raw", on_message_callback=callback, auto_ack=False)
            print(f"[{WORKER_ID}] Listening on batches.raw...")
            ch.start_consuming()
        except pika.exceptions.AMQPConnectionError as exc:
            print(f"[{WORKER_ID}] RabbitMQ connection error ({exc}), retrying in 3s...")
            time.sleep(3)
        except Exception as exc:
            print(f"[{WORKER_ID}] Consumer loop error ({exc}), retrying in 3s...")
            time.sleep(3)


if __name__ == "__main__":
    main()
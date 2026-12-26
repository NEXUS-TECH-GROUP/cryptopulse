import glob
import json
import os
import random
import shutil
import time
import uuid
from datetime import datetime, timezone
import pika
import psycopg2
import requests

STAGING_ROOT = "/staging/raw"
INBOX_CSV_DIR = "/app/inbox/csv"
TRACKED_ASSETS = set(
    s.strip().upper() for s in os.getenv("TRACKED_ASSETS", "BTC,ETH,SOL,BNB,XRP").split(",")
)
USD_TO_PKR = float(os.getenv("USD_TO_PKR", "278.50"))
PUSHGATEWAY_URL = os.getenv("PUSHGATEWAY_URL", "http://pushgateway:9091")
ALLOW_API_CODE_FEED = os.getenv("ALLOW_API_CODE_FEED", "true").lower() == "true"


def get_pg_conn():
    while True:
        try:
            return psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "postgres"),
                port=int(os.getenv("POSTGRES_PORT", "5432")),
                dbname=os.getenv("POSTGRES_DB", "cryptopulse"),
                user=os.getenv("POSTGRES_USER", "pulseuser"),
                password=os.getenv("POSTGRES_PASS", "pulsepass"),
            )
        except Exception as exc:
            print(f"[ingestor] Waiting for PostgreSQL: {exc}")
            time.sleep(2)


def get_rabbit_channel():
    creds = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "pulseuser"),
        os.getenv("RABBITMQ_PASS", "pulsepass"),
    )
    params = pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "rabbitmq"),
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        credentials=creds,
        connection_attempts=10,
        retry_delay=2,
    )
    conn = pika.BlockingConnection(params)
    ch = conn.channel()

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
    return conn, ch


def push_metric(batches_emitted: int, run_status: int):
    payload = (
        f"# TYPE cryptopulse_ingestor_batches_emitted counter\n"
        f"cryptopulse_ingestor_batches_emitted {batches_emitted}\n"
        f"# TYPE cryptopulse_ingestor_last_run_success gauge\n"
        f"cryptopulse_ingestor_last_run_success {run_status}\n"
    )
    try:
        requests.post(
            f"{PUSHGATEWAY_URL}/metrics/job/cryptopulse_ingestor",
            data=payload.encode("utf-8"),
            timeout=5,
        )
    except Exception as exc:
        print(f"[ingestor] Pushgateway warning: {exc}")


def code_generated_coingecko_payload(now_iso: str):
    jitter = random.uniform(-0.4, 0.4)
    return [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "current_price": round(96420.50 * (1 + jitter / 100), 2),
            "total_volume": 41250000000,
            "price_change_percentage_24h": round(2.35 + jitter, 2),
            "last_updated": now_iso,
        },
        {
            "id": "ethereum",
            "symbol": "eth",
            "current_price": round(3412.80 * (1 + jitter / 100), 2),
            "total_volume": 18500000000,
            "price_change_percentage_24h": round(1.40 + jitter, 2),
            "last_updated": now_iso,
        },
        {
            "id": "solana",
            "symbol": "sol",
            "current_price": round(218.40 * (1 + jitter / 100), 2),
            "total_volume": 5400000000,
            "price_change_percentage_24h": round(-2.65 + jitter, 2),
            "last_updated": now_iso,
        },
        {
            "id": "binancecoin",
            "symbol": "bnb",
            "current_price": round(685.10 * (1 + jitter / 100), 2),
            "total_volume": 2100000000,
            "price_change_percentage_24h": round(0.55 + jitter, 2),
            "last_updated": now_iso,
        },
        {
            "id": "ripple",
            "symbol": "xrp",
            "current_price": round(2.42 * (1 + jitter / 100), 4),
            "total_volume": 4200000000,
            "price_change_percentage_24h": round(4.80 + jitter, 2),
            "last_updated": now_iso,
        },
    ]


def code_generated_coincap_payload(ts_ms: int):
    jitter = random.uniform(-0.35, 0.35)
    return {
        "timestamp": ts_ms,
        "data": [
            {
                "id": "bitcoin",
                "symbol": "BTC",
                "priceUsd": str(round(96455.10 * (1 + jitter / 100), 2)),
                "volumeUsd24Hr": "40980000000.00",
                "changePercent24Hr": str(round(2.41 + jitter, 2)),
            },
            {
                "id": "ethereum",
                "symbol": "ETH",
                "priceUsd": str(round(3415.20 * (1 + jitter / 100), 2)),
                "volumeUsd24Hr": "18200000000.00",
                "changePercent24Hr": str(round(1.52 + jitter, 2)),
            },
            {
                "id": "solana",
                "symbol": "SOL",
                "priceUsd": str(round(219.05 * (1 + jitter / 100), 2)),
                "volumeUsd24Hr": "5350000000.00",
                "changePercent24Hr": str(round(-2.50 + jitter, 2)),
            },
            {
                "id": "binance-coin",
                "symbol": "BNB",
                "priceUsd": str(round(686.00 * (1 + jitter / 100), 2)),
                "volumeUsd24Hr": "2050000000.00",
                "changePercent24Hr": str(round(0.60 + jitter, 2)),
            },
            {
                "id": "xrp",
                "symbol": "XRP",
                "priceUsd": str(round(2.44 * (1 + jitter / 100), 4)),
                "volumeUsd24Hr": "4150000000.00",
                "changePercent24Hr": str(round(4.95 + jitter, 2)),
            },
        ],
    }


def register_and_publish(pg_conn, ch, source: str, raw_path: str, ext: str, feed_mode: str):
    batch_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    with pg_conn:
        with pg_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batches (batch_id, source, raw_path, status, attempts)
                VALUES (%s, %s, %s, 'pending', 0)
                """,
                (batch_id, source, raw_path),
            )

    msg = {
        "batch_id": batch_id,
        "source": source,
        "raw_path": raw_path,
        "format": ext,
        "feed_mode": feed_mode,
        "usd_to_pkr": USD_TO_PKR,
        "tracked_assets": sorted(TRACKED_ASSETS),
        "attempt": 1,
    }
    ch.basic_publish(
        exchange="",
        routing_key="batches.raw",
        body=json.dumps(msg).encode("utf-8"),
        properties=pika.BasicProperties(delivery_mode=2),
    )
    print(f"[ingestor] API data ready -> Published {batch_id} ({source}, mode={feed_mode}) -> {raw_path}")


def run_once():
    now_utc = datetime.now(timezone.utc)
    now_iso = now_utc.isoformat()
    ts_ms = int(time.time() * 1000)
    day_dir = os.path.join(STAGING_ROOT, now_utc.strftime("%Y-%m-%d"))
    os.makedirs(day_dir, exist_ok=True)
    os.makedirs(INBOX_CSV_DIR, exist_ok=True)

    pg_conn = get_pg_conn()
    rb_conn, ch = get_rabbit_channel()
    emitted = 0
    ok = 1
    headers = {"User-Agent": "CryptoPulse-DataPipeline/1.0"}

    try:
        # 1. CoinGecko API (Live -> Code Feed)
        cg_path = os.path.join(day_dir, f"coingecko_{now_utc.strftime('%H%M%S')}_{uuid.uuid4().hex[:6]}.json")
        cg_mode = "live_api"
        try:
            r = requests.get(os.getenv("COINGECKO_URL"), headers=headers, timeout=10)
            r.raise_for_status()
            with open(cg_path, "w", encoding="utf-8") as f:
                f.write(r.text)
            print("[ingestor] Fetched LIVE CoinGecko API")
        except Exception as exc:
            print(f"[ingestor] CoinGecko live API unavailable ({exc}), using code API feed")
            if not ALLOW_API_CODE_FEED:
                raise
            cg_mode = "code_api"
            with open(cg_path, "w", encoding="utf-8") as f:
                json.dump(code_generated_coingecko_payload(now_iso), f)
        register_and_publish(pg_conn, ch, "coingecko", cg_path, "json", cg_mode)
        emitted += 1

        # 2. CoinCap API (Live -> Code Feed)
        cc_path = os.path.join(day_dir, f"coincap_{now_utc.strftime('%H%M%S')}_{uuid.uuid4().hex[:6]}.json")
        cc_mode = "live_api"
        try:
            r = requests.get(os.getenv("COINCAP_URL"), headers=headers, timeout=10)
            r.raise_for_status()
            with open(cc_path, "w", encoding="utf-8") as f:
                f.write(r.text)
            print("[ingestor] Fetched LIVE CoinCap API")
        except Exception as exc:
            print(f"[ingestor] CoinCap live API unavailable ({exc}), using code API feed")
            if not ALLOW_API_CODE_FEED:
                raise
            cc_mode = "code_api"
            with open(cc_path, "w", encoding="utf-8") as f:
                json.dump(code_generated_coincap_payload(ts_ms), f)
        register_and_publish(pg_conn, ch, "coincap", cc_path, "json", cc_mode)
        emitted += 1

        # 3. CSV Inbox files
        for csv_file in sorted(glob.glob(os.path.join(INBOX_CSV_DIR, "*.csv"))):
            dest_path = os.path.join(day_dir, f"{uuid.uuid4().hex[:8]}_{os.path.basename(csv_file)}")
            shutil.move(csv_file, dest_path)
            register_and_publish(pg_conn, ch, "csv_inbox", dest_path, "csv", "csv_file")
            emitted += 1

    except Exception as exc:
        print(f"[ingestor] Fatal error: {exc}")
        ok = 0
    finally:
        push_metric(emitted, ok)
        rb_conn.close()
        pg_conn.close()


def main():
    loop_seconds = int(os.getenv("INGEST_INTERVAL_SECONDS", "300"))
    while True:
        run_once()
        time.sleep(loop_seconds)


if __name__ == "__main__":
    main()
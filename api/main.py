import asyncio
import json
import os
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import psycopg2
from psycopg2.extras import RealDictCursor
import redis.asyncio as aioredis

app = FastAPI(title="CryptoPulse Telemetry API")


def get_pg():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "cryptopulse"),
        user=os.getenv("POSTGRES_USER", "pulseuser"),
        password=os.getenv("POSTGRES_PASS", "pulsepass"),
        cursor_factory=RealDictCursor,
    )


@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.get("/api/ticks")
def latest_ticks():
    conn = get_pg()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (asset_symbol)
                    asset_symbol, source, recorded_at, price_usd, price_pkr,
                    volume_m_usd, change_24h_pct, liquidity_tier, momentum_signal
                FROM market_ticks
                ORDER BY asset_symbol, recorded_at DESC, id DESC
                """
            )
            rows = cur.fetchall()
            for r in rows:
                r["recorded_at"] = r["recorded_at"].isoformat()
                for k in ("price_usd", "price_pkr", "volume_m_usd", "change_24h_pct"):
                    r[k] = float(r[k])
            return {"ticks": rows}
    finally:
        conn.close()


@app.get("/api/batches")
def recent_batches():
    conn = get_pg()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT batch_id, source, status, attempts, created_at, updated_at
                FROM batches
                ORDER BY created_at DESC
                LIMIT 25
                """
            )
            rows = cur.fetchall()
            for r in rows:
                r["created_at"] = r["created_at"].isoformat()
                r["updated_at"] = r["updated_at"].isoformat()
            return {"batches": rows}
    finally:
        conn.close()


@app.websocket("/ws/market")
async def market_ws(websocket: WebSocket):
    await websocket.accept()
    r = aioredis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
    )
    pubsub = r.pubsub()
    channel = os.getenv("REDIS_CHANNEL", "market_ticks_channel")
    await pubsub.subscribe(channel)

    try:
        while True:
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if msg and msg.get("type") == "message":
                await websocket.send_text(msg["data"])
            await asyncio.sleep(0.05)
    except WebSocketDisconnect:
        pass
    finally:
        await pubsub.unsubscribe(channel)
        await r.aclose()
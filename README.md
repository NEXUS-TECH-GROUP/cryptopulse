<<<<<<< HEAD

# CryptoPulse

CryptoPulse is a containerized cryptocurrency monitoring and data processing project.

## Tech Stack

- Python
- Docker & Docker Compose
- PostgreSQL
- Redis
- RabbitMQ
- Grafana
- Prometheus
- Nginx

## Project Services

- API: Backend service
- UI: Frontend interface
- Worker: Background processing
- Ingestor: Data ingestion
- PostgreSQL: Database
- Redis: Caching
- RabbitMQ: Message broker
- Prometheus: Monitoring
- Grafana: Visualization

## Run with Docker

Clone the repository:

```bash
git clone YOUR_REPOSITORY_URL
cd cryptopulse
```

Build and start containers:

```bash
docker compose up -d --build
```

Check container status:

```bash
docker compose ps
```

View logs:

```bash
docker compose logs -f
```

Stop containers:

```bash
docker compose down
```

## Project Structure

```text
cryptopulse/
├── api/
├── inbox/
├── ingestor/
├── observability/
├── ui/
├── worker/
├── docker-compose.yml
├── init-db.sql
└── README.md
```
=======
# CryptoPulse — Real-Time Cryptocurrency Data Pipeline

**CryptoPulse** is a containerized, event-driven cryptocurrency market telemetry and data engineering pipeline orchestrated with Docker Compose. It ingests live asset ticks from external market APIs (with fallback support), stages and queues batches via RabbitMQ, scales worker consumers to compute PKR conversions and momentum/liquidity signals, persists historical records in PostgreSQL, fans out real-time updates through Redis Pub/Sub over WebSockets, and exposes operational telemetry through Pushgateway, Prometheus, and Grafana.

---

## Key Capabilities

- **Multi-Source API Ingestion:** Pulls market ticks from external APIs (CoinCap / CoinGecko with fallback handling) and emits structured batches.
- **Reliable Queuing & Cold-Start Resilience:** Uses RabbitMQ (`batches.raw`) with health checks and consumer acknowledgements; workers handle cold-start connectivity cleanly.
- **Horizontally Scalable Workers:** Supports scaling consumers (`--scale worker=4`) for PKR conversion, 24h momentum classification (`BULLISH` / `BEARISH` / `NEUTRAL`), liquidity tiering, and volatility detection.
- **Dual Delivery Path:** Writes durable records to PostgreSQL while publishing live events to Redis Pub/Sub for sub-second WebSocket dashboard updates.
- **End-to-End Observability:** Pushes job/batch metrics to Pushgateway, scrapes them with Prometheus, and visualizes trends/alerts in Grafana alongside RabbitMQ queue graphs.
- **Secret-Safe Repository Hygiene:** Excludes `.env` via `.gitignore` and documents required configuration keys in `.env.example`.

---

## Architecture & Data Flow

```text
+-----------------------------------------------------------------------+
|                        External Market APIs                           |
|                  (CoinCap / CoinGecko + Fallback)                     |
+-----------------------------------+-----------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------+
|         Ingestor (staging, batch emission, manual run_once())        |
+-----------------------------------+-----------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------+
|               RabbitMQ (batches.raw queue + DLQ/acks)                 |
+-----------------------------------+-----------------------------------+
                                    |
                 +------------------+------------------+
                 | (scaled workers: worker-1..4)       |
                 v                                     v
+---------------------------------+   +---------------------------------+
|   PostgreSQL (historical ticks) |   |   Redis Pub/Sub (live fan-out)  |
+---------------------------------+   +----------------+----------------+
                                                       |
                                                       v
                                      +---------------------------------+
                                      | API / WebSocket Gateway -> UI   |
                                      |     (http://localhost:8080)     |
                                      +---------------------------------+

Observability Path:
Ingestor / Workers -> Pushgateway (:9091) -> Prometheus (:9090) -> Grafana (:3000)
>>>>>>> 8585be3 (Add detailed CryptoPulse README with architecture, operations, and viva guide)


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

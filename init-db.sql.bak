CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    raw_path TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'processing', 'done', 'failed')),
    attempts INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS market_ticks (
    id BIGSERIAL PRIMARY KEY,
    asset_symbol TEXT NOT NULL,
    source TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    price_usd NUMERIC(18, 6) NOT NULL,
    price_pkr NUMERIC(18, 2) NOT NULL,
    volume_m_usd NUMERIC(18, 4) NOT NULL,
    change_24h_pct NUMERIC(10, 4) NOT NULL,
    liquidity_tier TEXT NOT NULL,
    momentum_signal TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_market_ticks_symbol_source_time UNIQUE (asset_symbol, source, recorded_at)
);

CREATE INDEX IF NOT EXISTS idx_market_ticks_symbol_time
    ON market_ticks (asset_symbol, recorded_at DESC);
```[cite: 4]

---

### 4. Ingestor Service (`ingestor/`)

Ingestor har 5 minute mein CoinGecko, CoinCap, aur `inbox/csv/*.csv` se raw data fetch karke `/staging/raw/<YYYY-MM-DD>/` mein immutably save karta hai, `batches` ledger mein `pending` record dalta hai, Pushgateway ko metrics bhejta hai, aur RabbitMQ `batches.raw` mein metadata publish karke exit karta hai[cite: 1, 2, 3].

#### `ingestor/requirements.txt`
```text
requests==2.32.3
pika==1.3.2
psycopg2-binary==2.9.9
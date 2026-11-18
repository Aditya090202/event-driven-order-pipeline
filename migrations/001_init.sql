-- Runs automatically the first time Postgres starts (docker-entrypoint-initdb.d).
-- To start over: docker compose down -v && make up

CREATE TABLE accounts (
    id            TEXT PRIMARY KEY,
    buying_power  NUMERIC(14, 2) NOT NULL CHECK (buying_power >= 0)
);

CREATE TABLE orders (
    id          UUID PRIMARY KEY,
    account_id  TEXT NOT NULL REFERENCES accounts (id),
    symbol      TEXT NOT NULL,
    side        TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    qty         INTEGER NOT NULL CHECK (qty > 0),
    status      TEXT NOT NULL DEFAULT 'placed'
                CHECK (status IN ('placed', 'filled', 'rejected')),
    fill_price  NUMERIC(14, 4),
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Transactional outbox (Weekend 1): order-api inserts the order AND its event here
-- in one transaction; a relay publishes unsent rows to Kafka and marks them sent.
CREATE TABLE outbox (
    id          BIGSERIAL PRIMARY KEY,
    event_id    UUID NOT NULL UNIQUE,
    topic       TEXT NOT NULL,
    key         TEXT NOT NULL,          -- partition key: account_id (per-account ordering)
    payload     JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at     TIMESTAMPTZ
);
CREATE INDEX outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

-- Idempotent consumers (Weekend 2): insert the event ID in the same transaction as
-- the side effect; a duplicate delivery hits the primary key and is skipped.
CREATE TABLE processed_events (
    consumer    TEXT NOT NULL,
    event_id    UUID NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

-- What the notifier records for every filled or rejected order.
CREATE TABLE ledger (
    order_id    UUID PRIMARY KEY REFERENCES orders (id),
    account_id  TEXT NOT NULL,
    outcome     TEXT NOT NULL CHECK (outcome IN ('filled', 'rejected')),
    amount      NUMERIC(14, 2),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A few demo accounts.
INSERT INTO accounts (id, buying_power) VALUES
    ('acct-1', 10000.00), ('acct-2', 2500.00), ('acct-3', 500.00);

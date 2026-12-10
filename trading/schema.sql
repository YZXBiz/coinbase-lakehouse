-- The trading service's operational database: the system of record that CDC replicates into the lakehouse.
-- Idempotent, applied by the service on start.

CREATE TABLE IF NOT EXISTS accounts (
    account_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email       TEXT        NOT NULL UNIQUE,   -- PII
    full_name   TEXT        NOT NULL,          -- PII
    country     CHAR(2)     NOT NULL,
    status      TEXT        NOT NULL CHECK (status IN ('active', 'suspended')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- No foreign key to accounts on purpose: closing an account deletes its row (and its PII), while orders and
-- fills are financial records that must outlive it, keyed by the now-pseudonymous account_id.
CREATE TABLE IF NOT EXISTS orders (
    order_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id  BIGINT         NOT NULL,
    product_id  TEXT           NOT NULL,
    side        TEXT           NOT NULL CHECK (side IN ('buy', 'sell')),
    quantity    NUMERIC(28,10) NOT NULL CHECK (quantity > 0),
    limit_price NUMERIC(28,10) NOT NULL CHECK (limit_price > 0),
    status      TEXT           NOT NULL CHECK (status IN ('open', 'filled', 'cancelled')),
    created_at  TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ    NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_open ON orders (product_id) WHERE status = 'open';

CREATE TABLE IF NOT EXISTS fills (
    fill_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id   BIGINT         NOT NULL REFERENCES orders (order_id),
    price      NUMERIC(28,10) NOT NULL,
    quantity   NUMERIC(28,10) NOT NULL,
    fee        NUMERIC(28,10) NOT NULL,
    filled_at  TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- Full before-images in the change stream for the tables Flink joins: a delete otherwise carries only the primary
-- key, and the join (state keyed by order_id) cannot retract a row it cannot find. Not accounts: its before-image
-- would put cleartext email into every delete event.
ALTER TABLE orders REPLICA IDENTITY FULL;
ALTER TABLE fills REPLICA IDENTITY FULL;

-- What CDC replicates. Explicit, so a new table is never streamed out by accident (the connector must not
-- auto-create a publication FOR ALL TABLES).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
        CREATE PUBLICATION dbz_publication FOR TABLE accounts, orders, fills;
    END IF;
END $$;

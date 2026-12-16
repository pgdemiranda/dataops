    CREATE SCHEMA IF NOT EXISTS app;

    CREATE TABLE IF NOT EXISTS app.customers (
        customer_id BIGSERIAL PRIMARY KEY,
        name VARCHAR(120) NOT NULL,
        email VARCHAR(160) NOT NULL UNIQUE,
        tier VARCHAR(20) NOT NULL DEFAULT 'standard',
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

    CREATE TABLE IF NOT EXISTS app.orders (
        order_id BIGSERIAL PRIMARY KEY,
        customer_id BIGINT NOT NULL REFERENCES app.customers(customer_id) ON DELETE CASCADE,
        status VARCHAR(20) NOT NULL,
        amount NUMERIC(12, 2) NOT NULL,
        currency VARCHAR(3) NOT NULL DEFAULT 'BRL',
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );

    ALTER TABLE app.customers REPLICA IDENTITY FULL;
    ALTER TABLE app.orders REPLICA IDENTITY FULL;

    DO $$
    BEGIN
        IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
            CREATE PUBLICATION dbz_publication FOR TABLE app.customers, app.orders;
        END IF;
    END
    $$;

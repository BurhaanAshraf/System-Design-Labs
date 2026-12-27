-- Summary:
-- I use this SQL script to initialize the `products` table and seed sample rows
-- in PostgreSQL. PostgreSQL acts as my System of Record (source of truth),
-- while Redis sits in front of it as a volatile, low-latency read cache.
--
-- Important Points:
-- 1. Source of truth: Every write must land in PostgreSQL first. If Redis
--    restarts or evicts keys, my application can always rebuild the cache
--    from this table.
-- 2. Read-heavy workload fit: Product catalog rows are read far more often than
--    they are updated, making them a classic fit for the Cache-Aside pattern.
-- 3. One-time execution: Postgres runs scripts in `/docker-entrypoint-initdb.d/`
--    only when the data volume is initialized for the first time.

CREATE TABLE products (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    price_cents INT NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- I seed three products so I can immediately test Cache Miss, Cache Hit, and Invalidation.
INSERT INTO products (name, price_cents) VALUES
    ('Mechanical Keyboard', 12000),
    ('27-inch 4K Monitor', 35000),
    ('Noise-Canceling Headphones', 25000);

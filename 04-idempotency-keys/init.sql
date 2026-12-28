-- Summary:
-- I use this SQL script to create the `idempotency_keys` and `payments` tables
-- in PostgreSQL. Keeping both tables in the same database allows my Go service
-- to insert the payment and mark the idempotency key as completed inside one
-- atomic ACID transaction.
--
-- Important Points:
-- 1. Primary Key Lock (`idempotency_keys.key`):
--    - Using `INSERT ... ON CONFLICT DO NOTHING` on `key` lets PostgreSQL act
--      as an atomic distributed lock. Only one concurrent request can claim a
--      new key and move it into `in_progress`.
-- 2. Request Fingerprinting (`request_hash`):
--    - Storing a SHA-256 hash of the request payload catches bugs where a
--      client accidentally reuses an old `Idempotency-Key` with a different
--      payment amount or user.
-- 3. Defense-in-Depth (`payments.idempotency_key UNIQUE`):
--    - Even if application logic ever had a bug, the UNIQUE constraint on the
--      `payments` table makes duplicate charges impossible at the DB layer.

CREATE TABLE idempotency_keys (
    key TEXT PRIMARY KEY,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('in_progress', 'completed')),
    response_status INT,
    response_body JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE payments (
    id SERIAL PRIMARY KEY,
    idempotency_key TEXT UNIQUE NOT NULL,
    user_id TEXT NOT NULL,
    amount_cents INT NOT NULL CHECK (amount_cents > 0),
    currency TEXT NOT NULL DEFAULT 'USD',
    created_at TIMESTAMPTZ DEFAULT NOW()
);

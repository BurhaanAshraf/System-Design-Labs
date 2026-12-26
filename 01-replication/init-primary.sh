#!/bin/bash
# Summary:
# I use this script to initialize my primary PostgreSQL node on its very first boot.
# In this script, I allow incoming replication connections, create a dedicated
# replicator user, open a physical replication slot so WAL logs are not deleted
# before my replica reads them, and create the `notes` table I will test against.
#
# Important Points:
# 1. One-time execution: Docker's Postgres image only runs scripts in
#    /docker-entrypoint-initdb.d/ when the data volume is completely empty.
#    If I edit this script later, I must run `docker compose down -v` to wipe
#    the volume so it executes again.
# 2. Least privilege: I create a separate `replicator` role instead of letting
#    the replica connect as my superuser (`app`). If replica creds leak, the
#    attacker still cannot drop tables or alter schemas.
# 3. Replication slot risk: A slot prevents the primary from deleting WAL
#    segments until the replica confirms it has received them. In production,
#    if a replica stays dead for days, unconsumed WAL will fill the primary's
#    disk and crash it—so I would configure `max_slot_wal_keep_size` and alerts.
# 4. Fail-fast safety: I need BOTH `set -e` (Bash) and `ON_ERROR_STOP=1` (psql)
#    because psql prints SQL errors and exits 0 by default, which would hide
#    failures from Bash.

# I stop the script immediately if any shell command returns a non-zero exit code.
set -e

# I append a Host-Based Authentication (HBA) rule to pg_hba.conf so my replica
# container can open a streaming replication connection using SCRAM-SHA-256 auth.
# Note: `replication` is a special pseudo-database name required for WAL streaming.
echo "host replication replicator 0.0.0.0/0 scram-sha-256" >> "$PGDATA/pg_hba.conf"

# I run the initial SQL setup against my primary database and abort on the first SQL error.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    -- I create a dedicated replication-only user instead of sharing superuser credentials.
    CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replpass';

    -- I create a physical replication slot to track the replica's last received WAL position (LSN).
    SELECT pg_create_physical_replication_slot('replica_1_slot');

    -- I create a simple table to test writes on the primary and reads on the replica.
    CREATE TABLE notes (
        id SERIAL PRIMARY KEY,
        body TEXT NOT NULL,
        created_at TIMESTAMPTZ DEFAULT NOW()
    );
EOSQL

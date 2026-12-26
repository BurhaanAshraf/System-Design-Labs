// Summary:
// I use this Go HTTP service to sit in front of my 2-node PostgreSQL cluster
// and perform application-level Read/Write splitting. I hold two separate
// connection pools: all write requests (POST /notes) go to my Primary on port
// 5434, and all read requests (GET /notes) go to my Read Replica on port 5435.
//
// Important Points:
// 1. Two connection pools: I keep separate `pgxpool.Pool` instances for Primary
//    and Replica so I can explicitly route writes and reads at the app layer
//    (in production, a proxy like PgBouncer or ProxySQL can also do this).
// 2. Async replication trade-off: Because my cluster uses async replication,
//    `POST /notes` returns immediately after the Primary commits—without waiting
//    for the Replica. This gives fast writes, but creates a window for stale
//    reads ("broken read-your-own-writes") if the Replica lags behind.
// 3. Replica is read-only: If I accidentally route an INSERT/UPDATE to the
//    replica pool, PostgreSQL rejects it with a read-only transaction error.
// 4. Pool cleanup & request context: I use `defer pool.Close()` on shutdown and
//    pass `r.Context()` into every DB query so canceled HTTP requests also
//    cancel their in-flight SQL queries.

package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Note represents a row in the `notes` table.
type Note struct {
	ID        int       `json:"id"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
}

func main() {
	ctx := context.Background()

	// I open a connection pool to my writable Primary (host port 5434).
	primary, err := pgxpool.New(ctx, "postgres://app:apppass@localhost:5434/labdb")
	if err != nil {
		log.Fatalf("failed to connect to primary: %v", err)
	}
	defer primary.Close()

	// I open a separate connection pool to my read-only Replica (host port 5435).
	replica, err := pgxpool.New(ctx, "postgres://app:apppass@localhost:5435/labdb")
	if err != nil {
		log.Fatalf("failed to connect to replica: %v", err)
	}
	defer replica.Close()

	// I verify both pools can reach their respective nodes before accepting traffic.
	if err := primary.Ping(ctx); err != nil {
		log.Fatalf("primary ping failed: %v", err)
	}
	if err := replica.Ping(ctx); err != nil {
		log.Fatalf("replica ping failed: %v", err)
	}

	http.HandleFunc("/notes", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch r.Method {
		case http.MethodPost:
			// I decode the incoming JSON body for the new note.
			var req struct {
				Body string `json:"body"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			// I route all writes strictly to the Primary pool.
			var id int
			err := primary.QueryRow(
				r.Context(),
				"INSERT INTO notes (body) VALUES ($1) RETURNING id",
				req.Body,
			).Scan(&id)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			w.WriteHeader(http.StatusCreated)
			json.NewEncoder(w).Encode(map[string]any{
				"id":        id,
				"routed_to": "primary",
			})

		case http.MethodGet:
			// I route all reads to the Replica pool to offload read traffic from the Primary.
			rows, err := replica.Query(r.Context(), "SELECT id, body, created_at FROM notes ORDER BY id")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			defer rows.Close()

			// I initialize an empty slice so JSON returns `[]` instead of `null` when no rows exist.
			notes := []Note{}
			for rows.Next() {
				var n Note
				if err := rows.Scan(&n.ID, &n.Body, &n.CreatedAt); err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				notes = append(notes, n)
			}
			if err := rows.Err(); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}

			json.NewEncoder(w).Encode(map[string]any{
				"routed_to": "replica",
				"notes":     notes,
			})

		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	log.Println("Listening on :8080 (writes -> primary:5434, reads -> replica:5435)")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

// How Replication Actually Happens (Not in This Go File):
// I do not write any replication or data-copying logic in Go. PostgreSQL handles
// replication natively in the background; this Go service only does application-level
// read/write routing (POST -> Primary:5434, GET -> Replica:5435).
//
// Where Replication Is Wired Up:
// 1. init-primary.sh:
//    - Adds a rule to `pg_hba.conf` allowing incoming `replication` connections.
//    - Creates the least-privilege `replicator` role.
//    - Creates the physical replication slot (`replica_1_slot`) so Primary retains
//      WAL segments until the Replica consumes them.
// 2. docker-compose.yml:
//    - On `pg-primary`: `-c wal_level=replica` tells Postgres to write WAL records
//      in a format that streaming replicas can replay.
//    - On `pg-replica`: `pg_basebackup ... -R -S replica_1_slot` clones the initial
//      snapshot and auto-generates two hidden configs in the replica's data dir:
//        * `standby.signal`   -> forces Postgres to boot in read-only replica mode.
//        * `primary_conninfo` -> tells Postgres to connect to `pg-primary` as
//                                `replicator` and stream WAL.
//
// Behind the Scenes on Every Write:
// 1. My Go app sends `INSERT INTO notes ...` to `pg-primary` (localhost:5434).
// 2. `pg-primary` writes the change to its Write-Ahead Log (WAL) and commits
//    immediately (async replication -> fast writes, 201 Created right away).
// 3. Postgres's built-in WAL Sender on Primary streams those raw WAL bytes over
//    the Docker network to the built-in WAL Receiver on `pg-replica`.
// 4. `pg-replica` replays the WAL records onto its own disk (`replica_data`).
// 5. When my Go app sends `SELECT ...` to `pg-replica` (localhost:5435), the
//    replicated row is available to read.
//    (Note: Running `SELECT pg_wal_replay_pause()` pauses Step 4 inside Postgres,
//    which is why I saw a stale read without changing a single line of Go.)

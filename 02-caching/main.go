// Summary:
// I use this Go HTTP service to implement the Cache-Aside (Lazy Loading) pattern
// with Redis sitting in front of PostgreSQL. Reads check Redis first and fall back
// to Postgres on a miss; writes update Postgres first and then delete the stale
// Redis key.
//
// Important Points:
// 1. Cache-Aside on Reads (GET):
//    - Step 1: Check Redis (`GET product:<id>`). If found -> Cache Hit (return immediately).
//    - Step 2: On Cache Miss (`redis.Nil`) -> query Postgres, store the JSON in Redis
//      with a 30-second TTL, and return the result.
// 2. Delete-on-Write Invalidation (PUT):
//    - I update PostgreSQL first (System of Record), then `DEL` the key from Redis.
//    - Deleting the key instead of overwriting it avoids race conditions where two
//      concurrent updates write out-of-order values into the cache.
// 3. TTL as a Safety Net:
//    - Every cached key gets a 30s TTL (`cacheTTL`). Even if an external script
//      updates Postgres directly without invalidating Redis, the stale data will
//      self-heal once the TTL expires.
// 4. Graceful Degradation:
//    - If Redis throws an unexpected error (e.g., container stopped), I log it and
//      fall back to Postgres instead of failing the HTTP request.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const cacheTTL = 30 * time.Second

type Product struct {
	ID         int       `json:"id"`
	Name       string    `json:"name"`
	PriceCents int       `json:"price_cents"`
	UpdatedAt  time.Time `json:"updated_at"`
}

func main() {
	ctx := context.Background()

	// Connect to PostgreSQL (System of Record) on host port 5434.
	db, err := pgxpool.New(ctx, "postgres://app:app@localhost:5434/labdb")
	if err != nil {
		log.Fatalf("postgres pool error: %v", err)
	}
	defer db.Close()

	if err := db.Ping(ctx); err != nil {
		log.Fatalf("postgres ping failed: %v", err)
	}

	// Connect to Redis (in-memory read cache) on host port 6380.
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6380",
	})
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping failed: %v", err)
	}

	mux := http.NewServeMux()

	// GET /products/{id} -> Cache-Aside read path.
	mux.HandleFunc("GET /products/{id}", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqCtx := r.Context()

		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			http.Error(w, "invalid product id", http.StatusBadRequest)
			return
		}

		cacheKey := fmt.Sprintf("product:%d", id)

		// 1. Check Redis first.
		cached, err := rdb.Get(reqCtx, cacheKey).Result()
		if err == nil {
			var p Product
			if unmarshalErr := json.Unmarshal([]byte(cached), &p); unmarshalErr == nil {
				writeJSON(w, http.StatusOK, map[string]any{
					"product": p,
					"source":  "redis",
					"latency": time.Since(start).String(),
				})
				return
			}
		} else if !errors.Is(err, redis.Nil) {
			// Log Redis failures, then fall back to Postgres (graceful degradation).
			log.Printf("redis get error (falling back to postgres): %v", err)
		}

		// 2. Cache Miss -> Query PostgreSQL.
		var p Product
		err = db.QueryRow(reqCtx,
			"SELECT id, name, price_cents, updated_at FROM products WHERE id = $1",
			id,
		).Scan(&p.ID, &p.Name, &p.PriceCents, &p.UpdatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			http.Error(w, "product not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, "database error", http.StatusInternalServerError)
			return
		}

		// 3. Populate Redis with a 30s TTL for subsequent reads.
		if payload, marshalErr := json.Marshal(p); marshalErr == nil {
			if setErr := rdb.Set(reqCtx, cacheKey, payload, cacheTTL).Err(); setErr != nil {
				log.Printf("redis set error: %v", setErr)
			}
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"product": p,
			"source":  "postgres",
			"latency": time.Since(start).String(),
		})
	})

	// PUT /products/{id} -> Write to Postgres, then invalidate Redis key.
	mux.HandleFunc("PUT /products/{id}", func(w http.ResponseWriter, r *http.Request) {
		reqCtx := r.Context()

		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			http.Error(w, "invalid product id", http.StatusBadRequest)
			return
		}

		var body struct {
			PriceCents int `json:"price_cents"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.PriceCents <= 0 {
			http.Error(w, "invalid price_cents", http.StatusBadRequest)
			return
		}

		// 1. Update PostgreSQL first (source of truth).
		var p Product
		err = db.QueryRow(reqCtx,
			"UPDATE products SET price_cents = $1, updated_at = NOW() WHERE id = $2 RETURNING id, name, price_cents, updated_at",
			body.PriceCents, id,
		).Scan(&p.ID, &p.Name, &p.PriceCents, &p.UpdatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			http.Error(w, "product not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, "database error", http.StatusInternalServerError)
			return
		}

		// 2. Invalidate the cached key in Redis so the next GET fetches fresh data.
		cacheKey := fmt.Sprintf("product:%d", id)
		invalidated := true
		if err := rdb.Del(reqCtx, cacheKey).Err(); err != nil {
			log.Printf("redis del error: %v", err)
			invalidated = false
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"product":           p,
			"cache_invalidated": invalidated,
		})
	})

	log.Println("Cache-Aside server listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

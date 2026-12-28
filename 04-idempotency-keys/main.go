// Summary:
// I use this Go HTTP service to implement Idempotency Keys on `POST /payments`
// backed by PostgreSQL. Every write request must supply an `Idempotency-Key`
// header so network retries and concurrent duplicate requests execute at most once.
//
// Important Points:
// 1. Atomic In-Flight Lock (`INSERT ... ON CONFLICT DO NOTHING`):
//    - The first request claims the key in `in_progress` state. Any duplicate
//      request arriving while the first is still running sees `in_progress` and
//      receives `409 Conflict` instead of double-charging.
// 2. Payload Fingerprinting (SHA-256):
//    - I hash the canonical request fields (`user_id`, `amount_cents`, `currency`).
//      If a client reuses an existing key with a different payload, the server
//      rejects it with `422 Unprocessable Entity`.
// 3. Single ACID Transaction:
//    - Inserting into `payments` and updating `idempotency_keys` to `completed`
//      happen inside one PostgreSQL transaction. Either both commit or neither
//      does, preventing dual-write drift.
// 4. Safe Cleanup on Failure:
//    - If the transaction fails before committing, I delete the `in_progress`
//      key so the client can safely retry with the same key.

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PaymentRequest struct {
	UserID      string `json:"user_id"`
	AmountCents int    `json:"amount_cents"`
	Currency    string `json:"currency"`
}

type Payment struct {
	ID             int       `json:"id"`
	IdempotencyKey string    `json:"idempotency_key"`
	UserID         string    `json:"user_id"`
	AmountCents    int       `json:"amount_cents"`
	Currency       string    `json:"currency"`
	CreatedAt      time.Time `json:"created_at"`
}

func hashRequest(req PaymentRequest) string {
	canonical := fmt.Sprintf("%s|%d|%s", req.UserID, req.AmountCents, req.Currency)
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:])
}

func main() {
	ctx := context.Background()

	// Connect to PostgreSQL on host port 5435.
	db, err := pgxpool.New(ctx, "postgres://app:app@localhost:5435/labdb")
	if err != nil {
		log.Fatalf("postgres pool error: %v", err)
	}
	defer db.Close()

	if err := db.Ping(ctx); err != nil {
		log.Fatalf("postgres ping failed: %v", err)
	}

	mux := http.NewServeMux()

	// POST /payments -> Idempotent payment creation.
	mux.HandleFunc("POST /payments", func(w http.ResponseWriter, r *http.Request) {
		reqCtx := r.Context()

		idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
		if idemKey == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "missing Idempotency-Key header",
			})
			return
		}

		var req PaymentRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "invalid JSON body",
			})
			return
		}
		if req.UserID == "" || req.AmountCents <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]any{
				"error": "user_id and positive amount_cents are required",
			})
			return
		}
		if req.Currency == "" {
			req.Currency = "USD"
		}

		reqHash := hashRequest(req)

		// 1. Atomically try to claim the idempotency key as `in_progress`.
		cmdTag, err := db.Exec(reqCtx,
			`INSERT INTO idempotency_keys (key, request_hash, status)
			 VALUES ($1, $2, 'in_progress')
			 ON CONFLICT (key) DO NOTHING`,
			idemKey, reqHash,
		)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "database error"})
			return
		}

		// 2. If another request already claimed this key, inspect its state.
		if cmdTag.RowsAffected() == 0 {
			var existingHash, status string
			var respStatus *int
			var respBody []byte

			err := db.QueryRow(reqCtx,
				`SELECT request_hash, status, response_status, response_body
				 FROM idempotency_keys WHERE key = $1`,
				idemKey,
			).Scan(&existingHash, &status, &respStatus, &respBody)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to read idempotency state"})
				return
			}

			// Guard against reusing an old key with a different payload.
			if existingHash != reqHash {
				writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
					"error": "idempotency key reused with a different request payload",
				})
				return
			}

			// Concurrent request while the first is still processing.
			if status == "in_progress" {
				writeJSON(w, http.StatusConflict, map[string]any{
					"error": "a request with this Idempotency-Key is already in progress",
				})
				return
			}

			// Completed previously -> replay the exact stored response.
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Idempotent-Replayed", "true")
			w.WriteHeader(*respStatus)
			_, _ = w.Write(respBody)
			return
		}

		// Helper to release the in-flight lock if anything fails before commit.
		releaseLock := func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, _ = db.Exec(cleanupCtx,
				`DELETE FROM idempotency_keys WHERE key = $1 AND status = 'in_progress'`,
				idemKey,
			)
		}

		// Simulate payment gateway latency so concurrent duplicate requests overlap.
		time.Sleep(300 * time.Millisecond)

		// 3. Commit the payment and the cached response in one ACID transaction.
		tx, err := db.Begin(reqCtx)
		if err != nil {
			releaseLock()
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to begin transaction"})
			return
		}
		defer tx.Rollback(reqCtx)

		var payment Payment
		err = tx.QueryRow(reqCtx,
			`INSERT INTO payments (idempotency_key, user_id, amount_cents, currency)
			 VALUES ($1, $2, $3, $4)
			 RETURNING id, idempotency_key, user_id, amount_cents, currency, created_at`,
			idemKey, req.UserID, req.AmountCents, req.Currency,
		).Scan(&payment.ID, &payment.IdempotencyKey, &payment.UserID, &payment.AmountCents, &payment.Currency, &payment.CreatedAt)
		if err != nil {
			releaseLock()
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to create payment"})
			return
		}

		respBytes, err := json.Marshal(payment)
		if err != nil {
			releaseLock()
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to encode response"})
			return
		}

		_, err = tx.Exec(reqCtx,
			`UPDATE idempotency_keys
			 SET status = 'completed', response_status = $1, response_body = $2, updated_at = NOW()
			 WHERE key = $3`,
			http.StatusCreated, respBytes, idemKey,
		)
		if err != nil {
			releaseLock()
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to save idempotency record"})
			return
		}

		if err := tx.Commit(reqCtx); err != nil {
			releaseLock()
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to commit transaction"})
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(respBytes)
	})

	log.Println("Idempotent payments server listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// Summary:
// I use this Go HTTP service to implement a distributed Token Bucket rate limiter
// backed by Redis. All refill and token-decrement logic executes inside a single
// Redis Lua script so concurrent requests across multiple API instances cannot
// race and exceed the limit.
//
// Important Points:
// 1. Atomic Lua Execution:
//    - Redis runs Lua scripts single-threaded and atomically. Reading the bucket,
//      calculating elapsed refill, checking capacity, and decrementing tokens
//      happen as one indivisible operation (no TOCTOU race condition).
// 2. Redis Server Clock (`TIME`):
//    - The Lua script reads time from Redis itself rather than the Go server's
//      local clock, preventing clock skew between multiple API instances.
// 3. Bucket Parameters:
//    - Capacity: 5 tokens (allows short bursts up to 5 requests).
//    - Refill rate: 0.5 tokens/sec (1 new token every 2 seconds).
//    - Idle expiry: Keys expire after 60s of inactivity to keep memory clean.
// 4. Fail-Open Trade-off:
//    - If Redis is unreachable, the middleware logs the error and lets the
//      request through so a cache outage does not take down the entire API.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"strconv"

	"github.com/redis/go-redis/v9"
)

const (
	bucketCapacity   = 5.0 // max burst size
	refillRatePerSec = 0.5 // 1 token every 2 seconds
)

// Atomic Token Bucket script executed inside Redis.
// KEYS[1] = rate-limit bucket key (e.g. "ratelimit:user-1")
// ARGV[1] = bucket capacity
// ARGV[2] = refill rate (tokens per second)
// ARGV[3] = tokens requested per call (1)
// Returns: {allowed (1|0), remaining_tokens, retry_after_ms}
var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

-- Use Redis server time to avoid clock drift across API instances.
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000)

local bucket = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
    tokens = capacity
    last_refill = now
else
    local elapsed = math.max(0, now - last_refill)
    tokens = math.min(capacity, tokens + (elapsed * refill_rate))
    last_refill = now
end

local allowed = 0
local retry_after_ms = 0

if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
else
    local missing = requested - tokens
    retry_after_ms = math.ceil((missing / refill_rate) * 1000)
end

redis.call("HSET", key, "tokens", tokens, "last_refill", last_refill)
redis.call("EXPIRE", key, 60)

return {allowed, math.floor(tokens), retry_after_ms}
`)

func rateLimitMiddleware(rdb *redis.Client, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientID := r.Header.Get("X-API-Key")
		if clientID == "" {
			clientID = "default"
		}

		key := fmt.Sprintf("ratelimit:%s", clientID)
		res, err := tokenBucketScript.Run(
			r.Context(),
			rdb,
			[]string{key},
			bucketCapacity,
			refillRatePerSec,
			1,
		).Int64Slice()

		if err != nil {
			// Fail-open: log Redis error and allow request through.
			log.Printf("redis rate-limit error (failing open): %v", err)
			next.ServeHTTP(w, r)
			return
		}

		allowed := res[0] == 1
		remaining := res[1]
		retryAfterMs := res[2]

		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(int(bucketCapacity)))
		w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(remaining, 10))

		if !allowed {
			retryAfterSec := int(math.Ceil(float64(retryAfterMs) / 1000.0))
			if retryAfterSec < 1 {
				retryAfterSec = 1
			}
			w.Header().Set("Retry-After", strconv.Itoa(retryAfterSec))
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"error":          "rate limit exceeded",
				"client_id":      clientID,
				"retry_after_ms": retryAfterMs,
			})
			return
		}

		next.ServeHTTP(w, r)
	})
}

func main() {
	ctx := context.Background()

	// Connect to Redis on host port 6381.
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6381",
	})
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping failed: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/data", func(w http.ResponseWriter, r *http.Request) {
		clientID := r.Header.Get("X-API-Key")
		if clientID == "" {
			clientID = "default"
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":    "ok",
			"client_id": clientID,
			"message":   "request allowed",
		})
	})

	log.Println("Rate-limited server listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", rateLimitMiddleware(rdb, mux)))
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// Summary:
// I use this Go service to implement an async message queue backed by Redis
// Streams with competing workers, exponential backoff with jitter, a Dead
// Letter Queue (DLQ), and automatic crash recovery via XAUTOCLAIM.
//
// Important Points:
// 1. Producer/Consumer Decoupling:
//    - `POST /jobs` appends to `jobs:main` and returns `202 Accepted` right away.
//    - Two background workers (`worker-1`, `worker-2`) pull from consumer group
//      `workers` via `XREADGROUP`, so each job is delivered to one worker.
// 2. Non-Blocking Delayed Retries (Exponential Backoff + Jitter):
//    - Failed jobs are scheduled in a Redis Sorted Set (`jobs:retry`) scored by
//      unix millisecond timestamp (`1s -> 2s -> 4s` + 0-249ms random jitter) and
//      immediately XACKed from the current attempt so workers never block.
//    - A background scheduler atomically pops due jobs via Lua and re-enqueues
//      them onto `jobs:main`.
// 3. Poison-Pill Isolation (DLQ):
//    - Once a job exceeds `maxRetries` (3), it is written to `jobs:dlq` with
//      its error context and XACKed so poison pills cannot stall healthy work.
// 4. Crash Recovery (PEL + XAUTOCLAIM):
//    - If a worker dies before calling `XACK`, the message remains in Redis's
//      Pending Entries List (PEL). Once idle for `claimMinIdle` (4s), another
//      worker reclaims and completes it via `XAUTOCLAIM`.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	mainStream    = "jobs:main"
	dlqStream     = "jobs:dlq"
	retryZSet     = "jobs:retry"
	consumerGroup = "workers"
	maxRetries    = 3
	claimMinIdle  = 4 * time.Second
)

type JobRequest struct {
	Payload   string `json:"payload"`
	Mode      string `json:"mode"`       // normal | flaky | always_fail | crash_once
	FailTimes int    `json:"fail_times"` // used when mode == "flaky"
}

type Job struct {
	ID         string `json:"id"`
	Payload    string `json:"payload"`
	Mode       string `json:"mode"`
	FailTimes  int    `json:"fail_times"`
	RetryCount int    `json:"retry_count"`
}

var jobSeq atomic.Int64

// Atomically pop up to 10 due retry jobs from the delayed Sorted Set.
var popDueRetriesScript = redis.NewScript(`
local items = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", ARGV[1], "LIMIT", 0, 10)
if #items > 0 then
    redis.call("ZREM", KEYS[1], unpack(items))
end
return items
`)

func main() {
	ctx := context.Background()

	// Connect to Redis on host port 6382.
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6382",
	})
	defer rdb.Close()

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis ping failed: %v", err)
	}

	// Create stream and consumer group idempotently.
	if err := rdb.XGroupCreateMkStream(ctx, mainStream, consumerGroup, "0").Err(); err != nil {
		if !strings.Contains(err.Error(), "BUSYGROUP") {
			log.Fatalf("failed to create consumer group: %v", err)
		}
	}

	// Start delayed-retry scheduler and two competing workers.
	go runRetryScheduler(ctx, rdb)
	go runWorker(ctx, rdb, "worker-1")
	go runWorker(ctx, rdb, "worker-2")

	mux := http.NewServeMux()

	// POST /jobs -> enqueue work asynchronously.
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var req JobRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body"})
			return
		}
		req.Payload = strings.TrimSpace(req.Payload)
		if req.Payload == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "payload is required"})
			return
		}
		if req.Mode == "" {
			req.Mode = "normal"
		}
		if req.Mode == "flaky" && req.FailTimes <= 0 {
			req.FailTimes = 2
		}

		job := Job{
			ID:        fmt.Sprintf("job-%d-%d", time.Now().Unix()%10000, jobSeq.Add(1)),
			Payload:   req.Payload,
			Mode:      req.Mode,
			FailTimes: req.FailTimes,
		}

		streamID, err := enqueueJob(r.Context(), rdb, job)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to enqueue job"})
			return
		}

		writeJSON(w, http.StatusAccepted, map[string]any{
			"status":    "queued",
			"job_id":    job.ID,
			"stream_id": streamID,
			"mode":      job.Mode,
		})
	})

	// GET /dlq -> inspect poison-pill jobs that exhausted all retries.
	mux.HandleFunc("GET /dlq", func(w http.ResponseWriter, r *http.Request) {
		msgs, err := rdb.XRange(r.Context(), dlqStream, "-", "+").Result()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to read DLQ"})
			return
		}

		items := make([]map[string]any, 0, len(msgs))
		for _, m := range msgs {
			items = append(items, map[string]any{
				"dlq_id": m.ID,
				"fields": m.Values,
			})
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"count": len(items),
			"items": items,
		})
	})

	log.Println("Async queue server listening on :8080 (workers: worker-1, worker-2)")
	log.Fatal(http.ListenAndServe(":8080", mux))
}

func enqueueJob(ctx context.Context, rdb *redis.Client, job Job) (string, error) {
	raw, err := json.Marshal(job)
	if err != nil {
		return "", err
	}
	return rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: mainStream,
		Values: map[string]any{"data": string(raw)},
	}).Result()
}

func runRetryScheduler(ctx context.Context, rdb *redis.Client) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		nowMs := time.Now().UnixMilli()
		items, err := popDueRetriesScript.Run(ctx, rdb, []string{retryZSet}, nowMs).StringSlice()
		if err != nil {
			log.Printf("[scheduler] retry pop error: %v", err)
			continue
		}

		for _, raw := range items {
			var job Job
			if err := json.Unmarshal([]byte(raw), &job); err != nil {
				log.Printf("[scheduler] corrupt retry payload: %v", err)
				continue
			}
			if _, err := enqueueJob(ctx, rdb, job); err != nil {
				log.Printf("[scheduler] re-enqueue failed for %s: %v", job.ID, err)
				continue
			}
			log.Printf("[scheduler] re-enqueued %s (retry=%d/%d)", job.ID, job.RetryCount, maxRetries)
		}
	}
}

func runWorker(ctx context.Context, rdb *redis.Client, workerID string) {
	lastClaim := time.Now()

	for {
		// Periodically reclaim messages left unacknowledged by crashed workers.
		if time.Since(lastClaim) >= 2*time.Second {
			lastClaim = time.Now()
			claimed, _, err := rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
				Stream:   mainStream,
				Group:    consumerGroup,
				Consumer: workerID,
				MinIdle:  claimMinIdle,
				Start:    "0-0",
				Count:    5,
			}).Result()
			if err != nil && err != redis.Nil {
				log.Printf("[%s] XAUTOCLAIM error: %v", workerID, err)
			}
			for _, msg := range claimed {
				log.Printf("[%s] RECLAIMED abandoned msg=%s via XAUTOCLAIM", workerID, msg.ID)
				handleMessage(ctx, rdb, workerID, msg, true)
			}
		}

		streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    consumerGroup,
			Consumer: workerID,
			Streams:  []string{mainStream, ">"},
			Count:    1,
			Block:    1 * time.Second,
		}).Result()
		if err != nil {
			if err == redis.Nil {
				continue
			}
			log.Printf("[%s] XREADGROUP error: %v", workerID, err)
			time.Sleep(time.Second)
			continue
		}

		for _, st := range streams {
			for _, msg := range st.Messages {
				handleMessage(ctx, rdb, workerID, msg, false)
			}
		}
	}
}

func handleMessage(ctx context.Context, rdb *redis.Client, workerID string, msg redis.XMessage, reclaimed bool) {
	raw, ok := msg.Values["data"].(string)
	if !ok {
		log.Printf("[%s] dropping malformed msg=%s", workerID, msg.ID)
		_ = rdb.XAck(ctx, mainStream, consumerGroup, msg.ID).Err()
		return
	}

	var job Job
	if err := json.Unmarshal([]byte(raw), &job); err != nil {
		log.Printf("[%s] unmarshal error msg=%s: %v", workerID, msg.ID, err)
		_ = rdb.XAck(ctx, mainStream, consumerGroup, msg.ID).Err()
		return
	}

	// Simulate work latency so concurrent jobs distribute across both workers.
	time.Sleep(250 * time.Millisecond)

	// Experiment 4: simulate a hard worker crash BEFORE XACK.
	if job.Mode == "crash_once" && !reclaimed {
		log.Printf("[%s] SIMULATED CRASH on %s (msg=%s): exiting WITHOUT XACK; sleeping 6s to simulate restart",
			workerID, job.ID, msg.ID)
		time.Sleep(6 * time.Second)
		return
	}

	// Simulate transient or permanent failure modes.
	var procErr error
	switch job.Mode {
	case "always_fail":
		procErr = fmt.Errorf("downstream 500: permanent poison-pill failure")
	case "flaky":
		if job.RetryCount < job.FailTimes {
			procErr = fmt.Errorf("downstream 503: transient timeout (attempt %d)", job.RetryCount+1)
		}
	}

	if procErr != nil {
		handleFailure(ctx, rdb, workerID, msg.ID, job, procErr)
		return
	}

	// Success: acknowledge message to remove it from the PEL.
	if err := rdb.XAck(ctx, mainStream, consumerGroup, msg.ID).Err(); err != nil {
		log.Printf("[%s] XACK error msg=%s: %v", workerID, msg.ID, err)
		return
	}
	log.Printf("[%s] DONE %s payload=%q (retry=%d, reclaimed=%v)",
		workerID, job.ID, job.Payload, job.RetryCount, reclaimed)
}

func handleFailure(ctx context.Context, rdb *redis.Client, workerID, msgID string, job Job, procErr error) {
	if job.RetryCount < maxRetries {
		// Exponential backoff: 1s, 2s, 4s + random 0-249ms jitter.
		baseDelay := time.Duration(1<<job.RetryCount) * time.Second
		jitter := time.Duration(rand.Intn(250)) * time.Millisecond
		delay := baseDelay + jitter

		job.RetryCount++
		raw, _ := json.Marshal(job)
		runAt := time.Now().Add(delay).UnixMilli()

		if err := rdb.ZAdd(ctx, retryZSet, redis.Z{
			Score:  float64(runAt),
			Member: string(raw),
		}).Err(); err != nil {
			log.Printf("[%s] failed to schedule retry for %s: %v", workerID, job.ID, err)
			return
		}

		// XACK the old attempt only after the retry is durably stored in the ZSET.
		_ = rdb.XAck(ctx, mainStream, consumerGroup, msgID).Err()
		log.Printf("[%s] FAILED %s (%v) -> retry %d/%d scheduled in %v",
			workerID, job.ID, procErr, job.RetryCount, maxRetries, delay.Round(time.Millisecond))
		return
	}

	// Retries exhausted -> move poison pill to DLQ stream.
	if err := rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: dlqStream,
		Values: map[string]any{
			"job_id":             job.ID,
			"payload":            job.Payload,
			"mode":               job.Mode,
			"retries":            job.RetryCount,
			"error":              procErr.Error(),
			"original_stream_id": msgID,
			"failed_at":          time.Now().UTC().Format(time.RFC3339),
		},
	}).Err(); err != nil {
		log.Printf("[%s] failed to push %s to DLQ: %v", workerID, job.ID, err)
		return
	}

	_ = rdb.XAck(ctx, mainStream, consumerGroup, msgID).Err()
	log.Printf("[%s] MOVED TO DLQ %s after %d retries (reason: %v)",
		workerID, job.ID, job.RetryCount, procErr)
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

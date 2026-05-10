package jobqueue

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

type Job struct {
	IdempotencyKey string
	AppointmentID  string
	DoctorID       string
	OccurredAt     string
	Channel        string
	Recipient      string
	Message        string
}

type NotifyRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	Channel        string `json:"channel"`
	Recipient      string `json:"recipient"`
	Message        string `json:"message"`
}

type WorkerPool struct {
	jobs       chan Job
	rdb        *redis.Client
	gatewayURL string
	workerSize int
}

func NewWorkerPool(rdb *redis.Client, workerSize int) *WorkerPool {
	gatewayURL := os.Getenv("GATEWAY_URL")
	if gatewayURL == "" {
		gatewayURL = "http://localhost:8080"
	}

	return &WorkerPool{
		jobs:       make(chan Job, 100),
		rdb:        rdb,
		gatewayURL: gatewayURL,
		workerSize: workerSize,
	}
}

func (wp *WorkerPool) Start() {
	for i := 0; i < wp.workerSize; i++ {
		go wp.worker(i)
	}
	log.Printf("job queue: started %d workers", wp.workerSize)
}

func (wp *WorkerPool) Enqueue(job Job) {
	ctx := context.Background()
	val, err := wp.rdb.Get(ctx, "idempotency:"+job.IdempotencyKey).Result()
	if err == nil && val == "done" {
		log.Printf(`{"time":"%s","level":"info","job_id":"%s","attempt":0,"status":"duplicate","message":"job already processed, dropping"}`,
			time.Now().UTC().Format(time.RFC3339), job.IdempotencyKey)
		return
	}

	wp.logJob("info", job.IdempotencyKey, 0, "enqueued", "")

	select {
	case wp.jobs <- job:
	default:
		log.Printf("job queue: channel full, dropping job %s", job.IdempotencyKey)
	}
}

func (wp *WorkerPool) worker(id int) {
	for job := range wp.jobs {
		wp.processJob(job)
	}
}

func (wp *WorkerPool) processJob(job Job) {
	maxRetries := 3
	backoff := time.Second

	for attempt := 1; attempt <= maxRetries; attempt++ {
		wp.logJob("info", job.IdempotencyKey, attempt, "processing", "")

		err := wp.callGateway(job)
		if err == nil {
			ctx := context.Background()
			wp.rdb.Set(ctx, "idempotency:"+job.IdempotencyKey, "done", 24*time.Hour)
			wp.logJob("info", job.IdempotencyKey, attempt, "success", "")
			return
		}

		wp.logJob("warn", job.IdempotencyKey, attempt, "retry", err.Error())

		if attempt < maxRetries {
			time.Sleep(backoff)
			backoff *= 2
		}
	}

	wp.deadLetter(job)
}

func (wp *WorkerPool) callGateway(job Job) error {
	reqBody := NotifyRequest{
		IdempotencyKey: job.IdempotencyKey,
		Channel:        job.Channel,
		Recipient:      job.Recipient,
		Message:        job.Message,
	}

	data, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}

	resp, err := http.Post(wp.gatewayURL+"/notify", "application/json", bytes.NewBuffer(data))
	if err != nil {
		return fmt.Errorf("gateway unreachable: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusServiceUnavailable {
		return fmt.Errorf("gateway returned 503")
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("gateway returned %d", resp.StatusCode)
	}

	return nil
}

func (wp *WorkerPool) deadLetter(job Job) {
	entry := map[string]interface{}{
		"time":   time.Now().UTC().Format(time.RFC3339),
		"level":  "error",
		"job_id": job.IdempotencyKey,
		"status": "dead_letter",
		"error":  "max retries exceeded",
	}
	data, _ := json.Marshal(entry)
	fmt.Fprintf(os.Stderr, "%s\n", string(data))
}

func (wp *WorkerPool) logJob(level, jobID string, attempt int, status, errMsg string) {
	entry := map[string]interface{}{
		"time":    time.Now().UTC().Format(time.RFC3339),
		"level":   level,
		"job_id":  jobID,
		"attempt": attempt,
		"status":  status,
	}
	if errMsg != "" {
		entry["error"] = errMsg
	}
	data, _ := json.Marshal(entry)
	log.Println(string(data))
}

func MakeIdempotencyKey(eventType, id, occurredAt string) string {
	h := sha256.New()
	h.Write([]byte(eventType + id + occurredAt))
	return fmt.Sprintf("%x", h.Sum(nil))
}

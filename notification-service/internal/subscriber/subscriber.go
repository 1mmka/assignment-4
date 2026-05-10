package subscriber

import (
	"encoding/json"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/1mmka/ap2/notification-service/internal/jobqueue"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
)

type Subscriber struct {
	nc   *nats.Conn
	pool *jobqueue.WorkerPool
}

func Connect(natsURL string) (*Subscriber, error) {
	maxRetries := 5
	delay := time.Second

	var nc *nats.Conn
	var err error

	for i := 0; i < maxRetries; i++ {
		nc, err = nats.Connect(natsURL)
		if err == nil {
			log.Println("connected to NATS")
			break
		}
		log.Printf("failed to connect to NATS (attempt %d/%d): %v — retrying in %s", i+1, maxRetries, err, delay)
		time.Sleep(delay)
		delay *= 2
	}
	if err != nil {
		return nil, err
	}

	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		redisURL = "redis://localhost:6379"
	}
	opt, _ := redis.ParseURL(redisURL)
	rdb := redis.NewClient(opt)
	log.Println("connected to Redis")

	workerSize := 3
	if v := os.Getenv("WORKER_POOL_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			workerSize = n
		}
	}
	pool := jobqueue.NewWorkerPool(rdb, workerSize)
	pool.Start()

	return &Subscriber{nc: nc, pool: pool}, nil
}

func (s *Subscriber) Subscribe() error {
	subjects := []string{
		"doctors.created",
		"appointments.created",
		"appointments.status_updated",
	}

	for _, subject := range subjects {
		subj := subject
		_, err := s.nc.Subscribe(subj, func(msg *nats.Msg) {
			s.handleMessage(subj, msg.Data)
		})
		if err != nil {
			return err
		}
		log.Printf("subscribed to %s", subj)
	}

	return nil
}

func (s *Subscriber) handleMessage(subject string, data []byte) {
	var event map[string]interface{}
	if err := json.Unmarshal(data, &event); err != nil {
		log.Printf(`{"error":"failed to deserialize message","subject":"%s"}`, subject)
		return
	}

	logEntry := map[string]interface{}{
		"time":    time.Now().UTC().Format(time.RFC3339),
		"subject": subject,
		"event":   event,
	}
	out, _ := json.Marshal(logEntry)
	log.Println(string(out))

	if subject == "appointments.status_updated" {
		newStatus, _ := event["new_status"].(string)
		if newStatus == "done" {
			id, _ := event["id"].(string)
			occurredAt, _ := event["occurred_at"].(string)
			doctorID, _ := event["doctor_id"].(string)

			key := jobqueue.MakeIdempotencyKey("appointments.status_updated", id, occurredAt)

			job := jobqueue.Job{
				IdempotencyKey: key,
				AppointmentID:  id,
				DoctorID:       doctorID,
				OccurredAt:     occurredAt,
				Channel:        "email",
				Recipient:      "patient@clinic.kz",
				Message:        "Your appointment " + id + " with doctor " + doctorID + " is complete.",
			}

			s.pool.Enqueue(job)
		}
	}
}

func (s *Subscriber) Drain() {
	if err := s.nc.Drain(); err != nil {
		log.Printf("error draining NATS connection: %v", err)
	}
	log.Println("NATS connection drained, shutting down")
}

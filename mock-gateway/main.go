package main

import (
	"encoding/json"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"time"
)

type NotifyRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	Channel        string `json:"channel"`
	Recipient      string `json:"recipient"`
	Message        string `json:"message"`
}

type NotifyResponse struct {
	Status string `json:"status"`
}

var (
	processedKeys = make(map[string]bool)
	mu            sync.Mutex
)

func main() {
	port := os.Getenv("GATEWAY_PORT")
	if port == "" {
		port = "8080"
	}

	http.HandleFunc("/notify", handleNotify)

	log.Printf("Mock Notification Gateway running on port %s", port)
	if err := http.ListenAndServe(":"+port, nil); err != nil {
		log.Fatalf("failed to start gateway: %v", err)
	}
}

func handleNotify(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req NotifyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	logEntry := map[string]interface{}{
		"time":            time.Now().UTC().Format(time.RFC3339),
		"idempotency_key": req.IdempotencyKey,
		"channel":         req.Channel,
		"recipient":       req.Recipient,
		"message":         req.Message,
	}
	logData, _ := json.Marshal(logEntry)
	log.Println(string(logData))

	if rand.Float32() < 0.2 {
		w.WriteHeader(http.StatusServiceUnavailable)
		json.NewEncoder(w).Encode(map[string]string{"error": "service temporarily unavailable"})
		return
	}

	mu.Lock()
	defer mu.Unlock()

	w.Header().Set("Content-Type", "application/json")

	if processedKeys[req.IdempotencyKey] {
		json.NewEncoder(w).Encode(NotifyResponse{Status: "duplicate"})
		return
	}

	processedKeys[req.IdempotencyKey] = true
	json.NewEncoder(w).Encode(NotifyResponse{Status: "accepted"})
}

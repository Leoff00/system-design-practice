package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"hotels-saga/internal/contracts"
	"hotels-saga/internal/messaging"
)

type tripRequest struct {
	Destination  string `json:"destination"`
	HotelName    string `json:"hotelName"`
	FlightNumber string `json:"flightNumber"`
	CarType      string `json:"carType"`
	FailAt       string `json:"failAt,omitempty"`
}

type step struct{ service, queue, detail string }

type server struct {
	db       *pgxpool.Pool
	queue    *messaging.Client
	replyURL string
	mu       sync.Mutex
}

func main() {
	ctx := context.Background()
	endpoint := os.Getenv("SQS_ENDPOINT")
	if endpoint == "" {
		endpoint = "http://localhost:4566"
	}
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	if err := db.Ping(ctx); err != nil {
		log.Fatal(err)
	}
	queue, err := messaging.New(ctx, endpoint)
	if err != nil {
		log.Fatal(err)
	}
	replyURL, err := queue.EnsureQueue(ctx, "saga-replies")
	if err != nil {
		log.Fatal(err)
	}
	httpServer := &server{db: db, queue: queue, replyURL: replyURL}
	http.HandleFunc("POST /trips", httpServer.createTrip)
	http.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	log.Fatal(http.ListenAndServe(":4001", nil))
}

func (s *server) createTrip(w http.ResponseWriter, r *http.Request) {
	var request tripRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	if request.Destination == "" || request.HotelName == "" || request.FlightNumber == "" || request.CarType == "" {
		http.Error(w, "destination, hotelName, flightNumber, and carType are required", http.StatusBadRequest)
		return
	}
	// A single reply queue is intentionally serialized so a reply cannot be consumed by another saga.
	s.mu.Lock()
	defer s.mu.Unlock()
	sagaID := fmt.Sprintf("trip-%d", time.Now().UnixNano())
	ctx := r.Context()
	if _, err := s.db.Exec(ctx, "INSERT INTO saga_transactions (id, status) VALUES ($1, 'started')", sagaID); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	steps := []step{
		{service: "flight", queue: "flight-commands", detail: request.FlightNumber},
		{service: "hotel", queue: "hotel-commands", detail: request.HotelName},
		{service: "rent", queue: "rent-commands", detail: request.CarType},
	}
	completed := make([]step, 0, len(steps))
	for _, current := range steps {
		if err := s.call(ctx, sagaID, current, "reserve", request.Destination, request.FailAt); err != nil {
			s.compensate(ctx, sagaID, completed, request.Destination)
			_, _ = s.db.Exec(ctx, "UPDATE saga_transactions SET status = 'compensated', error = $2, completed_at = now() WHERE id = $1", sagaID, err.Error())
			writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"sagaId": sagaID, "status": "compensated", "error": err.Error()})
			return
		}
		completed = append(completed, current)
	}
	_, _ = s.db.Exec(ctx, "UPDATE saga_transactions SET status = 'completed', completed_at = now() WHERE id = $1", sagaID)
	writeJSON(w, http.StatusCreated, map[string]string{"sagaId": sagaID, "status": "completed"})
}

func (s *server) call(ctx context.Context, sagaID string, current step, action, destination, failAt string) error {
	queueURL, err := s.queue.EnsureQueue(ctx, current.queue)
	if err != nil {
		return err
	}
	if err := s.queue.Send(ctx, queueURL, contracts.Command{SagaID: sagaID, Action: action, Destination: destination, Detail: current.detail, FailAt: failAt}); err != nil {
		return err
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var reply contracts.Reply
		found, err := s.queue.ReceiveJSON(ctx, s.replyURL, &reply)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		if reply.SagaID != sagaID || reply.Service != current.service || reply.Action != action {
			return fmt.Errorf("received unexpected reply for saga %s", reply.SagaID)
		}
		if !reply.Success {
			return fmt.Errorf("%s %s failed: %s", current.service, action, reply.Error)
		}
		return nil
	}
	return fmt.Errorf("%s %s timed out", current.service, action)
}

func (s *server) compensate(ctx context.Context, sagaID string, completed []step, destination string) {
	for i := len(completed) - 1; i >= 0; i-- {
		if err := s.call(ctx, sagaID, completed[i], "compensate", destination, ""); err != nil {
			log.Printf("compensation for %s failed: %v", completed[i].service, err)
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

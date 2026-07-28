package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"hotels-event-sourcing/internal/messaging"
	"hotels-event-sourcing/internal/model"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	ctx := context.Background()
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		logger.Error("connect to read database", "error", err)
		return
	}
	defer db.Close()
	queue, err := messaging.New(ctx)
	if err != nil {
		logger.Error("create SQS client", "error", err)
		return
	}
	queueURL, err := queue.EnsureQueue(ctx, "hotel-events")
	if err != nil {
		logger.Error("ensure event queue", "error", err)
		return
	}
	go project(ctx, db, queue, queueURL, logger)
	http.HandleFunc("GET /resources/{id}", getResource(db))
	http.HandleFunc("GET /reservations/{id}", getReservation(db))
	http.HandleFunc("GET /resources/{id}/reservations", getReservations(db))
	http.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	logger.Info("query service started", "port", 5002, "queue", "hotel-events")
	if err := http.ListenAndServe(":5002", nil); err != nil {
		logger.Error("query service stopped", "error", err)
	}
}

func project(ctx context.Context, db *pgxpool.Pool, queue *messaging.Client, queueURL string, logger *slog.Logger) {
	for {
		var event model.Event
		found, err := queue.Receive(ctx, queueURL, &event)
		if err != nil {
			logger.Error("receive event failed", "queue", "hotel-events", "error", err)
			time.Sleep(time.Second)
			continue
		}
		if found {
			logger.Info("event received for projection", "event_id", event.ID, "event_type", event.Type, "resource_id", event.ResourceID, "reservation_id", event.ReservationID)
			if err := apply(ctx, db, event); err != nil {
				logger.Error("event projection failed", "event_id", event.ID, "event_type", event.Type, "error", err)
			} else {
				logger.Info("event projected", "event_id", event.ID, "event_type", event.Type, "resource_id", event.ResourceID, "reservation_id", event.ReservationID)
			}
		}
	}
}

func apply(ctx context.Context, db *pgxpool.Pool, event model.Event) error {
	switch event.Type {
	case "ResourceRegistered":
		_, err := db.Exec(ctx, "INSERT INTO resource_read (resource_id, status) VALUES ($1, 'available') ON CONFLICT (resource_id) DO NOTHING", event.ResourceID)
		return err
	case "ResourceBlocked":
		_, err := db.Exec(ctx, "UPDATE resource_read SET status = 'blocked' WHERE resource_id = $1", event.ResourceID)
		return err
	case "ReservationCreated":
		_, err := db.Exec(ctx, "INSERT INTO reservation_read (reservation_id, resource_id, customer_id, check_in, check_out, status) VALUES ($1,$2,$3,$4,$5,'created') ON CONFLICT (reservation_id) DO NOTHING", event.ReservationID, event.ResourceID, event.CustomerID, event.CheckIn, event.CheckOut)
		return err
	case "ReservationRejected":
		_, err := db.Exec(ctx, "INSERT INTO reservation_read (reservation_id, resource_id, customer_id, check_in, check_out, status) VALUES ($1,$2,$3,$4,$5,'rejected') ON CONFLICT (reservation_id) DO UPDATE SET status = 'rejected'", event.ReservationID, event.ResourceID, event.CustomerID, event.CheckIn, event.CheckOut)
		return err
	case "ReservationConfirmed":
		return updateStatus(ctx, db, event, "confirmed")
	case "ReservationCancelled":
		return updateStatus(ctx, db, event, "cancelled")
	case "CustomerCheckedIn":
		return updateStatus(ctx, db, event, "checked_in")
	case "CustomerCheckedOut":
		return updateStatus(ctx, db, event, "checked_out")
	case "ReservationRescheduled":
		_, err := db.Exec(ctx, "UPDATE reservation_read SET check_in = $2, check_out = $3 WHERE reservation_id = $1", event.ReservationID, event.CheckIn, event.CheckOut)
		return err
	}
	return nil
}
func updateStatus(ctx context.Context, db *pgxpool.Pool, event model.Event, status string) error {
	_, err := db.Exec(ctx, "UPDATE reservation_read SET status = $2 WHERE reservation_id = $1", event.ReservationID, status)
	return err
}

func getResource(db *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var resource struct {
			ID     string `json:"resourceId"`
			Status string `json:"status"`
		}
		err := db.QueryRow(r.Context(), "SELECT resource_id, status FROM resource_read WHERE resource_id = $1", r.PathValue("id")).Scan(&resource.ID, &resource.Status)
		writeResult(w, resource, err)
	}
}
func getReservation(db *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var reservation struct {
			ID         string `json:"reservationId"`
			ResourceID string `json:"resourceId"`
			CustomerID string `json:"customerId"`
			CheckIn    string `json:"checkIn"`
			CheckOut   string `json:"checkOut"`
			Status     string `json:"status"`
		}
		err := db.QueryRow(r.Context(), "SELECT reservation_id, resource_id, customer_id, check_in, check_out, status FROM reservation_read WHERE reservation_id = $1", r.PathValue("id")).Scan(&reservation.ID, &reservation.ResourceID, &reservation.CustomerID, &reservation.CheckIn, &reservation.CheckOut, &reservation.Status)
		writeResult(w, reservation, err)
	}
}
func getReservations(db *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		rows, err := db.Query(r.Context(), "SELECT reservation_id, customer_id, check_in, check_out, status FROM reservation_read WHERE resource_id = $1 ORDER BY reservation_id", r.PathValue("id"))
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		defer rows.Close()
		var result []map[string]string
		for rows.Next() {
			var reservationID, customerID, checkIn, checkOut, status string
			if err := rows.Scan(&reservationID, &customerID, &checkIn, &checkOut, &status); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
			result = append(result, map[string]string{"reservationId": reservationID, "customerId": customerID, "checkIn": checkIn, "checkOut": checkOut, "status": status})
		}
		writeResult(w, result, rows.Err())
	}
}
func writeResult(w http.ResponseWriter, value any, err error) {
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

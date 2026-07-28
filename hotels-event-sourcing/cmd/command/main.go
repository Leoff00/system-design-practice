package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"hotels-event-sourcing/internal/messaging"
	"hotels-event-sourcing/internal/model"
	"hotels-event-sourcing/internal/store"
)

type app struct {
	db       *pgxpool.Pool
	queue    *messaging.Client
	queueURL string
	logger   *slog.Logger
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	ctx := context.Background()
	db, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		logger.Error("connect to event store", "error", err)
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
	a := &app{db: db, queue: queue, queueURL: queueURL, logger: logger}
	http.HandleFunc("POST /commands", a.handleCommand)
	http.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	logger.Info("command service started", "port", 5001, "queue", "hotel-events")
	if err := http.ListenAndServe(":5001", nil); err != nil {
		logger.Error("command service stopped", "error", err)
	}
}

func (a *app) handleCommand(w http.ResponseWriter, r *http.Request) {
	var command model.Command
	if err := json.NewDecoder(r.Body).Decode(&command); err != nil {
		a.logger.Warn("command rejected: invalid JSON", "error", err)
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	a.logger.Info("command received", "command", command.Type, "resource_id", command.ResourceID, "reservation_id", command.ReservationID)
	event, status, err := a.decide(r.Context(), command)
	if err != nil {
		a.logger.Warn("command validation failed", "command", command.Type, "resource_id", command.ResourceID, "reservation_id", command.ReservationID, "error", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	event, err = store.Append(r.Context(), a.db, event)
	if err != nil {
		a.logger.Error("append event failed", "event_type", event.Type, "resource_id", event.ResourceID, "reservation_id", event.ReservationID, "error", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	a.logger.Info("event persisted", "event_id", event.ID, "event_type", event.Type, "resource_id", event.ResourceID, "reservation_id", event.ReservationID, "reason", event.Reason)
	if err := a.queue.Send(r.Context(), a.queueURL, event); err != nil {
		a.logger.Error("publish event failed", "event_id", event.ID, "event_type", event.Type, "error", err)
		http.Error(w, "event persisted but could not be published: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	a.logger.Info("event published", "event_id", event.ID, "event_type", event.Type, "queue", "hotel-events")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(event)
}

func (a *app) decide(ctx context.Context, command model.Command) (model.Event, int, error) {
	resources, reservations, err := store.LoadState(ctx, a.db)
	if err != nil {
		return model.Event{}, 0, err
	}
	event := model.Event{ResourceID: command.ResourceID, ReservationID: command.ReservationID, CustomerID: command.CustomerID, CheckIn: command.CheckIn, CheckOut: command.CheckOut, OccurredAt: time.Now().UTC()}
	reject := func(reason string) (model.Event, int, error) {
		event.Type = "ReservationRejected"
		event.Reason = reason
		return event, http.StatusUnprocessableEntity, nil
	}
	if command.ResourceID == "" {
		return model.Event{}, 0, fmt.Errorf("resourceId is required")
	}
	switch command.Type {
	case "RegisterResource":
		if resources[command.ResourceID].Registered {
			return model.Event{}, 0, fmt.Errorf("resource already registered")
		}
		event.Type = "ResourceRegistered"
	case "BlockResource":
		if !resources[command.ResourceID].Registered {
			return model.Event{}, 0, fmt.Errorf("resource is not registered")
		}
		event.Type = "ResourceBlocked"
	case "CreateReservation":
		if command.ReservationID == "" || command.CustomerID == "" || !validDates(command.CheckIn, command.CheckOut) {
			return model.Event{}, 0, fmt.Errorf("reservationId, customerId, and valid checkIn/checkOut are required")
		}
		resource := resources[command.ResourceID]
		if !resource.Registered {
			return reject("resource is not registered")
		}
		if resource.Blocked {
			return reject("resource is blocked")
		}
		if hasConflict(reservations, command.ResourceID, command.ReservationID, command.CheckIn, command.CheckOut) {
			return reject("resource is unavailable")
		}
		event.Type = "ReservationCreated"
	case "ConfirmReservation":
		if reservations[command.ReservationID].Status != "created" {
			return reject("reservation cannot be confirmed")
		}
		event.Type = "ReservationConfirmed"
	case "CancelReservation":
		status := reservations[command.ReservationID].Status
		if status != "created" && status != "confirmed" {
			return reject("reservation cannot be cancelled")
		}
		event.Type = "ReservationCancelled"
	case "CheckIn":
		if reservations[command.ReservationID].Status != "confirmed" {
			return reject("reservation is not confirmed")
		}
		event.Type = "CustomerCheckedIn"
	case "CheckOut":
		if reservations[command.ReservationID].Status != "checked_in" {
			return reject("customer is not checked in")
		}
		event.Type = "CustomerCheckedOut"
	case "RescheduleReservation":
		reservation := reservations[command.ReservationID]
		if (reservation.Status != "created" && reservation.Status != "confirmed") || !validDates(command.CheckIn, command.CheckOut) {
			return reject("reservation cannot be rescheduled with these dates")
		}
		if hasConflict(reservations, command.ResourceID, command.ReservationID, command.CheckIn, command.CheckOut) {
			return reject("resource is unavailable")
		}
		event.Type = "ReservationRescheduled"
	default:
		return model.Event{}, 0, fmt.Errorf("unknown command type %q", command.Type)
	}
	return event, http.StatusAccepted, nil
}

func validDates(checkIn, checkOut string) bool {
	start, first := time.Parse("2006-01-02", checkIn)
	end, second := time.Parse("2006-01-02", checkOut)
	return first == nil && second == nil && start.Before(end)
}
func hasConflict(reservations map[string]model.ReservationState, resourceID, ignoredID, checkIn, checkOut string) bool {
	for id, reservation := range reservations {
		if id != ignoredID && reservation.ResourceID == resourceID && (reservation.Status == "created" || reservation.Status == "confirmed" || reservation.Status == "checked_in") && checkIn < reservation.CheckOut && checkOut > reservation.CheckIn {
			return true
		}
	}
	return false
}

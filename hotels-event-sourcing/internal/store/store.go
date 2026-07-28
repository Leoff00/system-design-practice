package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"hotels-event-sourcing/internal/model"
)

func LoadState(ctx context.Context, db *pgxpool.Pool) (map[string]model.ResourceState, map[string]model.ReservationState, error) {
	rows, err := db.Query(ctx, "SELECT id, event_type, payload, occurred_at FROM events ORDER BY id")
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	resources := map[string]model.ResourceState{}
	reservations := map[string]model.ReservationState{}
	for rows.Next() {
		var event model.Event
		if err := rows.Scan(&event.ID, &event.Type, &eventPayload{event: &event}, &event.OccurredAt); err != nil {
			return nil, nil, err
		}
		apply(resources, reservations, event)
	}
	return resources, reservations, rows.Err()
}

type eventPayload struct{ event *model.Event }

func (p *eventPayload) Scan(src any) error {
	switch value := src.(type) {
	case string:
		return json.Unmarshal([]byte(value), p.event)
	case []byte:
		return json.Unmarshal(value, p.event)
	default:
		return fmt.Errorf("unexpected event payload type %T", src)
	}
}

func Append(ctx context.Context, db *pgxpool.Pool, event model.Event) (model.Event, error) {
	payload, err := json.Marshal(event)
	if err != nil {
		return event, err
	}
	err = db.QueryRow(ctx, "INSERT INTO events (event_type, resource_id, reservation_id, payload) VALUES ($1, $2, NULLIF($3, ''), $4) RETURNING id, occurred_at", event.Type, event.ResourceID, event.ReservationID, payload).Scan(&event.ID, &event.OccurredAt)
	return event, err
}

func apply(resources map[string]model.ResourceState, reservations map[string]model.ReservationState, event model.Event) {
	resource := resources[event.ResourceID]
	switch event.Type {
	case "ResourceRegistered":
		resource.Registered = true
		resources[event.ResourceID] = resource
	case "ResourceBlocked":
		resource.Blocked = true
		resources[event.ResourceID] = resource
	case "ReservationCreated":
		reservations[event.ReservationID] = model.ReservationState{ResourceID: event.ResourceID, CustomerID: event.CustomerID, CheckIn: event.CheckIn, CheckOut: event.CheckOut, Status: "created"}
	case "ReservationConfirmed":
		reservation := reservations[event.ReservationID]
		reservation.Status = "confirmed"
		reservations[event.ReservationID] = reservation
	case "ReservationCancelled":
		reservation := reservations[event.ReservationID]
		reservation.Status = "cancelled"
		reservations[event.ReservationID] = reservation
	case "CustomerCheckedIn":
		reservation := reservations[event.ReservationID]
		reservation.Status = "checked_in"
		reservations[event.ReservationID] = reservation
	case "CustomerCheckedOut":
		reservation := reservations[event.ReservationID]
		reservation.Status = "checked_out"
		reservations[event.ReservationID] = reservation
	case "ReservationRescheduled":
		reservation := reservations[event.ReservationID]
		reservation.CheckIn = event.CheckIn
		reservation.CheckOut = event.CheckOut
		reservations[event.ReservationID] = reservation
	}
}

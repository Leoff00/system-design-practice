package model

import "time"

type Command struct {
	Type          string `json:"type"`
	ResourceID    string `json:"resourceId"`
	ReservationID string `json:"reservationId,omitempty"`
	CustomerID    string `json:"customerId,omitempty"`
	CheckIn       string `json:"checkIn,omitempty"`
	CheckOut      string `json:"checkOut,omitempty"`
}

type Event struct {
	ID            int64     `json:"id,omitempty"`
	Type          string    `json:"type"`
	ResourceID    string    `json:"resourceId"`
	ReservationID string    `json:"reservationId,omitempty"`
	CustomerID    string    `json:"customerId,omitempty"`
	CheckIn       string    `json:"checkIn,omitempty"`
	CheckOut      string    `json:"checkOut,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	OccurredAt    time.Time `json:"occurredAt"`
}

type ResourceState struct{ Registered, Blocked bool }

type ReservationState struct {
	ResourceID string
	CustomerID string
	CheckIn    string
	CheckOut   string
	Status     string
}

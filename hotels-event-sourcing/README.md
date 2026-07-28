# Hotel Event Sourcing

Two Go 1.26.2 applications demonstrate CQRS with event sourcing:

- `command` (`:5001`) validates commands, appends immutable records to `events`, and publishes them to MiniStack SQS.
- `query` (`:5002`) consumes the events and updates `resource_read` and `reservation_read` for fast reads.

## Run

```sh
docker compose up --build
```

Follow the structured JSON logs from both applications:

```sh
docker compose logs -f command query
```

Register a hotel room, then create and confirm a reservation:

```sh
curl -X POST localhost:5001/commands -H 'Content-Type: application/json' -d '{"type":"RegisterResource","resourceId":"room-101"}'
curl -X POST localhost:5001/commands -H 'Content-Type: application/json' -d '{"type":"CreateReservation","resourceId":"room-101","reservationId":"res-1","customerId":"customer-1","checkIn":"2026-08-01","checkOut":"2026-08-03"}'
curl -X POST localhost:5001/commands -H 'Content-Type: application/json' -d '{"type":"ConfirmReservation","resourceId":"room-101","reservationId":"res-1"}'
curl localhost:5002/reservations/res-1
```

Supported commands: `RegisterResource`, `BlockResource`, `CreateReservation`, `ConfirmReservation`, `CancelReservation`, `CheckIn`, `CheckOut`, and `RescheduleReservation`. Invalid reservation actions create a `ReservationRejected` event and return `422`.

The query model is eventually consistent: wait briefly after a command for its event to be projected. PostgreSQL is available at `localhost:5432` with database/user/password `events`.

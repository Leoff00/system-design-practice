CREATE TABLE hotels (
    id BIGSERIAL PRIMARY KEY,
    saga_id TEXT NOT NULL UNIQUE,
    destination TEXT NOT NULL,
    hotel_name TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE flights_reserve (
    id BIGSERIAL PRIMARY KEY,
    saga_id TEXT NOT NULL UNIQUE,
    destination TEXT NOT NULL,
    flight_number TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE rents (
    id BIGSERIAL PRIMARY KEY,
    saga_id TEXT NOT NULL UNIQUE,
    destination TEXT NOT NULL,
    car_type TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE saga_transactions (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ
);

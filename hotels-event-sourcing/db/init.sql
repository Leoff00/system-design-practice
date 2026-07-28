CREATE TABLE events (
    id BIGSERIAL PRIMARY KEY,
    event_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    reservation_id TEXT,
    payload JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX events_resource_id_idx ON events (resource_id, id);

CREATE TABLE resource_read (
    resource_id TEXT PRIMARY KEY,
    status TEXT NOT NULL
);

CREATE TABLE reservation_read (
    reservation_id TEXT PRIMARY KEY,
    resource_id TEXT NOT NULL,
    customer_id TEXT NOT NULL DEFAULT '',
    check_in TEXT NOT NULL DEFAULT '',
    check_out TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL
);

CREATE INDEX reservation_read_resource_id_idx ON reservation_read (resource_id);

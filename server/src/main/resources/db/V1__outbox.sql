CREATE TABLE endpoint (
  id text PRIMARY KEY,
  url text NOT NULL,
  secret text NOT NULL,
  previous_secret text,
  previous_secret_expires_at timestamptz,
  event_types text[] NOT NULL DEFAULT '{}',   -- empty means all types
  created_at timestamptz NOT NULL DEFAULT now()
);

-- Written by the application in the same transaction as the business change.
-- payload is text, not jsonb, so the signed bytes are exactly what was stored.
CREATE TABLE outbox (
  id bigserial PRIMARY KEY,
  event_id text NOT NULL UNIQUE,
  event_type text NOT NULL,
  entity_id text NOT NULL,
  entity_version bigint NOT NULL,
  payload text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  processed_at timestamptz
);
CREATE INDEX outbox_unprocessed ON outbox (id) WHERE processed_at IS NULL;

-- One row per (event, endpoint). Finished rows are removed by retention, not by the dispatcher.
CREATE TABLE delivery (
  id bigserial PRIMARY KEY,
  event_id text NOT NULL,
  endpoint_id text NOT NULL REFERENCES endpoint (id),
  lane text NOT NULL DEFAULT 'live',
  event_type text NOT NULL,
  entity_id text NOT NULL,
  entity_version bigint NOT NULL,
  payload text NOT NULL,
  status text NOT NULL DEFAULT 'ready' CHECK (status IN ('ready', 'done', 'dead')),
  attempts int NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  locked_until timestamptz,                    -- lease; a crashed dispatcher's rows become claimable again
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (endpoint_id, event_id, lane)
);
CREATE INDEX delivery_ready ON delivery (next_attempt_at) WHERE status = 'ready';

CREATE TABLE attempt (
  id bigserial,
  delivery_id bigint NOT NULL,
  endpoint_id text NOT NULL,
  attempted_at timestamptz NOT NULL DEFAULT now(),
  status_code int,
  error text,
  duration_ms int,
  PRIMARY KEY (id, attempted_at)
) PARTITION BY RANGE (attempted_at);
CREATE TABLE attempt_default PARTITION OF attempt DEFAULT;

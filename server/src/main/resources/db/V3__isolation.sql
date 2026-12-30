ALTER TABLE endpoint
  ADD COLUMN max_concurrency int NOT NULL DEFAULT 8 CHECK (max_concurrency > 0),
  ADD COLUMN ordering text NOT NULL DEFAULT 'entity' CHECK (ordering IN ('none', 'entity', 'endpoint')),
  ADD COLUMN consecutive_failures int NOT NULL DEFAULT 0,
  ADD COLUMN circuit_open_until timestamptz;

-- live: first attempt. retry: failed at least once. replay: re-queued by a receiver or an operator.
ALTER TABLE delivery ADD CONSTRAINT delivery_lane_check CHECK (lane IN ('live', 'retry', 'replay'));
CREATE INDEX delivery_ready_entity ON delivery (endpoint_id, entity_id, seq) WHERE status = 'ready';
CREATE INDEX delivery_ready_lane ON delivery (endpoint_id, lane, seq) WHERE status = 'ready';

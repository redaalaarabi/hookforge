-- Gapless per-endpoint sequence. A locked counter row is updated inside the relay transaction,
-- so a rollback also rolls back the number. A PostgreSQL SEQUENCE would leave gaps.
CREATE TABLE sequence_counter (
  endpoint_id text NOT NULL REFERENCES endpoint (id),
  lane text NOT NULL,
  last_seq bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (endpoint_id, lane)
);

ALTER TABLE delivery ADD COLUMN seq bigint;
CREATE UNIQUE INDEX delivery_endpoint_seq ON delivery (endpoint_id, seq);
CREATE INDEX delivery_endpoint_status ON delivery (endpoint_id, seq) WHERE status = 'ready';

-- The outbox payload must be valid JSON because it is embedded in the signed envelope.
ALTER TABLE outbox ADD CONSTRAINT outbox_payload_is_json CHECK (payload::jsonb IS NOT NULL);

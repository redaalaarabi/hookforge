-- While an old snapshot is open PostgreSQL cannot remove dead row versions, and an index scan has to visit the
-- heap for every one it passes. So every hot lookup must be able to start past them.

-- Sequence counter: append one row per relay batch and read the highest, instead of updating one row per event.
ALTER TABLE sequence_counter DROP CONSTRAINT sequence_counter_pkey;
ALTER TABLE sequence_counter ADD PRIMARY KEY (endpoint_id, lane, last_seq);

-- Outbox: the writing transaction's id lets the relay find rows that committed late without rescanning from the
-- start. Existing rows get 0 and are found by a relay's first scan, which reads by id.
-- The index is deliberately not partial. A partial index on unprocessed rows looks almost empty to the planner,
-- which then uses it for lookups it does not narrow and reads the dead entry of every processed row.
ALTER TABLE outbox ADD COLUMN txid xid8 NOT NULL DEFAULT '0';
ALTER TABLE outbox ALTER COLUMN txid SET DEFAULT pg_current_xact_id();
CREATE INDEX outbox_txid ON outbox (txid);

-- An index that holds finished deliveries and can be searched by endpoint, lane or sequence number can serve a
-- lookup of pending ones, and the planner sometimes picks it, reading every delivery the endpoint ever had. The two
-- unique indexes only have to enforce uniqueness, so they are built on expressions that no query uses. The index
-- used for finished deliveries excludes pending ones.
ALTER TABLE delivery DROP CONSTRAINT delivery_endpoint_id_event_id_lane_key;
CREATE UNIQUE INDEX delivery_unique_event ON delivery ((event_id || ''), (endpoint_id || ''), (lane || ''));
DROP INDEX delivery_endpoint_seq;
CREATE UNIQUE INDEX delivery_unique_seq ON delivery ((seq + 0), (endpoint_id || ''));
CREATE INDEX delivery_finished ON delivery (endpoint_id, seq) WHERE status <> 'ready';

-- Pending deliveries, read for one endpoint and lane from a sequence number onwards.
CREATE INDEX delivery_pending ON delivery (endpoint_id, lane, seq) WHERE status = 'ready';
-- Requests in flight, read from the same sequence number onwards.
CREATE INDEX delivery_leased ON delivery (endpoint_id, lane, seq) WHERE status = 'ready' AND locked_until IS NOT NULL;
DROP INDEX delivery_ready;
DROP INDEX delivery_endpoint_status;
DROP INDEX delivery_ready_entity;
DROP INDEX delivery_ready_lane;
DROP INDEX outbox_unprocessed;

-- Dispatchers read the live lane from a remembered sequence number, which is only safe while nothing returns to it.
-- Retries and replays have their own lanes; the database refuses anything else.
CREATE FUNCTION forbid_return_to_live_lane() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'delivery % cannot return to the live lane; use lane retry or replay', OLD.id;
END $$;
CREATE TRIGGER delivery_live_lane_is_append_only BEFORE UPDATE OF status, lane ON delivery FOR EACH ROW
  WHEN (NEW.status = 'ready' AND NEW.lane = 'live' AND (OLD.status <> 'ready' OR OLD.lane <> 'live'))
  EXECUTE FUNCTION forbid_return_to_live_lane();

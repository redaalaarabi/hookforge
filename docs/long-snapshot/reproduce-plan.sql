-- Reproduces the collapse of the claim query before the fix (schema V1 to V4). Run on an empty database, with
-- session A holding the snapshot and session B doing the rest. Ten endpoints 'ep0' to 'ep9' must exist.
ALTER TABLE delivery SET (autovacuum_enabled = false);
INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload, seq, status)
  SELECT 'e' || g, 'ep' || (g % 10), 't', 'x' || g, 1, '{}', g, 'ready' FROM generate_series(1, 2000) g;
UPDATE delivery SET status = 'done';
VACUUM ANALYZE delivery;
-- session A: BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM delivery;   (leave open)
INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload, seq, status)
  SELECT 'e' || g, 'ep' || (g % 10), 't', 'x' || g, 1, '{}', g, 'ready' FROM generate_series(2001, 22000) g;
UPDATE delivery SET status = 'done' WHERE status = 'ready';
ANALYZE delivery;   -- statistics taken while the queue is empty
INSERT INTO delivery (event_id, endpoint_id, event_type, entity_id, entity_version, payload, seq, status)
  SELECT 'e' || g, 'ep' || (g % 10), 't', 'x' || g, 1, '{}', g, 'ready' FROM generate_series(30001, 42000) g;
-- The claim of deb109e. 365f180 adds "AND x.entity_id <> ALL (busy entities)" and gets the same plan.
EXPLAIN (ANALYZE, BUFFERS)
SELECT x.id FROM delivery x
WHERE x.endpoint_id = 'ep1' AND x.lane = 'live' AND x.status = 'ready' AND x.next_attempt_at <= now()
  AND (x.locked_until IS NULL OR x.locked_until < now())
  AND NOT EXISTS (SELECT 1 FROM delivery p WHERE p.endpoint_id = x.endpoint_id AND p.status = 'ready'
                    AND p.lane <> 'replay' AND p.entity_id = x.entity_id AND p.seq < x.seq)
ORDER BY x.seq LIMIT 8 FOR UPDATE SKIP LOCKED;

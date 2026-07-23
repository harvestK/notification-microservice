-- =============================================================================
-- Migration 001 — Create idempotency table: events
-- =============================================================================
-- Purpose : Prevent duplicate notification delivery when RabbitMQ redelivers
--           a message (network glitch, consumer crash before ACK, etc.).
--           Each successfully processed event is recorded here.  Before
--           processing a message the worker queries this table; if the
--           event_id is already present the message is ACKed and skipped.
--
-- Table   : events
-- Applied : run once, manually or via migration tool (Alembic / Flyway / psql)
-- Rollback: 001_rollback_events_table.sql (see below)
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 1. Table
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS events (
    id           SERIAL                      PRIMARY KEY,

    -- Idempotency key — UUID supplied by the producer, or auto-generated
    -- by the consumer when the field is absent.
    event_id     VARCHAR(255)                NOT NULL,

    -- Business event type for observability (e.g. 'PAYMENT_SUCCESS').
    event_type   VARCHAR(100)                NOT NULL,

    -- SHA-256 hex digest of the canonical JSON payload.
    -- Helps detect "same event_id, different payload" producer bugs.
    payload_hash CHAR(64)                    NOT NULL,

    -- Wall-clock timestamp; used for TTL-based housekeeping / purging.
    processed_at TIMESTAMP WITH TIME ZONE    NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE  events                IS 'Idempotency log — one row per successfully processed event.';
COMMENT ON COLUMN events.event_id       IS 'Unique idempotency key (UUID from producer or auto-generated).';
COMMENT ON COLUMN events.event_type     IS 'Business event type string (mirrors RabbitMQ message field).';
COMMENT ON COLUMN events.payload_hash   IS 'SHA-256(canonical JSON payload) for duplicate-payload detection.';
COMMENT ON COLUMN events.processed_at   IS 'UTC timestamp when the event was first processed successfully.';

-- ---------------------------------------------------------------------------
-- 2. Unique index — the cornerstone of idempotency
--    Enforced at DB level so concurrent consumers racing on the same
--    event_id can only commit ONE row; the loser gets a unique-violation
--    error and gracefully defers to the winner.
-- ---------------------------------------------------------------------------
CREATE UNIQUE INDEX IF NOT EXISTS uq_events_event_id
    ON events (event_id);

-- ---------------------------------------------------------------------------
-- 3. Supporting indexes
-- ---------------------------------------------------------------------------

-- Lookup by event_type for dashboards / replay tooling
CREATE INDEX IF NOT EXISTS ix_events_event_type
    ON events (event_type);

-- Lookup by time for purging / analytics queries
CREATE INDEX IF NOT EXISTS ix_events_processed_at
    ON events (processed_at DESC);

-- ---------------------------------------------------------------------------
-- 4. Optional — partition-ready composite index (enable if using pg_partman)
-- ---------------------------------------------------------------------------
-- CREATE INDEX IF NOT EXISTS ix_events_type_at
--     ON events (event_type, processed_at DESC);


-- =============================================================================
-- Rollback script (save separately as 001_rollback_events_table.sql)
-- =============================================================================
-- DROP INDEX IF EXISTS ix_events_processed_at;
-- DROP INDEX IF EXISTS ix_events_event_type;
-- DROP INDEX IF EXISTS uq_events_event_id;
-- DROP TABLE IF EXISTS events;
-- =============================================================================


-- ---------------------------------------------------------------------------
-- 5. Verification query (run after applying to confirm structure)
-- ---------------------------------------------------------------------------
-- SELECT
--     column_name,
--     data_type,
--     character_maximum_length,
--     is_nullable,
--     column_default
-- FROM information_schema.columns
-- WHERE table_name = 'events'
-- ORDER BY ordinal_position;
--
-- SELECT indexname, indexdef
-- FROM pg_indexes
-- WHERE tablename = 'events';
-- ---------------------------------------------------------------------------

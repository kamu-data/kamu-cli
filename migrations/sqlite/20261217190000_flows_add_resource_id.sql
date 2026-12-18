/* ------------------------------ */

-- The permanent resource ID of a flow, by which the tasks it owns refer to it.
-- A flow is not stored as a resource
--
-- `sqlx` stores UUIDs in SQLite as 16-byte blobs, so the backfill writes blobs.
-- SQLite cannot add NOT NULL to an existing column; the backfill fills every
-- row and the event store always supplies an ID

ALTER TABLE flows
    ADD COLUMN resource_id CHAR(36);

UPDATE flows
    SET resource_id = randomblob(16)
    WHERE resource_id IS NULL;

CREATE UNIQUE INDEX idx_flows_resource_id ON flows (resource_id);

/* ------------------------------ */

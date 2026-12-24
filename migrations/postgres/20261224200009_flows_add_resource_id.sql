/* ------------------------------ */

-- The permanent resource ID of a flow, by which the tasks it owns refer to it.
-- A flow is not stored as a resource

ALTER TABLE flows
    ADD COLUMN resource_id UUID;

UPDATE flows
    SET resource_id = gen_random_uuid()
    WHERE resource_id IS NULL;

ALTER TABLE flows
    ALTER COLUMN resource_id SET NOT NULL;

CREATE UNIQUE INDEX idx_flows_resource_id ON flows (resource_id);

/* ------------------------------ */

/* ------------------------------ */

-- Admitted tasks waiting to run, and the claim of each running one. Knows a
-- task only by its ID, kind and concurrency key: no foreign key to the task
CREATE TABLE task_queue (
    task_id             UUID PRIMARY KEY,
    task_kind           TEXT NOT NULL,
    concurrency_key     TEXT NULL,
    priority            INTEGER NOT NULL,
    sequence            BIGINT GENERATED ALWAYS AS IDENTITY,
    enqueued_at         TIMESTAMPTZ NOT NULL,
    reschedule_attempts INTEGER NOT NULL DEFAULT 0,

    claim_token         UUID NULL UNIQUE,
    worker_id           TEXT NULL,
    claimed_at          TIMESTAMPTZ NULL,

    CONSTRAINT task_queue_claim_columns_together CHECK (
        (claim_token IS NULL) = (worker_id IS NULL)
        AND (claim_token IS NULL) = (claimed_at IS NULL)
    )
);

-- One claim per concurrency key
CREATE UNIQUE INDEX idx_task_queue_claimed_concurrency_key
    ON task_queue (concurrency_key)
    WHERE claim_token IS NOT NULL;

CREATE INDEX idx_task_queue_claim_candidates
    ON task_queue (task_kind, priority DESC, sequence)
    WHERE claim_token IS NULL;

-- Head of line: the oldest entry of a key
CREATE INDEX idx_task_queue_concurrency_key_sequence
    ON task_queue (concurrency_key, sequence)
    WHERE concurrency_key IS NOT NULL;

/* ------------------------------ */

-- Wakes the worker agents of every kind that may have a claimable entry now,
-- on channel `task_queue_<kind>`: the entry's own kind when it is inserted or
-- its claim is cleared, and when an entry with a concurrency key is deleted or
-- requeued, every kind with an entry left on that key. Naming only the next
-- head would miss a kind when concurrent transactions delete entries of one
-- key, or when entries of a key committed out of sequence order. Postgres
-- collapses duplicate notifications per transaction

CREATE OR REPLACE FUNCTION notify_task_queue_changed()
    RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    changed_key TEXT;
BEGIN
    IF TG_OP <> 'DELETE' THEN
        PERFORM pg_notify('task_queue_' || NEW.task_kind, '');
    END IF;

    IF TG_OP = 'DELETE' THEN
        changed_key := OLD.concurrency_key;
    ELSIF TG_OP = 'UPDATE' THEN
        changed_key := NEW.concurrency_key;
    END IF;

    IF changed_key IS NOT NULL THEN
        PERFORM pg_notify('task_queue_' || kinds.task_kind, '')
            FROM (
                SELECT DISTINCT task_kind FROM task_queue WHERE concurrency_key = changed_key
            ) AS kinds;
    END IF;
    RETURN NULL;
END $$;

CREATE TRIGGER task_queue_insert_notify
    AFTER INSERT ON task_queue
    FOR EACH ROW EXECUTE FUNCTION notify_task_queue_changed();

CREATE TRIGGER task_queue_requeue_notify
    AFTER UPDATE OF claim_token ON task_queue
    FOR EACH ROW
    WHEN (OLD.claim_token IS NOT NULL AND NEW.claim_token IS NULL)
    EXECUTE FUNCTION notify_task_queue_changed();

CREATE TRIGGER task_queue_delete_notify
    AFTER DELETE ON task_queue
    FOR EACH ROW EXECUTE FUNCTION notify_task_queue_changed();

/* ------------------------------ */

/* ------------------------------ */

-- Admitted tasks waiting to run, and the claim of each running one. Knows a
-- task only by its ID, kind and concurrency key: no foreign key to the task
CREATE TABLE task_queue (
    sequence            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id             CHAR(36) NOT NULL UNIQUE,
    task_kind           TEXT NOT NULL,
    concurrency_key     TEXT NULL,
    priority            INTEGER NOT NULL,
    enqueued_at         TIMESTAMPTZ NOT NULL,
    reschedule_attempts INTEGER NOT NULL DEFAULT 0,

    claim_token         CHAR(36) NULL UNIQUE,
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

-- A change counter per kind, polled by the worker agents of that kind. Bumped
-- for every kind that may have a claimable entry now: the entry's own kind
-- when it is inserted or its claim is cleared, and when an entry with a
-- concurrency key is deleted or requeued, every kind with an entry left on
-- that key, as the Postgres triggers do
CREATE TABLE task_queue_wakeups (
    task_kind TEXT PRIMARY KEY NOT NULL,
    change_id INTEGER NOT NULL
);

CREATE TRIGGER task_queue_insert_wakeup
    AFTER INSERT ON task_queue
BEGIN
    INSERT OR IGNORE INTO task_queue_wakeups (task_kind, change_id)
        VALUES (NEW.task_kind, 0);
    UPDATE task_queue_wakeups SET change_id = change_id + 1
        WHERE task_kind = NEW.task_kind;
END;

CREATE TRIGGER task_queue_requeue_wakeup
    AFTER UPDATE OF claim_token ON task_queue
    WHEN OLD.claim_token IS NOT NULL AND NEW.claim_token IS NULL
BEGIN
    UPDATE task_queue_wakeups SET change_id = change_id + 1
        WHERE task_kind = NEW.task_kind
            OR task_kind IN (
                SELECT task_kind FROM task_queue WHERE concurrency_key = NEW.concurrency_key
            );
END;

-- Every kind left on the key already has a counter row: its insert created it
CREATE TRIGGER task_queue_delete_wakeup
    AFTER DELETE ON task_queue
    WHEN OLD.concurrency_key IS NOT NULL
BEGIN
    UPDATE task_queue_wakeups SET change_id = change_id + 1
        WHERE task_kind IN (
            SELECT task_kind FROM task_queue WHERE concurrency_key = OLD.concurrency_key
        );
END;

/* ------------------------------ */

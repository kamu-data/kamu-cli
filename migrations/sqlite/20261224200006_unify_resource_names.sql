/*
 * A dataset's name is a resource name: same column name and length limit in both tables.
 *
 * SQLite cannot alter a column's type, and rebuilding a table inside a migration's transaction
 * would cascade-delete the rows that reference it. The stored values do not depend on the declared
 * length, so only the declarations are edited (https://www.sqlite.org/lang_altertable.html#otheralter).
 */

PRAGMA writable_schema = ON;

UPDATE sqlite_schema
    SET sql = REPLACE(sql, 'resource_name          VARCHAR(200)', 'resource_name          VARCHAR(128)')
    WHERE type = 'table' AND name = 'resources';

UPDATE sqlite_schema
    SET sql = REPLACE(sql, 'dataset_name VARCHAR(100)', 'dataset_name VARCHAR(128)')
    WHERE type = 'table' AND name = 'dataset_entries';

PRAGMA writable_schema = RESET;

DROP INDEX idx_dataset_entries_owner_id_dataset_name;

ALTER TABLE dataset_entries
    RENAME COLUMN dataset_name TO resource_name;

CREATE UNIQUE INDEX idx_dataset_entries_owner_id_resource_name
    ON dataset_entries (owner_id, LOWER(resource_name));

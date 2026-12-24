/* A dataset's name is a resource name: same column name and length limit in both tables */

ALTER TABLE resources
    ALTER COLUMN resource_name TYPE VARCHAR(128);

ALTER TABLE dataset_entries
    ALTER COLUMN dataset_name TYPE VARCHAR(128);

ALTER TABLE dataset_entries
    RENAME COLUMN dataset_name TO resource_name;

ALTER INDEX idx_dataset_entries_owner_id_dataset_name
    RENAME TO idx_dataset_entries_owner_id_resource_name;

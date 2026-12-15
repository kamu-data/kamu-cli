/* Rebuildable projection of the dataset a resource works on, taken from its spec.
   The dataset belongs to another bounded context and may be gone. */
CREATE TABLE resource_target_datasets_projection (
    resource_id             CHAR(36) NOT NULL PRIMARY KEY,
    dataset_id              VARCHAR(100) NOT NULL,

    CONSTRAINT fk_resource_target_datasets_projection_resource_id
        FOREIGN KEY (resource_id) REFERENCES resources(resource_id) ON DELETE CASCADE
);

CREATE INDEX idx_resource_target_datasets_projection_dataset_id
    ON resource_target_datasets_projection (dataset_id, resource_id);

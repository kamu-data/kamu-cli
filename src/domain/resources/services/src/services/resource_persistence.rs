// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use event_sourcing::{EventID, EventStore};
use internal_error::ErrorIntoInternal;

use crate::domain::{
    CreateResourceError,
    DeclarativeResource,
    DeclarativeResourceState,
    EventSourcedResource,
    InvariantViolationOf,
    ResourceID,
    ResourceLabelProjectionRepository,
    ResourceOwnerProjectionRepository,
    ResourceRepository,
    ResourceSchemaProvider,
    ResourceSnapshotUpdate,
    ResourceTargetProjectionRepository,
    UpdateResourceError,
    owner_ids,
    string_label_entries,
};
use crate::{
    ResourceDurableStateValidator,
    ResourceExtensionSchemaRegistry,
    ResourceExtensionState,
    ResourcePersistenceError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Commits aggregate changes as events and a snapshot. Internal to this
/// crate: a write that skips the use cases and `ResourceLifecycleService`
/// would skip their checks and messages.
#[async_trait::async_trait]
pub trait ResourcePersistenceService<R: EventSourcedResource>: Send + Sync {
    async fn create(&self, resource: &mut R) -> Result<(), ResourcePersistenceError>;

    async fn save(&self, resource: &mut R) -> Result<(), ResourcePersistenceError>;

    /// Saves the resources in one batch; fails with a concurrent modification
    /// when any of them changed since it was loaded.
    async fn save_many(&self, resources: &mut [R]) -> Result<(), ResourcePersistenceError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ResourcePersistenceService<R>)]
pub struct ResourcePersistenceServiceImpl<R: EventSourcedResource + ResourceSchemaProvider> {
    resource_repository: Arc<dyn ResourceRepository>,
    label_projection_repository: Arc<dyn ResourceLabelProjectionRepository>,
    owner_projection_repository: Arc<dyn ResourceOwnerProjectionRepository>,
    target_projection_repository: Arc<dyn ResourceTargetProjectionRepository>,
    event_store: Arc<dyn EventStore<R::ResourceState>>,
    extension_schema_registry: Arc<ResourceExtensionSchemaRegistry>,
}

impl<R> ResourcePersistenceServiceImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::LifecycleError: InvariantViolationOf<<R as DeclarativeResource>::ResourceState>,
    R::Spec: serde::Serialize,
{
    fn validate(&self, resource: &R) -> Result<(), ResourcePersistenceError> {
        let stored = resource
            .aggregate()
            .stored_state()
            .map(|stored| ResourceExtensionState {
                headers: stored.headers(),
                status: stored.status(),
            });

        ResourceDurableStateValidator::new(self.extension_schema_registry.as_ref())
            .validate_changes(
                R::type_uri(),
                ResourceExtensionState {
                    headers: resource.headers(),
                    status: resource.status(),
                },
                stored,
            )
            .map_err(ResourcePersistenceError::InvalidDurableState)
    }

    async fn sync_snapshot(
        &self,
        resource: &R,
        stored: StoredBeforeSave,
    ) -> Result<(), ResourcePersistenceError> {
        self.sync_snapshots(std::slice::from_ref(resource), vec![stored])
            .await
    }

    async fn sync_snapshots(
        &self,
        resources: &[R],
        stored: Vec<StoredBeforeSave>,
    ) -> Result<(), ResourcePersistenceError> {
        let updates = resources
            .iter()
            .zip(&stored)
            .map(|(resource, stored)| {
                Ok(ResourceSnapshotUpdate {
                    snapshot: resource.make_resource_snapshot()?,
                    expected_last_event_id: stored.last_event_id,
                })
            })
            .collect::<Result<Vec<_>, ResourcePersistenceError>>()?;

        match self.resource_repository.update_resources(&updates).await {
            Ok(()) => {}
            Err(UpdateResourceError::ConcurrentModification(err)) => {
                return Err(ResourcePersistenceError::ConcurrentModification(err));
            }
            Err(UpdateResourceError::Duplicate(err)) => {
                return Err(ResourcePersistenceError::Internal(
                    err.int_err().with_context(
                        "Unexpected duplicate resource state while syncing resources",
                    ),
                ));
            }
            Err(UpdateResourceError::Internal(err)) => {
                return Err(ResourcePersistenceError::Internal(err));
            }
        }

        for ((resource, update), stored) in resources.iter().zip(&updates).zip(stored) {
            self.label_projection_repository
                .replace_entries(
                    &update.snapshot.id,
                    &string_label_entries(&update.snapshot.headers.labels),
                )
                .await
                .map_err(ResourcePersistenceError::Internal)?;

            // Rarely change, unlike the statuses most saves are about
            let owner_ids = owner_ids(update.snapshot.headers.owner_references.as_ref());
            if owner_ids != stored.owner_ids {
                self.owner_projection_repository
                    .replace_owners(&update.snapshot.id, &owner_ids)
                    .await
                    .map_err(ResourcePersistenceError::Internal)?;
            }

            let target_dataset_id = target_dataset_id::<R>(resource.spec());
            if target_dataset_id != stored.target_dataset_id {
                self.target_projection_repository
                    .replace_target(&update.snapshot.id, target_dataset_id.as_ref())
                    .await
                    .map_err(ResourcePersistenceError::Internal)?;
            }
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl<R> ResourcePersistenceService<R> for ResourcePersistenceServiceImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::LifecycleError: InvariantViolationOf<<R as DeclarativeResource>::ResourceState>,
    R::Spec: serde::Serialize,
{
    async fn create(&self, resource: &mut R) -> Result<(), ResourcePersistenceError> {
        self.validate(resource)?;
        let snapshot = resource.make_resource_snapshot()?;
        let stored = StoredBeforeSave::of(resource);

        match self.resource_repository.create_resource(&snapshot).await {
            Ok(()) => {}
            Err(CreateResourceError::Duplicate(err)) => {
                return Err(ResourcePersistenceError::Duplicate(err));
            }
            Err(CreateResourceError::Internal(err)) => {
                return Err(ResourcePersistenceError::Internal(err));
            }
        }

        resource
            .aggregate_mut()
            .save(self.event_store.as_ref())
            .await?;

        self.sync_snapshot(resource, stored).await
    }

    async fn save(&self, resource: &mut R) -> Result<(), ResourcePersistenceError> {
        let stored = StoredBeforeSave::of(resource);
        self.validate(resource)?;

        resource
            .aggregate_mut()
            .save(self.event_store.as_ref())
            .await?;

        self.sync_snapshot(resource, stored).await
    }

    async fn save_many(&self, resources: &mut [R]) -> Result<(), ResourcePersistenceError> {
        for resource in resources.iter() {
            self.validate(resource)?;
        }
        let stored = resources
            .iter()
            .map(StoredBeforeSave::of)
            .collect::<Vec<_>>();

        event_sourcing::Aggregate::save_multi(resources, self.event_store.as_ref()).await?;

        self.sync_snapshots(resources, stored).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn target_dataset_id<R: EventSourcedResource>(spec: &R::Spec) -> Option<odf::DatasetID> {
    R::TARGET_DATASET_ID.and_then(|target_dataset_id| target_dataset_id(spec))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What is stored of a resource about to be saved, which makes the new state
/// the stored one
struct StoredBeforeSave {
    last_event_id: Option<EventID>,
    owner_ids: Vec<ResourceID>,
    target_dataset_id: Option<odf::DatasetID>,
}

impl StoredBeforeSave {
    fn of<R: EventSourcedResource>(resource: &R) -> Self {
        let aggregate = resource.aggregate();
        Self {
            last_event_id: aggregate.last_stored_event_id(),
            owner_ids: owner_ids(
                aggregate
                    .stored_state()
                    .and_then(|stored| stored.headers().owner_references.as_ref()),
            ),
            target_dataset_id: aggregate
                .stored_state()
                .and_then(|stored| target_dataset_id::<R>(stored.spec())),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

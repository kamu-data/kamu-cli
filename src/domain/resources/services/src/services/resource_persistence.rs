// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use event_sourcing::{EventID, EventStore, SaveError};
use internal_error::ErrorIntoInternal;

use crate::domain::{
    CreateResourceError,
    DeclarativeResource,
    DeclarativeResourceState,
    EventSourcedResource,
    InvariantViolationOf,
    ResourceControllerStateRepository,
    ResourceID,
    ResourceLabelProjectionRepository,
    ResourcePersistenceError,
    ResourceRepository,
    ResourceSchemaProvider,
    ResourceSnapshotUpdate,
    UpdateResourceError,
    string_label_entries,
};
use crate::{
    ResourceDurableStateValidator,
    ResourceExtensionSchemaRegistry,
    ResourceExtensionState,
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
    controller_state_repository: Arc<dyn ResourceControllerStateRepository>,
    event_store: Arc<dyn EventStore<R::ResourceState>>,
    extension_schema_registry: Arc<ResourceExtensionSchemaRegistry>,
}

impl<R> ResourcePersistenceServiceImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::LifecycleError: InvariantViolationOf<<R as DeclarativeResource>::ResourceState>,
    R::Spec: serde::Serialize,
{
    /// Whether the save turns what controllers recorded about the resource
    /// into an answer to an earlier question: a new generation, or a deletion
    /// request. Checked before the save, which makes the new state the stored
    /// one.
    fn outdates_controller_outcomes(resource: &R) -> bool {
        resource.aggregate().stored_state().is_some_and(|stored| {
            let (before, after) = (stored.headers(), resource.headers());
            before.generation != after.generation
                || (before.deletion_requested_at.is_none() && after.deletion_requested_at.is_some())
        })
    }

    /// Clears the bookkeeping of the controller runtime for the resource, so
    /// that a retry or failure backoff recorded for an earlier generation does
    /// not delay the change: the runtime processes it at once and backs off
    /// from scratch if it fails again
    async fn forget_controller_outcomes(
        &self,
        id: &ResourceID,
    ) -> Result<(), ResourcePersistenceError> {
        self.controller_state_repository
            .delete_states_for_resource(id)
            .await
            .map_err(ResourcePersistenceError::Internal)
    }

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
        expected_last_event_id: Option<EventID>,
    ) -> Result<(), ResourcePersistenceError> {
        self.sync_snapshots(std::slice::from_ref(resource), vec![expected_last_event_id])
            .await
    }

    async fn sync_snapshots(
        &self,
        resources: &[R],
        expected_last_event_ids: Vec<Option<EventID>>,
    ) -> Result<(), ResourcePersistenceError> {
        let updates = resources
            .iter()
            .zip(expected_last_event_ids)
            .map(|(resource, expected_last_event_id)| {
                Ok(ResourceSnapshotUpdate {
                    snapshot: resource.make_resource_snapshot()?,
                    expected_last_event_id,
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
                    format!("{err}").int_err().with_context(
                        "Unexpected duplicate resource state while syncing resources",
                    ),
                ));
            }
            Err(err) => return Err(ResourcePersistenceError::Internal(err.int_err())),
        }

        for update in &updates {
            // Tombstones keep no live projection rows. Keyed off the snapshot,
            // not the call site, since every save shares this path.
            let entries = if update.snapshot.headers.deleted_at.is_some() {
                Vec::new()
            } else {
                string_label_entries(&update.snapshot.headers.labels)
            };

            self.label_projection_repository
                .replace_entries(&update.snapshot.id, &entries)
                .await
                .map_err(ResourcePersistenceError::Internal)?;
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

        match self.resource_repository.create_resource(&snapshot).await {
            Ok(()) => {}
            Err(CreateResourceError::Duplicate(err)) => {
                return Err(ResourcePersistenceError::Duplicate(err));
            }
            Err(CreateResourceError::Internal(err)) => {
                return Err(ResourcePersistenceError::Internal(err));
            }
        }

        match resource
            .aggregate_mut()
            .save(self.event_store.as_ref())
            .await
        {
            Ok(()) => {}
            Err(SaveError::ConcurrentModification(err)) => {
                return Err(ResourcePersistenceError::ConcurrentModification(err));
            }
            Err(err) => {
                return Err(ResourcePersistenceError::Internal(err.int_err()));
            }
        }

        self.sync_snapshot(resource, None).await
    }

    async fn save(&self, resource: &mut R) -> Result<(), ResourcePersistenceError> {
        let expected_last_event_id = resource.aggregate().last_stored_event_id();
        self.validate(resource)?;
        let outdates_controller_outcomes = Self::outdates_controller_outcomes(resource);

        match resource
            .aggregate_mut()
            .save(self.event_store.as_ref())
            .await
        {
            Ok(()) => {}
            Err(SaveError::ConcurrentModification(err)) => {
                return Err(ResourcePersistenceError::ConcurrentModification(err));
            }
            Err(err) => {
                return Err(ResourcePersistenceError::Internal(err.int_err()));
            }
        }

        self.sync_snapshot(resource, expected_last_event_id).await?;

        if outdates_controller_outcomes {
            self.forget_controller_outcomes(resource.id()).await?;
        }
        Ok(())
    }

    async fn save_many(&self, resources: &mut [R]) -> Result<(), ResourcePersistenceError> {
        for resource in resources.iter() {
            self.validate(resource)?;
        }
        let outdated_controller_outcomes = resources
            .iter()
            .filter(|resource| Self::outdates_controller_outcomes(resource))
            .map(|resource| *resource.id())
            .collect::<Vec<_>>();

        let expected_last_event_ids = resources
            .iter()
            .map(|resource| resource.aggregate().last_stored_event_id())
            .collect::<Vec<_>>();

        match event_sourcing::Aggregate::save_multi(resources, self.event_store.as_ref()).await {
            Ok(()) => {}
            Err(SaveError::ConcurrentModification(err)) => {
                return Err(ResourcePersistenceError::ConcurrentModification(err));
            }
            Err(err) => {
                return Err(ResourcePersistenceError::Internal(err.int_err()));
            }
        }

        self.sync_snapshots(resources, expected_last_event_ids)
            .await?;

        for id in &outdated_controller_outcomes {
            self.forget_controller_outcomes(id).await?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

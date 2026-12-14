// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use event_sourcing::{ConcurrentModificationError, EventStore};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use messaging_outbox::{Outbox, OutboxExt};
use serde::Serialize;
use time_source::SystemTimeSource;

use crate::domain::{
    DeclarativeResource,
    EventSourcedResource,
    InvariantViolationOf,
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI,
    RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI,
    ResourceBatchTransition,
    ResourceCleanupFailure,
    ResourceConditionPatchChange,
    ResourceConditionPatchError,
    ResourceConditionUpdateError,
    ResourceConditions,
    ResourceConditionsPatch,
    ResourceDeletionCompletion,
    ResourceExtensionKind,
    ResourceID,
    ResourceLifecycleMessage,
    ResourceLifecycleMessageConditionChange,
    ResourceLifecycleMessageResourceRef,
    ResourceLifecycleService,
    ResourceLifecycleTransitionError,
    ResourceLoadError,
    ResourcePurgeDeadline,
    ResourceRepository,
    ResourceRetentionConfig,
    ResourceSchemaId,
    ResourceSchemaProvider,
    ResourceStatus,
    ResourceTransitionSkip,
    ResourceTransitionSkipReason,
    ResourceVersion,
    StatusConflictOf,
    TypeRef,
    TypeUri,
    resource_type_name,
};
use crate::{
    ResourceExtensionSchemaRegistry,
    ResourcePersistenceError,
    ResourcePersistenceService,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Conditions only the framework writes, which no condition patch may set or
/// remove
const FRAMEWORK_OWNED_CONDITIONS: &[&str] = &[
    RESOURCE_CONDITION_RECONCILIATION_ERROR_SCHEMA_URI,
    RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI,
];

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ResourceLifecycleService<R>)]
pub struct ResourceLifecycleServiceImpl<R: EventSourcedResource + ResourceSchemaProvider> {
    event_store: Arc<dyn EventStore<R::ResourceState>>,
    resource_persistence_service: Arc<dyn ResourcePersistenceService<R>>,
    outbox: Arc<dyn Outbox>,
    time_source: Arc<dyn SystemTimeSource>,
    extension_schema_registry: Arc<ResourceExtensionSchemaRegistry>,
    resource_repository: Arc<dyn ResourceRepository>,
    retention_config: Arc<ResourceRetentionConfig>,
}

type TransitionResult<T, R> = Result<T, ResourceLifecycleTransitionError<R>>;

impl<R> ResourceLifecycleServiceImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::LifecycleError: InvariantViolationOf<<R as DeclarativeResource>::ResourceState>,
    R::Spec: Serialize,
{
    /// Records the outcome `mark` writes, on a resource whose reconciliation
    /// still matches `expected`
    async fn record_reconciliation_outcome(
        &self,
        id: &ResourceID,
        expected: ResourceVersion,
        mark: impl FnOnce(&mut R, DateTime<Utc>) -> Result<(), R::LifecycleError>,
    ) -> TransitionResult<R::ResourceState, R> {
        let mut resource = self.load_reconcilable(id, expected).await?;
        let old_status = resource.status().clone();
        let now = self.time_source.now();

        mark(&mut resource, now).map_err(ResourceLifecycleTransitionError::from_lifecycle_error)?;
        self.save_status_write(now, &mut resource, &old_status)
            .await?;

        Ok(resource.into())
    }

    /// Applies `transition` to every resource still awaiting its cleanup and
    /// saves the changed ones in one batch. `transition` gets the index of the
    /// resource in `ids`. Also returns the status each transitioned resource
    /// had before
    async fn transition_awaiting_cleanup(
        &self,
        ids: &[ResourceID],
        transition: impl Fn(&mut R, usize) -> Result<(), TransitionStep<R>>,
    ) -> TransitionResult<(ResourceBatchTransition<R>, Vec<ResourceStatus>), R> {
        let mut batch = ResourceBatchTransition {
            transitioned: Vec::new(),
            skipped: Vec::new(),
        };
        let mut old_statuses = Vec::new();
        if ids.is_empty() {
            return Ok((batch, old_statuses));
        }

        for (index, mut resource) in self.load_many(ids).await?.into_iter().enumerate() {
            let id = *resource.id();
            if !resource.needs_cleanup() {
                batch.skipped.push(ResourceTransitionSkip {
                    id,
                    reason: ResourceTransitionSkipReason::NotAwaitingCleanup,
                });
                continue;
            }

            let old_status = resource.status().clone();
            match transition(&mut resource, index) {
                Ok(()) => {
                    batch.transitioned.push(resource);
                    old_statuses.push(old_status);
                }
                Err(TransitionStep::Skip(reason)) => {
                    batch.skipped.push(ResourceTransitionSkip { id, reason });
                }
                Err(TransitionStep::Fail(err)) => {
                    return Err(ResourceLifecycleTransitionError::Lifecycle(err));
                }
            }
        }

        if !batch.transitioned.is_empty() {
            self.resource_persistence_service
                .save_many(&mut batch.transitioned)
                .await?;
        }

        Ok((batch, old_statuses))
    }

    /// Saves a status write of `resource` and announces it
    async fn save_status_write(
        &self,
        now: DateTime<Utc>,
        resource: &mut R,
        old_status: &ResourceStatus,
    ) -> Result<(), ResourcePersistenceError> {
        self.resource_persistence_service.save(resource).await?;
        self.post_status_updated(now, resource, old_status).await?;
        Ok(())
    }

    /// Announces the status write that moved the resource from `old_status`.
    /// A write that left the status unchanged recorded no event, so nothing
    /// is posted
    async fn post_status_updated(
        &self,
        now: DateTime<Utc>,
        resource: &R,
        old_status: &ResourceStatus,
    ) -> Result<(), InternalError> {
        let new_status = resource.status();
        if new_status == old_status {
            return Ok(());
        }

        let changed_conditions =
            self.condition_changes(&old_status.conditions, &new_status.conditions)?;
        let message = ResourceLifecycleMessage::status_updated(
            now,
            ResourceLifecycleMessageResourceRef {
                id: *resource.id(),
                schema: R::type_uri().clone(),
                headers: resource.headers().clone(),
            },
            new_status,
            changed_conditions,
        );
        self.outbox
            .post_message(MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE, message)
            .await
    }

    /// How each condition that differs between `old` and `new` ended up, with
    /// the value where its registration marks it as carried. The conditions
    /// were checked when they were written, so a condition is looked up by its
    /// URI alone; one no longer registered is not carried
    fn condition_changes(
        &self,
        old: &ResourceConditions,
        new: &ResourceConditions,
    ) -> Result<BTreeMap<TypeUri, ResourceLifecycleMessageConditionChange>, InternalError> {
        let set = new
            .entries
            .iter()
            .filter(|(key, value)| old.entries.get(*key) != Some(*value))
            .map(|(key, value)| (key, Some(value)));
        let removed = old
            .entries
            .keys()
            .filter(|key| !new.entries.contains_key(*key))
            .map(|key| (key, None));

        let mut changes = BTreeMap::new();
        for (key, new_value) in set.chain(removed) {
            let TypeRef::Uri(uri) = key else {
                return Err(InternalError::new(format!(
                    "Stored condition '{key}' is not keyed by its schema URI"
                )));
            };

            let change = match new_value {
                Some(value) => {
                    let carried = self
                        .extension_schema_registry
                        .condition_meta(uri)
                        .is_some_and(|condition| condition.carried);
                    if carried {
                        ResourceLifecycleMessageConditionChange::Set {
                            value: value.to_json().int_err()?,
                        }
                    } else {
                        ResourceLifecycleMessageConditionChange::SetEmpty
                    }
                }
                None => ResourceLifecycleMessageConditionChange::Removed,
            };
            changes.insert(uri.clone(), change);
        }

        Ok(changes)
    }

    /// A set condition must be registered for the resource type and fit its
    /// size limit; its value is valid by construction. Persistence checks the
    /// size of every write too: checking here gives the writer a typed error.
    /// A removed one only needs to be outside the framework's own conditions,
    /// so a condition whose schema is no longer registered can still be
    /// removed
    fn check_condition_patch(
        &self,
        patch: &ResourceConditionsPatch,
        resource_schema: &ResourceSchemaId,
    ) -> Result<(), ResourceConditionUpdateError<R>> {
        for (key, change) in patch.changes() {
            if FRAMEWORK_OWNED_CONDITIONS.contains(&key.as_str()) {
                return Err(
                    ResourceConditionPatchError::FrameworkOwned { key: key.clone() }.into(),
                );
            }

            match change {
                ResourceConditionPatchChange::Set(value) => {
                    let registration = self
                        .extension_schema_registry
                        .resolve_uri(ResourceExtensionKind::Condition, key, resource_schema)
                        .map_err(ResourceConditionPatchError::from)?;
                    if let Some(condition) = registration.condition() {
                        condition
                            .check_serialized_size(key, &value.extension_to_json().int_err()?)
                            .map_err(ResourceConditionPatchError::from)?;
                    }
                }
                ResourceConditionPatchChange::Remove => {}
            }
        }

        Ok(())
    }

    /// Loads a resource whose reconciliation outcome is about to be recorded.
    /// The outcome no longer applies, a concurrent modification, once the
    /// resource's deletion was requested, its generation changed, or another
    /// writer updated its status
    async fn load_reconcilable(
        &self,
        id: &ResourceID,
        expected: ResourceVersion,
    ) -> TransitionResult<R, R> {
        let resource = self.load(id).await?;

        let headers = resource.headers();
        let changed = if headers.deletion_requested_at.is_some() {
            Some("its deletion was requested")
        } else if headers.generation != expected.generation {
            Some("its generation changed")
        } else if resource
            .status_conflict(expected.status_generation)
            .is_some()
        {
            Some("its status was updated")
        } else {
            None
        };
        if let Some(change) = changed {
            tracing::info!(
                resource_id = %id,
                expected_generation = expected.generation,
                current_generation = headers.generation,
                "Discarding a reconciliation outcome: {change} since the reconciliation started"
            );
            return Err(ResourceLifecycleTransitionError::ConcurrentModification(
                ConcurrentModificationError {},
            ));
        }

        Ok(resource)
    }

    async fn load(&self, id: &ResourceID) -> TransitionResult<R, R> {
        R::load(id, self.event_store.as_ref())
            .await
            .map_err(|err| ResourceLoadError(err).into())
    }

    /// Loads the resources in the order of `ids`
    async fn load_many(&self, ids: &[ResourceID]) -> TransitionResult<Vec<R>, R> {
        R::load_many(ids, self.event_store.as_ref())
            .await
            .map_err(ErrorIntoInternal::int_err)?
            .into_iter()
            .zip(ids)
            .map(|(result, id)| {
                result.map_err(|err| {
                    tracing::error!(resource_id = %id, error = %err, "Failed to load a resource");
                    ResourceLoadError(err).into()
                })
            })
            .collect()
    }

    fn into_states(
        transition: ResourceBatchTransition<R>,
    ) -> ResourceBatchTransition<R::ResourceState> {
        ResourceBatchTransition {
            transitioned: transition
                .transitioned
                .into_iter()
                .map(Into::into)
                .collect(),
            skipped: transition.skipped,
        }
    }

    /// Starts the retention of the resources whose deletion completed
    async fn set_purge_deadlines(&self, resources: &[R]) -> Result<(), InternalError> {
        let policy = self
            .retention_config
            .policy_for(&resource_type_name(R::type_uri())?, R::RETENTION_POLICY);
        let deadlines = resources
            .iter()
            .filter_map(|resource| {
                let purge_at = policy.purge_at(resource.headers().deleted_at?)?;
                Some(ResourcePurgeDeadline {
                    id: *resource.id(),
                    purge_at,
                })
            })
            .collect::<Vec<_>>();

        self.resource_repository
            .set_purge_deadlines(&deadlines)
            .await
    }

    async fn post(&self, message: ResourceLifecycleMessage) -> TransitionResult<(), R> {
        self.outbox
            .post_message(MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE, message)
            .await
            .map_err(ResourceLifecycleTransitionError::Internal)
    }
}

#[async_trait::async_trait]
impl<R> ResourceLifecycleService<R> for ResourceLifecycleServiceImpl<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::LifecycleError: InvariantViolationOf<<R as DeclarativeResource>::ResourceState>,
    R::Spec: Serialize,
{
    async fn begin_reconciliation(
        &self,
        id: &ResourceID,
        expected_status_generation: Option<u64>,
    ) -> TransitionResult<Option<R::ResourceState>, R> {
        let mut resource = self.load(id).await?;
        if !resource.needs_reconciliation() {
            return Ok(None);
        }

        let expected_status_generation =
            expected_status_generation.unwrap_or(resource.headers().status_generation);
        let old_status = resource.status().clone();
        let now = self.time_source.now();
        resource
            .try_mark_reconciliation_started(now, expected_status_generation)
            .map_err(ResourceLifecycleTransitionError::from_lifecycle_error)?;
        self.save_status_write(now, &mut resource, &old_status)
            .await?;

        Ok(Some(resource.into()))
    }

    async fn complete_reconciliation(
        &self,
        id: &ResourceID,
        expected: ResourceVersion,
    ) -> TransitionResult<R::ResourceState, R> {
        self.record_reconciliation_outcome(id, expected, |resource, now| {
            resource.try_mark_reconciliation_succeeded(
                now,
                expected.generation,
                expected.status_generation,
            )
        })
        .await
    }

    async fn fail_reconciliation(
        &self,
        id: &ResourceID,
        expected: ResourceVersion,
        error: &R::ReconcileError,
    ) -> TransitionResult<R::ResourceState, R> {
        self.record_reconciliation_outcome(id, expected, |resource, now| {
            resource.try_mark_reconciliation_failed(
                now,
                expected.generation,
                expected.status_generation,
                error,
            )
        })
        .await
    }

    async fn request_deletion(&self, ids: &[ResourceID]) -> TransitionResult<(), R> {
        if ids.is_empty() {
            return Ok(());
        }

        let now = self.time_source.now();
        let mut resources = self.load_many(ids).await?;
        for resource in &mut resources {
            resource.try_request_deletion(now).map_err(|err| {
                // The lifecycle error does not name the resource
                tracing::error!(
                    resource_id = %resource.id(),
                    "Failed to request deletion of a resource"
                );
                ResourceLifecycleTransitionError::Lifecycle(err)
            })?;
        }

        self.resource_persistence_service
            .save_many(&mut resources)
            .await?;

        let snapshots = resources
            .iter()
            .map(EventSourcedResource::make_resource_snapshot)
            .collect::<Result<Vec<_>, _>>()?;
        self.post(ResourceLifecycleMessage::deletion_requested(now, snapshots))
            .await
    }

    async fn complete_deletion(
        &self,
        completions: &[ResourceDeletionCompletion],
    ) -> TransitionResult<ResourceBatchTransition<R::ResourceState>, R> {
        let now = self.time_source.now();
        let ids = completions
            .iter()
            .map(|completion| completion.id)
            .collect::<Vec<_>>();

        let (transition, _) = self
            .transition_awaiting_cleanup(&ids, |resource, index| {
                if let Some(expected) = completions[index].expected_status_generation
                    && let Some(conflict) = resource.status_conflict(expected)
                {
                    return Err(TransitionStep::Skip(
                        ResourceTransitionSkipReason::StatusConflict(conflict),
                    ));
                }
                resource
                    .try_complete_deletion(now)
                    .map_err(TransitionStep::from_lifecycle_error)
            })
            .await?;

        self.set_purge_deadlines(&transition.transitioned).await?;

        let deleted = transition
            .transitioned
            .iter()
            .filter(|resource| resource.headers().deleted_at.is_some())
            .map(EventSourcedResource::make_resource_snapshot)
            .collect::<Result<Vec<_>, _>>()?;
        if !deleted.is_empty() {
            self.post(ResourceLifecycleMessage::deleted(now, deleted))
                .await?;
        }

        Ok(Self::into_states(transition))
    }

    async fn record_cleanup_failure(
        &self,
        failures: &[ResourceCleanupFailure],
    ) -> TransitionResult<ResourceBatchTransition<R::ResourceState>, R> {
        let now = self.time_source.now();
        let ids = failures
            .iter()
            .map(|failure| failure.id)
            .collect::<Vec<_>>();

        let (transition, old_statuses) = self
            .transition_awaiting_cleanup(&ids, |resource, index| {
                let failure = &failures[index];
                resource
                    .try_mark_cleanup_failed(
                        now,
                        failure.expected_status_generation,
                        &failure.error,
                    )
                    .map_err(TransitionStep::from_lifecycle_error)
            })
            .await?;

        for (resource, old_status) in transition.transitioned.iter().zip(&old_statuses) {
            self.post_status_updated(now, resource, old_status).await?;
        }

        Ok(Self::into_states(transition))
    }

    async fn update_conditions(
        &self,
        id: &ResourceID,
        expected_status_generation: u64,
        patch: &ResourceConditionsPatch,
    ) -> Result<R::ResourceState, ResourceConditionUpdateError<R>> {
        let mut resource = R::load(id, self.event_store.as_ref())
            .await
            .map_err(ResourceLoadError)?;
        if resource
            .status_conflict(expected_status_generation)
            .is_some()
        {
            return Err(ResourceConditionUpdateError::ConcurrentModification(
                ConcurrentModificationError {},
            ));
        }

        let resource_schema = ResourceSchemaId::parse(R::type_uri().as_str()).int_err()?;
        self.check_condition_patch(patch, &resource_schema)?;

        let old_status = resource.status().clone();
        let mut new_status = old_status.clone();
        if !patch.apply_to(&mut new_status.conditions) {
            return Ok(resource.into());
        }
        R::validate_status_change(&old_status, &new_status)?;

        let now = self.time_source.now();
        resource
            .try_update_status(now, expected_status_generation, new_status)
            .map_err(ResourceConditionUpdateError::from_lifecycle_error)?;
        self.save_status_write(now, &mut resource, &old_status)
            .await?;

        Ok(resource.into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why one resource of a batch was not transitioned
enum TransitionStep<R: EventSourcedResource> {
    Skip(ResourceTransitionSkipReason),
    Fail(R::LifecycleError),
}

impl<R: EventSourcedResource> TransitionStep<R> {
    fn from_lifecycle_error(err: R::LifecycleError) -> Self {
        match err.as_status_conflict() {
            Some(conflict) => Self::Skip(ResourceTransitionSkipReason::StatusConflict(*conflict)),
            None => Self::Fail(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

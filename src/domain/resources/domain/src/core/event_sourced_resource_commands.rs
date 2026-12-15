// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use event_sourcing::{Projection, ProjectionError};

use crate::{
    EventSourcedResource,
    IllegalStatusTransitionError,
    ResourceCleanupError,
    ResourceDeletionInProgressError,
    ResourceEvent,
    ResourceHeadersExt,
    ResourceHeadersInput,
    ResourceHeadersValidationError,
    ResourcePhase,
    ResourceReconcileError,
    ResourceSpecFromInput,
    ResourceStatus,
    ResourceStatusConflictError,
    ResourceStatusExt,
    ResourceValidateHeaders,
    ResourceValidateSpec,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait InvariantViolationOf<TState: Projection> {
    fn invariant_violation(error: ProjectionError<TState>) -> Self;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Lifecycle errors of every resource type can carry a status conflict, so
/// generic code can tell it apart from other failures.
pub trait StatusConflictOf: From<ResourceStatusConflictError> {
    fn as_status_conflict(&self) -> Option<&ResourceStatusConflictError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Declares the lifecycle error enum of a resource type, with its
/// [`InvariantViolationOf`], [`StatusConflictOf`] and
/// [`IntoApplyResourceRejection`](crate::IntoApplyResourceRejection).
#[macro_export]
macro_rules! declare_resource_lifecycle_error {
    ($lifecycle_error:ident, $spec_validation_error:ty, $state:ty) => {
        #[derive(Debug, ::thiserror::Error)]
        pub enum $lifecycle_error {
            #[error(transparent)]
            HeadersValidation(#[from] $crate::ResourceHeadersValidationError),

            #[error(transparent)]
            SpecValidation(#[from] $spec_validation_error),

            #[error("resource invariant violation: {0}")]
            InvariantViolation(::std::boxed::Box<::event_sourcing::ProjectionError<$state>>),

            #[error(transparent)]
            StatusConflict(#[from] $crate::ResourceStatusConflictError),

            #[error(transparent)]
            DeletionInProgress(#[from] $crate::ResourceDeletionInProgressError),

            #[error(transparent)]
            SpecChangeRejected(#[from] $crate::ResourceSpecChangeRejectedError),
        }

        impl $crate::IntoApplyResourceRejection for $lifecycle_error {
            fn into_apply_resource_rejection(self) -> $crate::ApplyResourceLifecycleErrorHandling {
                use $crate::{
                    ApplyResourceLifecycleErrorHandling as Handling,
                    ApplyResourceRejectionCategory as Category,
                };

                match self {
                    Self::HeadersValidation(err) => {
                        Handling::rejected(Category::BusinessValidationFailed, err)
                    }
                    Self::SpecValidation(err) => {
                        Handling::rejected(Category::BusinessValidationFailed, err)
                    }
                    Self::InvariantViolation(err) => Handling::internal(err),
                    Self::StatusConflict(err) => Handling::internal(err),
                    Self::DeletionInProgress(err) => {
                        Handling::rejected(Category::LifecycleRuleConflict, err)
                    }
                    Self::SpecChangeRejected(err) => {
                        Handling::rejected(Category::ImmutableFieldChanged, err)
                    }
                }
            }
        }

        impl $crate::InvariantViolationOf<$state> for $lifecycle_error {
            fn invariant_violation(error: ::event_sourcing::ProjectionError<$state>) -> Self {
                Self::InvariantViolation(::std::boxed::Box::new(error))
            }
        }

        impl $crate::StatusConflictOf for $lifecycle_error {
            fn as_status_conflict(&self) -> Option<&$crate::ResourceStatusConflictError> {
                if let Self::StatusConflict(err) = self {
                    Some(err)
                } else {
                    None
                }
            }
        }
    };
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn try_create_resource<R, TCreated, TCreate>(
    now: DateTime<Utc>,
    id: crate::ResourceID,
    headers: ResourceHeadersInput,
    spec: R::SpecInput,
    provenance: &crate::CreationProvenance,
    create: TCreate,
) -> Result<TCreated, R::LifecycleError>
where
    R: EventSourcedResource,
    R::SpecInput: ResourceValidateSpec,
    R::LifecycleError: InvariantViolationOf<R::ResourceState>
        + From<ResourceHeadersValidationError>
        + From<<R::SpecInput as ResourceValidateSpec>::ValidationError>,
    TCreate: FnOnce(
        crate::ResourceID,
        ResourceEvent<R::SpecInput>,
    ) -> Result<TCreated, ProjectionError<R::ResourceState>>,
{
    headers.validate()?;
    spec.validate()?;

    let event = R::make_created_event(now, id, headers, spec, provenance);

    create(id, event).map_err(R::LifecycleError::invariant_violation)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn try_update_resource_headers<R>(
    resource: &mut R,
    now: DateTime<Utc>,
    new_headers: ResourceHeadersInput,
    new_generation: u64,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::LifecycleError:
        From<ResourceHeadersValidationError> + InvariantViolationOf<R::ResourceState>,
{
    ensure_not_being_deleted(resource)?;
    new_headers.validate()?;

    if resource.headers().is_equivalent_to(&new_headers) {
        return Ok(());
    }

    let event = resource.make_headers_updated_event(now, new_headers, new_generation);
    resource.apply_event(event)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn try_update_resource_spec<R>(
    resource: &mut R,
    now: DateTime<Utc>,
    new_spec: R::SpecInput,
    new_generation: u64,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::SpecInput: ResourceValidateSpec + Clone,
    R::Spec: ResourceSpecFromInput<R::SpecInput> + PartialEq + Clone,
    R::LifecycleError: From<<R::SpecInput as ResourceValidateSpec>::ValidationError>
        + InvariantViolationOf<R::ResourceState>,
{
    ensure_not_being_deleted(resource)?;

    // Compares what would be stored, so an equivalent input counts as the same
    // even if its written form differs. The same spec is not validated: rules
    // added since it was accepted do not concern it
    let current_spec = resource.spec();
    match R::Spec::try_from_input(new_spec.clone()) {
        Ok(new_stored_spec) if current_spec == &new_stored_spec => return Ok(()),
        Ok(new_stored_spec) => R::validate_spec_change(current_spec, &new_stored_spec)?,
        // Not in the form the type stores, so never the same: the event below
        // fails to project, as such a spec would not load
        Err(_) => {}
    }

    new_spec.validate_update(&current_spec.clone().into_input())?;

    let event = resource.make_spec_updated_event(now, new_spec, new_generation);
    resource.apply_event(event)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Starts the deletion: the resource keeps its name and waits for its
/// controllers to clean up. Requesting it again is not an update.
pub fn try_request_resource_deletion<R>(
    resource: &mut R,
    now: DateTime<Utc>,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::LifecycleError: InvariantViolationOf<R::ResourceState>,
{
    if resource.headers().deletion_requested_at.is_some() {
        return Ok(());
    }

    let event = resource.make_deletion_requested_event(now);
    resource.apply_event(event)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Completes a requested deletion; the resource keeps its name. Completing it
/// again is not an update; completing a deletion that was never requested is an
/// invariant violation, since it would skip the cleanup.
pub fn try_complete_resource_deletion<R>(
    resource: &mut R,
    now: DateTime<Utc>,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::LifecycleError: InvariantViolationOf<R::ResourceState>,
{
    if resource.headers().deleted_at.is_some() {
        return Ok(());
    }

    let event = resource.make_deleted_event(now);

    if resource.headers().deletion_requested_at.is_none() {
        return Err(R::LifecycleError::invariant_violation(
            ProjectionError::new(Some(resource.aggregate().as_state().clone()), event),
        ));
    }

    resource.apply_event(event)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn ensure_not_being_deleted<R>(resource: &R) -> Result<(), ResourceDeletionInProgressError>
where
    R: EventSourcedResource,
{
    if resource.headers().deletion_requested_at.is_some() {
        return Err(ResourceDeletionInProgressError { id: *resource.id() });
    }
    Ok(())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Replaces the status, provided it is still at `expected_status_generation`.
/// The phase of `new_status` is replaced by the derived one, and a status
/// equal to the current one after that is not an update.
pub fn try_update_resource_status<R>(
    resource: &mut R,
    now: DateTime<Utc>,
    expected_status_generation: u64,
    mut new_status: ResourceStatus,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::LifecycleError: InvariantViolationOf<R::ResourceState> + StatusConflictOf,
{
    ensure_status_generation(resource, expected_status_generation)?;

    new_status.align_phase(resource.headers());
    if resource.status() == &new_status {
        return Ok(());
    }

    let event = resource.make_status_updated_event(now, new_status);
    resource.apply_event(event)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An invariant violation for a status change the current status does not
/// allow, reported with the unchanged status as the rejected update
fn illegal_status_transition<R>(
    resource: &R,
    now: DateTime<Utc>,
    error: &IllegalStatusTransitionError,
) -> R::LifecycleError
where
    R: EventSourcedResource,
    R::LifecycleError: InvariantViolationOf<R::ResourceState>,
{
    tracing::error!(resource_id = %resource.id(), %error, "Illegal resource status transition");

    let event = resource.make_status_updated_event(now, resource.status().clone());
    R::LifecycleError::invariant_violation(ProjectionError::new(
        Some(resource.aggregate().as_state().clone()),
        event,
    ))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checked before a new status is derived from the current one, since a
/// transition derived from another writer's status may be invalid.
fn ensure_status_generation<R>(
    resource: &R,
    expected_status_generation: u64,
) -> Result<(), ResourceStatusConflictError>
where
    R: EventSourcedResource,
{
    let actual_status_generation = resource.headers().status_generation;
    if actual_status_generation != expected_status_generation {
        return Err(ResourceStatusConflictError {
            expected: expected_status_generation,
            actual: actual_status_generation,
        });
    }
    Ok(())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn try_mark_resource_reconciliation_started<R>(
    resource: &mut R,
    now: DateTime<Utc>,
    expected_status_generation: u64,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::LifecycleError: InvariantViolationOf<R::ResourceState> + StatusConflictOf,
{
    if !resource.needs_reconciliation() {
        return Ok(());
    }

    if resource.status().phase == ResourcePhase::Reconciling {
        return Ok(());
    }

    ensure_status_generation(resource, expected_status_generation)?;

    let mut new_status = resource.status().clone();
    if let Err(err) = new_status.mark_reconciling(resource.headers().generation, now) {
        return Err(illegal_status_transition(resource, now, &err));
    }

    try_update_resource_status(resource, now, expected_status_generation, new_status)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn try_mark_resource_reconciliation_succeeded<R>(
    resource: &mut R,
    now: DateTime<Utc>,
    expected_generation: u64,
    expected_status_generation: u64,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::LifecycleError: InvariantViolationOf<R::ResourceState> + StatusConflictOf,
{
    if resource.headers().generation != expected_generation {
        tracing::warn!(
            expected_generation,
            current_generation = resource.headers().generation,
            "Skipping stale reconciliation success"
        );
        return Ok(());
    }

    if resource.headers().deletion_requested_at.is_some() {
        tracing::warn!("Skipping reconciliation success of a resource being deleted");
        return Ok(());
    }

    ensure_status_generation(resource, expected_status_generation)?;

    let mut new_status = resource.status().clone();
    if let Err(err) = new_status.mark_ready(expected_generation, now) {
        return Err(illegal_status_transition(resource, now, &err));
    }

    try_update_resource_status(resource, now, expected_status_generation, new_status)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn try_mark_resource_reconciliation_failed<R>(
    resource: &mut R,
    now: DateTime<Utc>,
    expected_generation: u64,
    expected_status_generation: u64,
    error: &R::ReconcileError,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::LifecycleError: InvariantViolationOf<R::ResourceState> + StatusConflictOf,
{
    if resource.headers().generation != expected_generation {
        tracing::warn!(
            expected_generation,
            current_generation = resource.headers().generation,
            "Skipping stale reconciliation failure"
        );
        return Ok(());
    }

    if resource.headers().deletion_requested_at.is_some() {
        tracing::warn!("Skipping reconciliation failure of a resource being deleted");
        return Ok(());
    }

    ensure_status_generation(resource, expected_status_generation)?;

    let mut new_status = resource.status().clone();
    new_status.mark_failed_or_degraded(error.code(), error.user_message());

    try_update_resource_status(resource, now, expected_status_generation, new_status)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Records a failed cleanup of a resource being deleted. The deletion stays
/// in progress until a cleanup succeeds.
pub fn try_mark_resource_cleanup_failed<R>(
    resource: &mut R,
    now: DateTime<Utc>,
    expected_status_generation: u64,
    error: &ResourceCleanupError,
) -> Result<(), R::LifecycleError>
where
    R: EventSourcedResource,
    R::LifecycleError: InvariantViolationOf<R::ResourceState> + StatusConflictOf,
{
    if !resource.needs_cleanup() {
        return Ok(());
    }

    ensure_status_generation(resource, expected_status_generation)?;

    let mut new_status = resource.status().clone();
    new_status.mark_cleanup_failed(error.to_string());

    try_update_resource_status(resource, now, expected_status_generation, new_status)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

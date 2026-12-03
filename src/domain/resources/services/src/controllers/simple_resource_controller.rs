// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;
use std::marker::PhantomData;
use std::sync::Arc;

use database_common::transaction;
use event_sourcing::EventStore;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use time_source::SystemTimeSource;

use crate::domain::{
    DeclarativeResource,
    DeclarativeResourceState,
    EventSourcedResource,
    ManagedResource,
    ResourceCleanupFailure,
    ResourceController,
    ResourceControllerMeta,
    ResourceControllerName,
    ResourceDeletionCompletion,
    ResourceEventStore,
    ResourceID,
    ResourceLifecycleService,
    ResourceLifecycleTransitionError,
    ResourceLoadError,
    ResourceProcessOutcome,
    ResourceReconcileError,
    ResourceSchemaProvider,
    ResourceStaleExpectationError,
    ResourceTransitionSkip,
    ResourceTransitionSkipReason,
    ResourceVersion,
    SimpleResourceReconciler,
};
use crate::{
    SimpleResourceControllerSpec,
    SimpleResourceDeletionError,
    SimpleResourceReconciliationError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The next step for one resource of a type driven by a
/// `SimpleResourceReconciler`, as the runtime asks for it.
///
/// Each phase runs in a transaction of its own:
///
/// | State | Step | Outcome |
/// | --- | --- | --- |
/// | Deletion requested | `cleanup`, then `complete_deletion` | `Done` |
/// | Cleanup failed | `record_cleanup_failure` | an error, retried with backoff |
/// | Needs reconciliation | `begin_reconciliation`, then `reconcile` and `complete_reconciliation` | `Done` |
/// | Reconcile failed | rollback, then `fail_reconciliation` | `Done`, or an error when the failure is transient |
/// | Deleted meanwhile | nothing | `Done` |
/// | Changed meanwhile by another writer | nothing | `RetryAt(now)` |
/// | Anything else | nothing | `Done` |
///
/// A resource that changes meanwhile is processed again in the next pass of
/// the drain, which reads its current state.
///
/// The main lifecycle controller of the type that `S` names: register one per
/// type, `b.add::<SimpleResourceController<S>>()`.
#[dill::component(pub)]
#[dill::interface(dyn ResourceController)]
#[dill::meta(ResourceControllerMeta {
    schema: <S::Resource as ResourceSchemaProvider>::SCHEMA_STR,
    controller_name: ResourceControllerName::new(S::NAME),
    controller_revision: S::REVISION,
    reacts_to_status: false,
})]
pub struct SimpleResourceController<S: SimpleResourceControllerSpec> {
    catalog: dill::Catalog,
    time_source: Arc<dyn SystemTimeSource>,
    _phantom: PhantomData<fn() -> S>,
}

#[async_trait::async_trait]
impl<S: SimpleResourceControllerSpec> ResourceController for SimpleResourceController<S> {
    async fn process(&self, id: &ResourceID) -> Result<ResourceProcessOutcome, InternalError> {
        let id = *id;
        let resource = transaction!(|event_store: Arc<
            dyn EventStore<<S::Resource as DeclarativeResource>::ResourceState>,
        >|
         -> Result<_, InternalError> {
            S::Resource::load(&id, event_store.as_ref()).await.int_err()
        })?;
        let version = ResourceVersion::from(resource.headers());

        if resource.needs_cleanup() {
            self.process_deletion(id).await
        } else if resource.needs_reconciliation() {
            self.process_reconciliation(id, version).await
        } else {
            Ok(ResourceProcessOutcome::Done(version))
        }
    }
}

impl<S: SimpleResourceControllerSpec> SimpleResourceController<S> {
    async fn process_reconciliation<R>(
        &self,
        id: ResourceID,
        loaded: ResourceVersion,
    ) -> Result<ResourceProcessOutcome, InternalError>
    where
        S: SimpleResourceControllerSpec<Resource = R>,
        R: EventSourcedResource + 'static,
        R::LifecycleError: Error + Send + Sync + 'static,
    {
        use ReconcileTransactionError as Reconcile;
        use ReconciliationOutcome as Outcome;
        use ResourceLifecycleTransitionError as E;
        use ResourceStaleExpectationError as Stale;
        use SimpleResourceReconciliationError as Failure;

        // 1: Start, committed before the reconciler runs, a stable hand-off
        // point for the second phase
        let started = transaction!(
            |lifecycle_service: Arc<dyn ResourceLifecycleService<R>>| -> Result<_, E<R>> {
                lifecycle_service.begin_reconciliation(&id, None).await
            }
        );
        let started = match started {
            Ok(Some(started)) => started,
            Ok(None) => return Ok(ResourceProcessOutcome::Done(loaded)),
            Err(
                E::Stale(
                    Stale::DeletionRequested(_)
                    | Stale::GenerationChanged(_)
                    | Stale::StatusGenerationChanged(_),
                )
                | E::ConcurrentModification(_),
            ) => return Ok(self.retry_now()),
            Err(err @ (E::LoadFailed(_) | E::Lifecycle(_) | E::Internal(_))) => {
                return Err(err.int_err());
            }
        };

        let started_version = ResourceVersion::from(started.headers());

        // 2: Reconcile and complete
        let reconciled = transaction!(|lifecycle_service: Arc<dyn ResourceLifecycleService<R>>,
                                       reconciler: Arc<dyn SimpleResourceReconciler<R>>|
         -> Result<_, Reconcile<R>> {
            reconciler
                .reconcile(&started)
                .await
                .map_err(Reconcile::ReconcileFailed)?;
            let completed = lifecycle_service
                .complete_reconciliation(&id, started_version)
                .await
                .map(Outcome::Reconciled);
            Self::discard_superseded(id, completed).map_err(Reconcile::Reconciliation)
        });
        let finished = match reconciled {
            Ok(outcome) => Ok(outcome),
            Err(Reconcile::ReconcileFailed(error)) => {
                // 2a: Record the failure
                transaction!(
                    |lifecycle_service: Arc<dyn ResourceLifecycleService<R>>| -> Result<_, Failure<R>> {
                        let failed = lifecycle_service
                            .fail_reconciliation(&id, started_version, &error)
                            .await
                            .map(|recorded| Outcome::Failed { recorded, error });
                        Self::discard_superseded(id, failed)
                    }
                )
            }
            Err(Reconcile::Reconciliation(err)) => Err(err),
        };
        match finished {
            Ok(Outcome::Reconciled(reconciled)) => Ok(ResourceProcessOutcome::Done(
                ResourceVersion::from(reconciled.headers()),
            )),
            Ok(Outcome::Failed { recorded, error }) => {
                if error.is_transient() {
                    // Through the error path, so that the runtime backs off
                    // more with each attempt and keeps the error
                    Err(error.int_err())
                } else {
                    Ok(ResourceProcessOutcome::Done(ResourceVersion::from(
                        recorded.headers(),
                    )))
                }
            }
            Ok(Outcome::Superseded)
            | Err(Failure::StatusConflict(_) | Failure::ConcurrentModification(_)) => {
                Ok(self.retry_now())
            }
            Err(err @ (Failure::LoadFailed(_) | Failure::Internal(_) | Failure::Lifecycle(_))) => {
                Err(err.int_err())
            }
        }
    }

    async fn process_deletion<R>(
        &self,
        id: ResourceID,
    ) -> Result<ResourceProcessOutcome, InternalError>
    where
        S: SimpleResourceControllerSpec<Resource = R>,
        R: EventSourcedResource + 'static,
        R::LifecycleError: Error + Send + Sync + 'static,
    {
        use CleanupTransactionError as Cleanup;
        use SimpleResourceDeletionError as E;

        // 1: Clean up
        let cleaned_up = transaction!(|event_store: Arc<dyn EventStore<R::ResourceState>>,
                                       reconciler: Arc<dyn SimpleResourceReconciler<R>>|
         -> Result<_, Cleanup<R>> {
            Self::cleanup(event_store.as_ref(), reconciler.as_ref(), id).await
        });
        match cleaned_up {
            Ok(CleanupOutcome::CleanedUp) => {}
            Ok(CleanupOutcome::NotAwaitingCleanup) => {
                // The deletion completed meanwhile
                let deleted = transaction!(|event_store: Arc<
                    dyn EventStore<R::ResourceState>,
                >|
                 -> Result<_, InternalError> {
                    R::load(&id, event_store.as_ref()).await.int_err()
                })?;
                return Ok(ResourceProcessOutcome::Done(ResourceVersion::from(
                    deleted.headers(),
                )));
            }
            Err(Cleanup::CleanupFailed(failure)) => {
                let error = failure.error.clone();

                // 2a: Record the failure, skipped when another writer updated
                // the status since the cleanup started
                let recorded = transaction!(|lifecycle_service: Arc<
                    dyn ResourceLifecycleService<R>,
                >|
                 -> Result<_, E<R>> {
                    let transition = lifecycle_service.record_cleanup_failure(&[failure]).await?;
                    Self::log_skipped_outcomes(&transition.skipped);
                    Ok(())
                });
                match recorded {
                    Ok(()) | Err(E::ConcurrentModification(_)) => {}
                    Err(err @ (E::LoadFailed(_) | E::Internal(_) | E::Lifecycle(_))) => {
                        return Err(err.int_err());
                    }
                }
                // Through the error path, so that the cleanup is retried
                // with a backoff
                return Err(error.int_err());
            }
            Err(Cleanup::Deletion(err)) => return Err(err.int_err()),
        }

        // 2b: Complete the deletion
        let completed = transaction!(
            |lifecycle_service: Arc<dyn ResourceLifecycleService<R>>| -> Result<_, E<R>> {
                let transition = lifecycle_service
                    .complete_deletion(&[ResourceDeletionCompletion {
                        id,
                        expected_status_generation: None,
                    }])
                    .await?;
                Self::log_skipped_outcomes(&transition.skipped);
                Ok(transition.transitioned.into_iter().next())
            }
        );
        match completed {
            Ok(Some(deleted)) => Ok(ResourceProcessOutcome::Done(ResourceVersion::from(
                deleted.headers(),
            ))),
            Ok(None) => {
                // The deletion completed meanwhile
                let deleted = transaction!(|event_store: Arc<
                    dyn EventStore<R::ResourceState>,
                >|
                 -> Result<_, InternalError> {
                    R::load(&id, event_store.as_ref()).await.int_err()
                })?;
                Ok(ResourceProcessOutcome::Done(ResourceVersion::from(
                    deleted.headers(),
                )))
            }
            // Another writer saved the resource first
            Err(E::ConcurrentModification(_)) => Ok(self.retry_now()),
            Err(err @ (E::LoadFailed(_) | E::Internal(_) | E::Lifecycle(_))) => Err(err.int_err()),
        }
    }

    /// Runs the cleanup of one resource. A failed cleanup is returned as an
    /// error, so that the transaction it runs in rolls back.
    async fn cleanup<R: EventSourcedResource>(
        event_store: &ResourceEventStore<R::ResourceState>,
        reconciler: &dyn SimpleResourceReconciler<R>,
        id: ResourceID,
    ) -> Result<CleanupOutcome, CleanupTransactionError<R>> {
        let resource = R::load(&id, event_store)
            .await
            .map_err(ResourceLoadError)
            .map_err(SimpleResourceDeletionError::LoadFailed)
            .map_err(CleanupTransactionError::Deletion)?;
        if !resource.needs_cleanup() {
            return Ok(CleanupOutcome::NotAwaitingCleanup);
        }

        let status_generation = resource.headers().status_generation;
        match reconciler.cleanup(resource.as_ref()).await {
            Ok(()) => Ok(CleanupOutcome::CleanedUp),
            Err(err) => {
                tracing::warn!(
                    resource_id = %id,
                    error = %err,
                    "Cleanup of a resource being deleted failed"
                );
                Err(CleanupTransactionError::CleanupFailed(
                    ResourceCleanupFailure {
                        id,
                        expected_status_generation: status_generation,
                        error: Arc::new(err),
                    },
                ))
            }
        }
    }

    fn retry_now(&self) -> ResourceProcessOutcome {
        ResourceProcessOutcome::RetryAt(self.time_source.now())
    }

    /// Turns an outcome the resource no longer wants into `Superseded`: its
    /// deletion was requested, or its generation changed, since the
    /// reconciliation started
    fn discard_superseded<R: EventSourcedResource>(
        id: ResourceID,
        recorded: Result<ReconciliationOutcome<R>, ResourceLifecycleTransitionError<R>>,
    ) -> Result<ReconciliationOutcome<R>, SimpleResourceReconciliationError<R>> {
        use ResourceLifecycleTransitionError as E;
        use ResourceStaleExpectationError as Stale;

        match recorded {
            Ok(outcome) => Ok(outcome),
            Err(E::Stale(Stale::DeletionRequested(_))) => {
                tracing::info!(
                    resource_id = %id,
                    "Discarding reconciliation outcome of a resource being deleted"
                );
                Ok(ReconciliationOutcome::Superseded)
            }
            Err(E::Stale(Stale::GenerationChanged(conflict))) => {
                tracing::info!(
                    resource_id = %id,
                    reconciled_generation = conflict.expected,
                    current_generation = conflict.actual,
                    "Discarding reconciliation outcome of a superseded generation"
                );
                Ok(ReconciliationOutcome::Superseded)
            }
            Err(
                err @ (E::Stale(Stale::StatusGenerationChanged(_))
                | E::LoadFailed(_)
                | E::ConcurrentModification(_)
                | E::Lifecycle(_)
                | E::Internal(_)),
            ) => Err(err.into()),
        }
    }

    fn log_skipped_outcomes(skipped: &[ResourceTransitionSkip]) {
        for skip in skipped {
            match skip.reason {
                ResourceTransitionSkipReason::NotAwaitingCleanup => {}
                ResourceTransitionSkipReason::StatusConflict(conflict) => {
                    tracing::info!(
                        resource_id = %skip.id,
                        error = %conflict,
                        "Skipping cleanup outcome: status was updated concurrently"
                    );
                }
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How a reconciliation ended once its outcome was written, or not
enum ReconciliationOutcome<R: EventSourcedResource> {
    Reconciled(R::ResourceState),
    /// The resource as the failure left it, with the error recorded
    Failed {
        recorded: R::ResourceState,
        error: R::ReconcileError,
    },
    /// Nothing was recorded: the deletion of the resource was requested, or
    /// its generation changed, after the reconciliation started
    Superseded,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The error that rolls back the transaction of a reconciliation. A failed
/// `reconcile` discards whatever the reconciler wrote before failing; its
/// failure is then recorded in a transaction of its own, since the database
/// may refuse every further statement of the one the reconciler failed in.
enum ReconcileTransactionError<R: EventSourcedResource> {
    ReconcileFailed(R::ReconcileError),
    Reconciliation(SimpleResourceReconciliationError<R>),
}

impl<R: EventSourcedResource> From<InternalError> for ReconcileTransactionError<R> {
    fn from(err: InternalError) -> Self {
        Self::Reconciliation(SimpleResourceReconciliationError::Internal(err))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a cleanup that did not fail did
enum CleanupOutcome {
    CleanedUp,
    /// The resource does not wait for a cleanup, such as one whose deletion
    /// completed meanwhile
    NotAwaitingCleanup,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The error that rolls back the transaction of a cleanup. A failed cleanup
/// discards whatever the reconciler wrote before failing; its failure is then
/// recorded in a transaction of its own.
enum CleanupTransactionError<R: EventSourcedResource> {
    CleanupFailed(ResourceCleanupFailure),
    Deletion(SimpleResourceDeletionError<R>),
}

impl<R: EventSourcedResource> From<InternalError> for CleanupTransactionError<R> {
    fn from(err: InternalError) -> Self {
        Self::Deletion(SimpleResourceDeletionError::Internal(err))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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
use init_on_startup::{InitOnStartup, InitOnStartupMeta};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use messaging_outbox::{
    InitialConsumerBoundary,
    JOB_MESSAGING_OUTBOX_STARTUP,
    MessageConsumer,
    MessageConsumerMeta,
    MessageConsumerT,
    MessageConsumptionMode,
};

use crate::domain::{
    DeclarativeResource,
    DeclarativeResourceState,
    EventSourcedResource,
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    ManagedResource,
    ResourceCleanupFailure,
    ResourceController,
    ResourceDeletionCompletion,
    ResourceEventStore,
    ResourceID,
    ResourceLifecycleMessage,
    ResourceLifecycleService,
    ResourceLifecycleTransitionError,
    ResourceLoadError,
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
    UnsettledResourcesScan,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The main lifecycle controller of a type driven by a
/// `SimpleResourceReconciler`: an outbox consumer of the resource lifecycle
/// messages, and a startup job that scans for unsettled resources
/// ([`UnsettledResourcesScan`]).
///
/// Each phase runs in a transaction of its own:
///
/// | State | Step | `process` returns |
/// | --- | --- | --- |
/// | Deletion requested | `cleanup`, then `complete_deletion` | `Ok` |
/// | Cleanup failed | `record_cleanup_failure` | an error |
/// | Needs reconciliation | `begin_reconciliation`, then `reconcile` and `complete_reconciliation` | `Ok` |
/// | Reconcile failed | rollback, then `fail_reconciliation` | `Ok`, or an error when the failure is transient |
/// | Deleted meanwhile | nothing | `Ok` |
/// | Changed meanwhile by another writer | the step again, on the current state | as that step returns |
/// | Anything else | nothing | `Ok` |
///
/// It reacts to `Applied` and `DeletionRequested`. A write that interrupts a
/// step, whatever it changed, makes `process` read the resource again and do
/// its next step, so a write whose message the controller ignores cannot leave
/// the resource behind. After `MAX_ATTEMPTS` interrupted steps it gives up
/// with an error, and the next start retries.
///
/// Register one per type, `b.add::<SimpleResourceController<S>>()`.
#[dill::component(pub)]
#[dill::interface(dyn ResourceController)]
#[dill::interface(dyn MessageConsumer)]
#[dill::interface(dyn MessageConsumerT<ResourceLifecycleMessage>)]
#[dill::interface(dyn InitOnStartup)]
#[dill::meta(MessageConsumerMeta {
    consumer_name: S::NAME,
    feeding_producers: &[MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE],
    consumption_mode: MessageConsumptionMode::TransactionalSelfManaged,
    initial_consumer_boundary: InitialConsumerBoundary::Latest,
})]
#[dill::meta(InitOnStartupMeta {
    job_name: S::NAME,
    depends_on: &[JOB_MESSAGING_OUTBOX_STARTUP],
    requires_transaction: false,
})]
pub struct SimpleResourceController<S: SimpleResourceControllerSpec> {
    catalog: dill::Catalog,
    _phantom: PhantomData<fn() -> S>,
}

impl<S: SimpleResourceControllerSpec> MessageConsumer for SimpleResourceController<S> {}

#[async_trait::async_trait]
impl<S: SimpleResourceControllerSpec> MessageConsumerT<ResourceLifecycleMessage>
    for SimpleResourceController<S>
{
    #[tracing::instrument(level = "debug", skip_all, name = "SimpleResourceController::consume_message", fields(controller = S::NAME))]
    async fn consume_message(
        &self,
        _target_catalog: &dill::Catalog,
        message: &ResourceLifecycleMessage,
    ) -> Result<(), InternalError> {
        // A new generation or a deletion request gives this controller work;
        // a status write that interrupts it is retried within `process`.
        // Reacting to status updates, its own included, would retry a failed
        // reconciliation on every record of its failure.
        if let ResourceLifecycleMessage::StatusUpdated(_) = message {
            return Ok(());
        }

        for id in message.resource_ids_to_process(S::Resource::type_uri()) {
            self.process(&id).await?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl<S: SimpleResourceControllerSpec> InitOnStartup for SimpleResourceController<S> {
    #[tracing::instrument(level = "debug", skip_all, name = "SimpleResourceController::run_initialization", fields(controller = S::NAME))]
    async fn run_initialization(&self) -> Result<(), InternalError> {
        UnsettledResourcesScan::new(self.catalog.clone(), S::Resource::type_uri().clone())
            .run(self)
            .await
    }
}

#[async_trait::async_trait]
impl<S: SimpleResourceControllerSpec> ResourceController for SimpleResourceController<S> {
    async fn process(&self, id: &ResourceID) -> Result<(), InternalError> {
        for _ in 0..Self::MAX_ATTEMPTS {
            match self.process_step(*id).await? {
                StepOutcome::Done => return Ok(()),
                StepOutcome::Interrupted => {}
            }
        }
        InternalError::bail(format!(
            "Resource {id} changed during each of {} attempts to process it",
            Self::MAX_ATTEMPTS
        ))
    }
}

impl<S: SimpleResourceControllerSpec> SimpleResourceController<S> {
    /// Steps another writer may interrupt in a row before `process` gives up
    const MAX_ATTEMPTS: usize = 10;

    async fn process_step(&self, id: ResourceID) -> Result<StepOutcome, InternalError> {
        let resource = transaction!(|event_store: Arc<
            dyn EventStore<<S::Resource as DeclarativeResource>::ResourceState>,
        >|
         -> Result<_, InternalError> {
            S::Resource::load(&id, event_store.as_ref()).await.int_err()
        })?;

        if resource.needs_cleanup() {
            self.process_deletion(id).await
        } else if resource.needs_reconciliation() {
            self.process_reconciliation(id).await
        } else {
            Ok(StepOutcome::Done)
        }
    }

    async fn process_reconciliation<R>(&self, id: ResourceID) -> Result<StepOutcome, InternalError>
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
            Ok(None) => return Ok(StepOutcome::Done),
            Err(
                E::Stale(
                    Stale::DeletionRequested(_)
                    | Stale::GenerationChanged(_)
                    | Stale::StatusGenerationChanged(_),
                )
                | E::ConcurrentModification(_),
            ) => return Ok(StepOutcome::Interrupted),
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
                .map(|_| Outcome::Reconciled);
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
                            .map(|_| Outcome::Failed { error });
                        Self::discard_superseded(id, failed)
                    }
                )
            }
            Err(Reconcile::Reconciliation(err)) => Err(err),
        };
        match finished {
            // Retried at the next start
            Ok(Outcome::Failed { error }) if error.is_transient() => Err(error.int_err()),
            Ok(Outcome::Reconciled | Outcome::Failed { .. }) => Ok(StepOutcome::Done),
            Ok(Outcome::Superseded)
            | Err(Failure::StatusConflict(_) | Failure::ConcurrentModification(_)) => {
                Ok(StepOutcome::Interrupted)
            }
            Err(err @ (Failure::LoadFailed(_) | Failure::Internal(_) | Failure::Lifecycle(_))) => {
                Err(err.int_err())
            }
        }
    }

    async fn process_deletion<R>(&self, id: ResourceID) -> Result<StepOutcome, InternalError>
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
            // The deletion completed meanwhile
            Ok(CleanupOutcome::NotAwaitingCleanup) => return Ok(StepOutcome::Done),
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
                // Retried at the next start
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
                Ok(())
            }
        );
        match completed {
            // Completed now or meanwhile
            Ok(()) => Ok(StepOutcome::Done),
            Err(E::ConcurrentModification(_)) => Ok(StepOutcome::Interrupted),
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

/// How one step of `process` ended
enum StepOutcome {
    /// Nothing more is due until the resource changes
    Done,
    /// Another writer changed the resource during the step, which is to be
    /// done again on the current state
    Interrupted,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How a reconciliation ended once its outcome was written, or not
enum ReconciliationOutcome<R: EventSourcedResource> {
    Reconciled,
    /// The failure was recorded
    Failed {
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

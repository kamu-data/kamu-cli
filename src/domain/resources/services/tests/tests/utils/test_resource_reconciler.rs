// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use internal_error::ErrorIntoInternal;
use kamu_resources::{
    ApplyResourceParams,
    ApplyResourceUseCase,
    DeclarativeResourceState,
    RequestResourcesDeletionUseCase,
    ResourceCleanupError,
    ResourceConditionsPatch,
    ResourceDeletionCompletion,
    ResourceLifecycleService,
    ResourceVersion,
    SimpleResourceReconciler,
};
use kamu_resources_services::testing::BaseResourceServiceHarness;

use crate::tests::utils::{
    TestPayloadCondition,
    TestResource,
    TestResourceReconcileError,
    TestResourceSpec,
    TestResourceState,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResourceReconciler
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Plays the steps of its [`TestReconcilerScript`]: each call of `reconcile`
/// or `cleanup` takes the next step of its own sequence
#[dill::component(pub)]
#[dill::interface(dyn SimpleResourceReconciler<TestResource>)]
pub struct TestResourceReconciler {
    apply_use_case: Arc<dyn ApplyResourceUseCase<TestResource>>,
    request_deletion_use_case: Arc<dyn RequestResourcesDeletionUseCase<TestResource>>,
    lifecycle_service: Arc<dyn ResourceLifecycleService<TestResource>>,
    script: Arc<TestReconcilerScript>,
}

#[async_trait::async_trait]
impl SimpleResourceReconciler<TestResource> for TestResourceReconciler {
    async fn reconcile(
        &self,
        resource: &TestResourceState,
    ) -> Result<(), TestResourceReconcileError> {
        self.script.reconcile_calls.fetch_add(1, Ordering::SeqCst);
        let step = self.script.reconcile.next();

        if let Some(write) = &step.concurrent_write {
            self.write_concurrently(write, resource).await;
        }

        match step.outcome {
            TestReconcileOutcome::Succeed => Ok(()),
            TestReconcileOutcome::FailTransiently => Err(TestResourceReconcileError::Internal(
                "simulated transient reconcile failure".int_err(),
            )),
            TestReconcileOutcome::Reject => Err(TestResourceReconcileError::Rejected(
                "simulated invalid spec".to_string(),
            )),
        }
    }

    async fn cleanup(&self, resource: &TestResourceState) -> Result<(), ResourceCleanupError> {
        let step = self.script.cleanup.next();

        if let Some(write) = &step.concurrent_write {
            self.write_concurrently(write, resource).await;
        }

        let fails = match step.outcome {
            TestCleanupOutcome::Succeed => false,
            TestCleanupOutcome::Fail => true,
            TestCleanupOutcome::FailFor(name) => resource.headers().name.as_str() == name,
        };
        if fails {
            return Err(ResourceCleanupError::Internal(
                "simulated cleanup failure".int_err(),
            ));
        }
        Ok(())
    }
}

impl TestResourceReconciler {
    /// Makes the write of another writer, committed before the step's
    /// outcome is recorded
    async fn write_concurrently(&self, write: &TestConcurrentWrite, resource: &TestResourceState) {
        match write {
            TestConcurrentWrite::UpdateConditions => {
                self.lifecycle_service
                    .update_conditions(
                        resource.id(),
                        resource.headers().status_generation,
                        &ResourceConditionsPatch::new().set(TestPayloadCondition::new(
                            serde_json::json!({ "writer": "another" }),
                        )),
                    )
                    .await
                    .unwrap();
            }
            TestConcurrentWrite::UpdateSpec { value } => {
                let params = ApplyResourceParams {
                    id: Some(*resource.id()),
                    headers: BaseResourceServiceHarness::make_headers_input(
                        resource.headers().account.clone(),
                        resource.headers().name.as_str(),
                    ),
                    spec: TestResourceSpec {
                        value: (*value).to_string(),
                    },
                };
                self.apply_use_case
                    .apply(params)
                    .await
                    .unwrap()
                    .expect_applied();
            }
            TestConcurrentWrite::RequestDeletion => {
                self.request_deletion_use_case
                    .execute(resource.headers().account.did.clone(), vec![*resource.id()])
                    .await
                    .unwrap();
            }
            TestConcurrentWrite::ReconcileAgain => {
                let started = self
                    .lifecycle_service
                    .begin_reconciliation(resource.id(), None)
                    .await
                    .unwrap()
                    .expect("resource should need reconciliation");
                self.lifecycle_service
                    .complete_reconciliation(
                        resource.id(),
                        ResourceVersion::from(started.headers()),
                    )
                    .await
                    .unwrap();
            }
            TestConcurrentWrite::CompleteDeletion => {
                self.lifecycle_service
                    .complete_deletion(&[ResourceDeletionCompletion {
                        id: *resource.id(),
                        expected_status_generation: None,
                    }])
                    .await
                    .unwrap();
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Script
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What [`TestResourceReconciler`] does on each call
pub struct TestReconcilerScript {
    reconcile: TestScriptedSteps<TestReconcileStep>,
    cleanup: TestScriptedSteps<TestCleanupStep>,
    reconcile_calls: Arc<AtomicU32>,
}

impl TestReconcilerScript {
    fn new(
        reconcile: TestScriptedSteps<TestReconcileStep>,
        cleanup: TestScriptedSteps<TestCleanupStep>,
    ) -> Self {
        Self {
            reconcile,
            cleanup,
            reconcile_calls: Arc::default(),
        }
    }

    fn with_reconcile_calls(self, reconcile_calls: Arc<AtomicU32>) -> Self {
        Self {
            reconcile_calls,
            ..self
        }
    }
}

/// The steps of the first calls, then one step for every later call
struct TestScriptedSteps<T: Clone> {
    first: Mutex<VecDeque<T>>,
    then: T,
}

impl<T: Clone> TestScriptedSteps<T> {
    fn always(step: T) -> Self {
        Self::first_then(Vec::new(), step)
    }

    fn first_then(first: Vec<T>, then: T) -> Self {
        Self {
            first: Mutex::new(first.into()),
            then,
        }
    }

    fn next(&self) -> T {
        self.first
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| self.then.clone())
    }
}

#[derive(Clone)]
struct TestReconcileStep {
    concurrent_write: Option<TestConcurrentWrite>,
    outcome: TestReconcileOutcome,
}

impl From<TestReconcileOutcome> for TestReconcileStep {
    fn from(outcome: TestReconcileOutcome) -> Self {
        Self {
            concurrent_write: None,
            outcome,
        }
    }
}

#[derive(Clone, Copy)]
enum TestReconcileOutcome {
    Succeed,
    FailTransiently,
    /// An error that is not transient
    Reject,
}

#[derive(Clone)]
struct TestCleanupStep {
    concurrent_write: Option<TestConcurrentWrite>,
    outcome: TestCleanupOutcome,
}

impl From<TestCleanupOutcome> for TestCleanupStep {
    fn from(outcome: TestCleanupOutcome) -> Self {
        Self {
            concurrent_write: None,
            outcome,
        }
    }
}

#[derive(Clone, Copy)]
enum TestCleanupOutcome {
    Succeed,
    Fail,
    /// Fails for the resource of this name only
    FailFor(&'static str),
}

/// A write of another writer that a step makes during the call
#[derive(Clone)]
pub enum TestConcurrentWrite {
    /// Updates a condition, which bumps the status generation
    UpdateConditions,
    /// Applies a new spec, which bumps the generation
    UpdateSpec {
        value: &'static str,
    },
    RequestDeletion,
    /// Starts and completes another reconciliation of the same generation
    ReconcileAgain,
    CompleteDeletion,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TestResourceReconcilerProvider
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The scripts tests pick from
#[derive(Default)]
pub enum TestResourceReconcilerProvider {
    /// Every call succeeds
    #[default]
    Stub,
    /// Every reconciliation fails transiently, every cleanup fails
    Failing,
    /// Every call succeeds; reconciliations are counted
    Counting(Arc<AtomicU32>),
    /// Fails the cleanup of the resource of this name only
    FailingCleanupOf(&'static str),
    /// The first cleanup updates the status as another writer, then fails if
    /// asked to
    InterferingCleanup { then_fails: bool },
    /// Every cleanup completes the deletion as another writer
    CompletingCleanup,
    /// The first cleanup fails
    FailingCleanupOnce,
    /// Every reconciliation updates the status as another writer, then is
    /// rejected if asked to
    InterferingReconcile { then_fails: bool },
    /// Every reconciliation is rejected
    Rejecting,
    /// The first reconciliation fails transiently
    FailingReconcileOnce,
    /// The first reconciliation makes this write as another writer. Needs a
    /// harness whose writes do not wait for a commit
    ConcurrentWrite(TestConcurrentWrite),
}

impl TestResourceReconcilerProvider {
    pub fn embed_into_catalog(self, b: &mut dill::CatalogBuilder) {
        b.add_value(self.into_script());
        b.add::<TestResourceReconciler>();
    }

    fn into_script(self) -> TestReconcilerScript {
        use TestCleanupOutcome as C;
        use TestReconcileOutcome as R;

        let succeeding_reconcile = || TestScriptedSteps::always(R::Succeed.into());
        let succeeding_cleanup = || TestScriptedSteps::always(C::Succeed.into());

        match self {
            Self::Stub => TestReconcilerScript::new(succeeding_reconcile(), succeeding_cleanup()),
            Self::Failing => TestReconcilerScript::new(
                TestScriptedSteps::always(R::FailTransiently.into()),
                TestScriptedSteps::always(C::Fail.into()),
            ),
            Self::Counting(reconcile_calls) => {
                TestReconcilerScript::new(succeeding_reconcile(), succeeding_cleanup())
                    .with_reconcile_calls(reconcile_calls)
            }
            Self::FailingCleanupOf(name) => TestReconcilerScript::new(
                succeeding_reconcile(),
                TestScriptedSteps::always(C::FailFor(name).into()),
            ),
            Self::InterferingCleanup { then_fails } => TestReconcilerScript::new(
                succeeding_reconcile(),
                TestScriptedSteps::first_then(
                    vec![TestCleanupStep {
                        concurrent_write: Some(TestConcurrentWrite::UpdateConditions),
                        outcome: if then_fails { C::Fail } else { C::Succeed },
                    }],
                    C::Succeed.into(),
                ),
            ),
            Self::CompletingCleanup => TestReconcilerScript::new(
                succeeding_reconcile(),
                TestScriptedSteps::always(TestCleanupStep {
                    concurrent_write: Some(TestConcurrentWrite::CompleteDeletion),
                    outcome: C::Succeed,
                }),
            ),
            Self::FailingCleanupOnce => TestReconcilerScript::new(
                succeeding_reconcile(),
                TestScriptedSteps::first_then(vec![C::Fail.into()], C::Succeed.into()),
            ),
            Self::InterferingReconcile { then_fails } => TestReconcilerScript::new(
                TestScriptedSteps::always(TestReconcileStep {
                    concurrent_write: Some(TestConcurrentWrite::UpdateConditions),
                    outcome: if then_fails { R::Reject } else { R::Succeed },
                }),
                succeeding_cleanup(),
            ),
            Self::Rejecting => TestReconcilerScript::new(
                TestScriptedSteps::always(R::Reject.into()),
                succeeding_cleanup(),
            ),
            Self::FailingReconcileOnce => TestReconcilerScript::new(
                TestScriptedSteps::first_then(vec![R::FailTransiently.into()], R::Succeed.into()),
                succeeding_cleanup(),
            ),
            Self::ConcurrentWrite(write) => TestReconcilerScript::new(
                TestScriptedSteps::first_then(
                    vec![TestReconcileStep {
                        concurrent_write: Some(write),
                        outcome: R::Succeed,
                    }],
                    R::Succeed.into(),
                ),
                succeeding_cleanup(),
            ),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

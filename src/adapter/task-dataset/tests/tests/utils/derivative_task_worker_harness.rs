// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::TimeDelta;
use dill::CatalogBuilder;
use kamu::*;
use kamu_datasets_services::DatasetOperationGuardImpl;
use kamu_task_system::{TaskExecutionIdentityMode, TaskWorkersConfig};
use odf::metadata::testing::MetadataFactory;

use super::{EngineScript, JobTaskWorkerHarness, ScriptedEngineProvisioner};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Tasks of derivative `bar`, whose input is root `foo`. The jobs are real, and
/// the engine is [`EngineScript`]
#[oop::extend(JobTaskWorkerHarness, base)]
pub struct DerivativeTaskWorkerHarness {
    base: JobTaskWorkerHarness,
}

impl DerivativeTaskWorkerHarness {
    /// `foo` was never pulled
    pub async fn new(execution_identity: TaskExecutionIdentityMode) -> Self {
        let harness = Self::build(execution_identity, |b| {
            JobTaskWorkerHarness::register_datasets(b);
            b.add::<TransformJobImpl>()
                .add::<VerifyJobImpl>()
                .add::<VerificationServiceImpl>()
                .add::<TransformPlannerImpl>()
                .add::<TransformExecutorImpl>()
                .add::<DatasetOperationGuardImpl>()
                .add_value(EngineScript::default())
                .add::<ScriptedEngineProvisioner>();
        })
        .await;
        harness
            .create_dataset(
                MetadataFactory::dataset_snapshot()
                    .name("foo")
                    .kind(odf::DatasetKind::Root)
                    .build(),
            )
            .await;
        harness
            .create_dataset(
                MetadataFactory::dataset_snapshot()
                    .name("bar")
                    .kind(odf::DatasetKind::Derivative)
                    .push_event(
                        MetadataFactory::set_transform()
                            .inputs_from_refs([
                                JobTaskWorkerHarness::dataset_id("foo").as_local_ref()
                            ])
                            .build(),
                    )
                    .push_event(MetadataFactory::set_data_schema().build())
                    .build(),
            )
            .await;
        harness
    }

    /// `foo` has a watermark to transform
    pub async fn with_input_data(execution_identity: TaskExecutionIdentityMode) -> Self {
        let harness = Self::new(execution_identity).await;
        harness
            .append("foo", MetadataFactory::set_data_schema().build())
            .await;
        harness.append_input_data().await;
        harness
    }

    /// Advances the watermark of `foo`
    pub async fn append_input_data(&self) {
        self.advance_clock(TimeDelta::seconds(1));
        self.append(
            "foo",
            MetadataFactory::add_data()
                .new_watermark(Some(self.now()))
                .build(),
        )
        .await;
    }

    /// Both datasets are known to the node, but cannot be opened
    pub async fn without_datasets(register_job: fn(&mut CatalogBuilder)) -> Self {
        Self::build(TaskExecutionIdentityMode::Enforce, register_job).await
    }

    async fn build(
        execution_identity: TaskExecutionIdentityMode,
        register_job: fn(&mut CatalogBuilder),
    ) -> Self {
        let workers_config = TaskWorkersConfig {
            execution_identity,
            ..TaskWorkersConfig::default()
        };
        Self {
            base: JobTaskWorkerHarness::with_config(&["foo", "bar"], register_job, workers_config)
                .await,
        }
    }

    pub fn engine(&self) -> Arc<EngineScript> {
        self.catalog().get_one().unwrap()
    }

    pub fn revoke_owner_of(&self, name: &str) {
        self.revoke(
            JobTaskWorkerHarness::OWNER,
            &JobTaskWorkerHarness::dataset_id(name),
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

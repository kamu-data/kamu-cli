// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_adapter_task_dataset as ats;
use kamu_core::{
    DatasetUpdateKind,
    DatasetUpdateKindResolver,
    PullResultUpToDate,
    RemoteDatasetUrlResolver,
};
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;
use kamu_task_system as ts;
use kamu_task_system::TaskErrorPayload;

use crate::{
    DatasetResourceUpdateDetails,
    DatasetTaskHelper,
    DatasetUpdateTaskHelper,
    DerivedDatasetFlowSensor,
    FLOW_TYPE_DATASET_TRANSFORM,
    FlowScopeDataset,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct FlowControllerTransform {
    catalog: dill::Catalog,
    flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
    dataset_update_task_helper: DatasetUpdateTaskHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn fs::FlowController)]
#[dill::meta(fs::FlowControllerMeta {
    flow_type: FLOW_TYPE_DATASET_TRANSFORM,
})]
impl FlowControllerTransform {
    pub fn new(
        catalog: dill::Catalog,
        flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
        dataset_entry_service: Arc<dyn DatasetEntryService>,
        dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
        remote_dataset_url_resolver: Arc<dyn RemoteDatasetUrlResolver>,
    ) -> Self {
        Self {
            catalog,
            flow_sensor_dispatcher,
            dataset_update_task_helper: DatasetUpdateTaskHelper::new(
                dataset_entry_service,
                dataset_update_kind_resolver,
                remote_dataset_url_resolver,
            ),
        }
    }
}

impl FlowControllerTransform {
    fn map_failure(
        flow: &fs::FlowState,
        failed: odf::metadata::tasks::TaskOutcomeFailed,
    ) -> Result<ts::TaskError, InternalError> {
        if let Some(error) = &failed.error
            && let Some(compacted) = ats::InputDatasetCompacted::from_task_error(error)
        {
            let dataset_id = compacted.int_err()?.input_dataset.did.ok_or_else(|| {
                InternalError::new("The compacted input of a transform task has no DID")
            })?;
            return Ok(ats::TaskErrorDatasetUpdate::InputDatasetCompacted(
                ats::InputDatasetCompactedError { dataset_id },
            )
            .into_task_error());
        }
        DatasetTaskHelper::map_failure(flow, failed)
    }
}

#[async_trait::async_trait]
impl fs::FlowController for FlowControllerTransform {
    fn flow_type(&self) -> &'static str {
        FLOW_TYPE_DATASET_TRANSFORM
    }

    #[tracing::instrument(name = "FlowControllerTransform::ensure_flow_sensor", skip_all)]
    async fn ensure_flow_sensor(
        &self,
        flow_binding: &fs::FlowBinding,
        activation: fs::FlowSensorActivation,
        reactive_rule: fs::ReactiveRule,
    ) -> Result<(), InternalError> {
        // Check if a sensor for this scope already exists
        if let Some(sensor) = self
            .flow_sensor_dispatcher
            .find_sensor(&flow_binding.scope)
            .await
        {
            tracing::debug!(scope=?flow_binding.scope, rule=?reactive_rule, "Updating existing sensor");

            // Sensor already exists, update its rule
            sensor.update_rule(reactive_rule);
            return Ok(());
        }

        // Create and register a new sensor

        tracing::info!(scope=?flow_binding.scope, rule=?reactive_rule, "Registering new sensor");

        let dataset_id = FlowScopeDataset::new(&flow_binding.scope).dataset_id();
        let sensor = DerivedDatasetFlowSensor::new(&dataset_id, reactive_rule);

        self.flow_sensor_dispatcher
            .register_sensor(&self.catalog, activation, Arc::new(sensor))
            .await?;

        Ok(())
    }

    #[tracing::instrument(name = "FlowControllerTransform::build_task_logical_plan", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_logical_plan(
        &self,
        flow: &fs::FlowState,
    ) -> Result<ts::LogicalPlan, InternalError> {
        let dataset_id = FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id();

        Ok(ats::LogicalPlanDatasetUpdate {
            dataset_id,
            fetch_uncacheable: false,
        }
        .into_logical_plan())
    }

    /// A `Transform`, or a `SyncFrom` for a dataset with a pull alias
    #[tracing::instrument(name = "FlowControllerTransform::build_task_request", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_request(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<fs::FlowTaskRequest>, InternalError> {
        let target = match self.dataset_update_task_helper.resolve_target(flow).await? {
            Some((target, DatasetUpdateKind::Transform)) => target,
            Some((target, DatasetUpdateKind::SyncFrom { remote_ref })) => {
                return self
                    .dataset_update_task_helper
                    .sync_from_task(target, remote_ref);
            }
            Some((_, DatasetUpdateKind::PollingIngest)) | None => return Ok(None),
        };

        Ok(Some(fs::FlowTaskRequest {
            account: target.account.clone(),
            spec: ts::TaskResourceSpecInput::Canonical(ts::TaskResourceSpec::Odf(
                odf::metadata::tasks::TaskSpec::Transform(
                    odf::metadata::tasks::TaskSpecTransform {
                        target: Some(target),
                        ..odf::metadata::tasks::TaskSpecTransform::default()
                    },
                ),
            )),
        }))
    }

    async fn map_task_outcome(
        &self,
        flow: &fs::FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> Result<ts::TaskOutcome, InternalError> {
        use odf::metadata::tasks::TaskOutcome as Outcome;

        Ok(match outcome {
            Outcome::Success(success) => {
                ts::TaskOutcome::Success(DatasetUpdateTaskHelper::updated_result::<
                    ats::TransformResultPayload,
                >(success)?)
            }
            Outcome::NoOp(_) => ts::TaskOutcome::Success(
                match self
                    .dataset_update_task_helper
                    .synced_up_to_date(flow)
                    .await?
                {
                    Some(result) => result,
                    None => ats::TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::Transform)
                        .into_task_result(),
                },
            ),
            Outcome::Failed(failed) => ts::TaskOutcome::Failed(Self::map_failure(flow, failed)?),
            Outcome::Cancelled(_) => ts::TaskOutcome::Cancelled,
        })
    }

    #[tracing::instrument(
        name = "FlowControllerTransform::propagate_success",
        skip_all,
        fields(flow_id = %success_flow_state.flow_id)
    )]
    async fn propagate_success(
        &self,
        success_flow_state: &fs::FlowState,
        task_result: &ts::TaskResult,
        finish_time: DateTime<Utc>,
    ) -> Result<(), InternalError> {
        let task_result_update =
            ats::TaskResultDatasetUpdate::from_task_result(task_result).int_err()?;

        match task_result_update {
            ats::TaskResultDatasetUpdate::UpToDate(_) => {
                tracing::debug!(flow_id = %success_flow_state.flow_id, "Transform up-to-date, skipping propagation");
                return Ok(());
            }

            ats::TaskResultDatasetUpdate::Updated {
                old_head,
                new_head,
                increment: dataset_increment,
                ..
            } => {
                let dataset_id =
                    FlowScopeDataset::new(&success_flow_state.flow_binding.scope).dataset_id();

                tracing::debug!(flow_id = %success_flow_state.flow_id, %dataset_id, "Transformed new data, propagating changes");

                let activation_cause = DatasetResourceUpdateDetails::upstream_flow_cause(
                    success_flow_state,
                    fs::ResourceChanges::NewData(fs::ResourceDataChanges {
                        blocks_added: dataset_increment.num_blocks,
                        records_added: dataset_increment.num_records,
                        new_watermark: dataset_increment.updated_watermark,
                    }),
                    old_head,
                    new_head,
                    finish_time,
                )?;

                self.flow_sensor_dispatcher
                    .dispatch_input_flow_success(
                        &self.catalog,
                        &success_flow_state.flow_binding,
                        activation_cause,
                    )
                    .await
                    .int_err()?;
            }
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

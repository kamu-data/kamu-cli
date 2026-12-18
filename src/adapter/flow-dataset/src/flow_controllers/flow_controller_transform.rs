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
    ResolveDatasetUpdateKindError,
};
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;
use kamu_task_system as ts;
use kamu_task_system::TaskErrorPayload;

use crate::{
    DATASET_RESOURCE_TYPE,
    DatasetResourceUpdateDetails,
    DatasetUpdateSource,
    DerivedDatasetFlowSensor,
    FLOW_TYPE_DATASET_TRANSFORM,
    FlowScopeDataset,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn fs::FlowController)]
#[dill::meta(fs::FlowControllerMeta {
    flow_type: FLOW_TYPE_DATASET_TRANSFORM,
})]
pub struct FlowControllerTransform {
    catalog: dill::Catalog,
    flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
    dataset_entry_service: Arc<dyn DatasetEntryService>,
    dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
}

impl FlowControllerTransform {
    fn map_result(result: ats::TransformResultPayload) -> ts::TaskResult {
        ats::TaskResultDatasetUpdate::Updated {
            old_head: Some(result.old_block_hash),
            new_head: result.new_block_hash,
            has_more: false,
            increment: odf::dataset::MetadataChainIncrementInterval {
                num_blocks: result.num_blocks,
                num_records: result.num_records,
                updated_watermark: result.new_watermark,
            },
        }
        .into_task_result()
    }

    fn map_failure(
        flow: &fs::FlowState,
        failed: odf::metadata::tasks::TaskOutcomeFailed,
    ) -> Result<ts::TaskError, InternalError> {
        if let Some(error) = &failed.error {
            if let Some(compacted) = ats::InputDatasetCompacted::from_task_error(error) {
                let dataset_id = compacted.int_err()?.input_dataset.did.ok_or_else(|| {
                    InternalError::new("The compacted input of a transform task has no DID")
                })?;
                return Ok(ats::TaskErrorDatasetUpdate::InputDatasetCompacted(
                    ats::InputDatasetCompactedError { dataset_id },
                )
                .into_task_error());
            }
            if let Some(head_moved) = ats::HeadMoved::from_task_error(error) {
                let head_moved = head_moved.int_err()?;
                return Ok(
                    ats::TaskErrorDatasetCommit::RefMoved(ats::DatasetRefMovedError {
                        dataset_id: FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id(),
                        block_ref: odf::BlockRef::Head,
                        expected_block_hash: head_moved.expected_head,
                        actual_block_hash: head_moved.actual_head,
                    })
                    .into_task_error(),
                );
            }
        }
        Ok(ts::TaskError::general(failed.message, failed.recoverable))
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

    /// Left to the legacy task system: a dataset with a pull alias, which is
    /// synced instead, and an ambiguous alias or a deleted dataset, which fail
    /// the legacy task with their reason
    #[tracing::instrument(name = "FlowControllerTransform::build_task_resource", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_resource(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<fs::FlowTaskResource>, InternalError> {
        let dataset_id = FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id();

        let Some(target) = self
            .dataset_entry_service
            .resolve_dataset_handle(&dataset_id.into(), None)
            .await
            .int_err()?
        else {
            return Ok(None);
        };

        match self
            .dataset_update_kind_resolver
            .resolve_update_kind(&target.clone().into())
            .await
        {
            Ok(DatasetUpdateKind::Transform) => {}
            Ok(DatasetUpdateKind::PollingIngest | DatasetUpdateKind::SyncFrom { .. })
            | Err(ResolveDatasetUpdateKindError::AmbiguousSource(_)) => return Ok(None),
            Err(ResolveDatasetUpdateKindError::Internal(e)) => return Err(e),
        }

        Ok(Some(fs::FlowTaskResource {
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

    fn map_task_outcome(
        &self,
        flow: &fs::FlowState,
        outcome: odf::metadata::tasks::TaskOutcome,
    ) -> Result<ts::TaskOutcome, InternalError> {
        use odf::metadata::tasks::TaskOutcome as Outcome;

        Ok(match outcome {
            Outcome::Success(success) => ts::TaskOutcome::Success(Self::map_result(
                ts::TaskPayload::from_success(success).int_err()?,
            )),
            Outcome::NoOp(_) => ts::TaskOutcome::Success(
                ats::TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::Transform)
                    .into_task_result(),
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

                let activation_cause = fs::FlowActivationCause::ResourceUpdate(
                    fs::FlowActivationCauseResourceUpdate {
                        activation_time: finish_time,
                        changes: fs::ResourceChanges::NewData(fs::ResourceDataChanges {
                            blocks_added: dataset_increment.num_blocks,
                            records_added: dataset_increment.num_records,
                            new_watermark: dataset_increment.updated_watermark,
                        }),
                        resource_type: DATASET_RESOURCE_TYPE.to_string(),
                        details: serde_json::to_value(DatasetResourceUpdateDetails {
                            dataset_id,
                            source: DatasetUpdateSource::UpstreamFlow {
                                flow_id: success_flow_state.flow_id,
                                flow_type: success_flow_state.flow_binding.flow_type.clone(),
                                maybe_flow_config_snapshot: success_flow_state
                                    .config_snapshot
                                    .clone(),
                            },
                            new_head,
                            old_head_maybe: old_head,
                        })
                        .int_err()?,
                    },
                );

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

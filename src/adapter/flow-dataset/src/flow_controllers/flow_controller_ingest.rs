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
    PollingIngestResultUpToDate,
    PullResultUpToDate,
    RemoteDatasetUrlResolver,
};
use kamu_datasets::DatasetEntryService;
use kamu_flow_system as fs;
use kamu_task_system as ts;

use crate::{
    DATASET_RESOURCE_TYPE,
    DatasetResourceUpdateDetails,
    DatasetTaskHelper,
    DatasetUpdateSource,
    DatasetUpdateTaskHelper,
    FLOW_TYPE_DATASET_INGEST,
    FlowConfigRuleIngest,
    FlowScopeDataset,
    IngestFlowEvaluator,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct FlowControllerIngest {
    catalog: dill::Catalog,
    flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
    flow_run_service: Arc<dyn fs::FlowRunService>,
    ingest_flow_evaluator: Arc<dyn IngestFlowEvaluator>,
    dataset_update_task_helper: DatasetUpdateTaskHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn fs::FlowController)]
#[dill::meta(fs::FlowControllerMeta {
    flow_type: FLOW_TYPE_DATASET_INGEST,
})]
impl FlowControllerIngest {
    pub fn new(
        catalog: dill::Catalog,
        flow_sensor_dispatcher: Arc<dyn fs::FlowSensorDispatcher>,
        flow_run_service: Arc<dyn fs::FlowRunService>,
        ingest_flow_evaluator: Arc<dyn IngestFlowEvaluator>,
        dataset_entry_service: Arc<dyn DatasetEntryService>,
        dataset_update_kind_resolver: Arc<dyn DatasetUpdateKindResolver>,
        remote_dataset_url_resolver: Arc<dyn RemoteDatasetUrlResolver>,
    ) -> Self {
        Self {
            catalog,
            flow_sensor_dispatcher,
            flow_run_service,
            ingest_flow_evaluator,
            dataset_update_task_helper: DatasetUpdateTaskHelper::new(
                dataset_entry_service,
                dataset_update_kind_resolver,
                remote_dataset_url_resolver,
            ),
        }
    }
}

impl FlowControllerIngest {
    fn fetch_uncacheable(flow: &fs::FlowState) -> Result<bool, InternalError> {
        if let Some(config_snapshot) = flow.config_snapshot.as_ref()
            && config_snapshot.rule_type == FlowConfigRuleIngest::TYPE_ID
        {
            Ok(FlowConfigRuleIngest::from_flow_config(config_snapshot)?.fetch_uncacheable)
        } else {
            Ok(false)
        }
    }

    fn map_result(result: ats::PollingIngestResultPayload) -> ts::TaskResult {
        ats::TaskResultDatasetUpdate::Updated {
            old_head: Some(result.old_block_hash),
            new_head: result.new_block_hash,
            has_more: result.has_more,
            increment: odf::dataset::MetadataChainIncrementInterval {
                num_blocks: result.num_blocks,
                num_records: result.num_records,
                updated_watermark: result.new_watermark,
            },
        }
        .into_task_result()
    }

    /// The outcome of the task does not say why there was nothing to ingest, so
    /// the metadata of the dataset is asked
    async fn up_to_date_result(
        &self,
        flow: &fs::FlowState,
    ) -> Result<ts::TaskResult, InternalError> {
        if let Some(result) = self
            .dataset_update_task_helper
            .synced_up_to_date(flow)
            .await?
        {
            return Ok(result);
        }
        let dataset_id = FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id();
        let uncacheable = self
            .ingest_flow_evaluator
            .is_source_uncacheable(&dataset_id)
            .await
            .unwrap_or_else(|e| {
                // Only a hint for the user: an error must not keep the flow from finishing
                tracing::error!(
                    error = ?e,
                    error_msg = %e,
                    "Could not check whether the source is uncacheable",
                );
                false
            });
        Ok(
            ats::TaskResultDatasetUpdate::UpToDate(PullResultUpToDate::PollingIngest(
                PollingIngestResultUpToDate { uncacheable },
            ))
            .into_task_result(),
        )
    }

    async fn run_next_iteration_ingest(
        &self,
        flow_state: &fs::FlowState,
        previous_flow_finish_time: DateTime<Utc>,
    ) -> Result<(), InternalError> {
        let activation_cause =
            fs::FlowActivationCause::IterationFinished(fs::FlowActivationCauseIterationFinished {
                activation_time: previous_flow_finish_time,
            });

        // Trigger another run to fetch remaining data
        self.flow_run_service
            .run_flow_automatically(
                activation_cause.activation_time(),
                &flow_state.flow_binding,
                vec![activation_cause.clone()],
                None,
                flow_state.config_snapshot.clone(),
            )
            .await
            .int_err()?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl fs::FlowController for FlowControllerIngest {
    fn flow_type(&self) -> &'static str {
        FLOW_TYPE_DATASET_INGEST
    }

    #[tracing::instrument(name = "FlowControllerIngest::build_task_logical_plan", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_logical_plan(
        &self,
        flow: &fs::FlowState,
    ) -> Result<ts::LogicalPlan, InternalError> {
        let dataset_id = FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id();

        Ok(ats::LogicalPlanDatasetUpdate {
            dataset_id,
            fetch_uncacheable: Self::fetch_uncacheable(flow)?,
        }
        .into_logical_plan())
    }

    /// A `PollingIngest`, or a `SyncFrom` for a dataset with a pull alias
    #[tracing::instrument(name = "FlowControllerIngest::build_task_resource", skip_all, fields(flow_id = %flow.flow_id))]
    async fn build_task_resource(
        &self,
        flow: &fs::FlowState,
    ) -> Result<Option<fs::FlowTaskResource>, InternalError> {
        let target = match self.dataset_update_task_helper.resolve_target(flow).await? {
            Some((target, DatasetUpdateKind::PollingIngest)) => target,
            Some((target, DatasetUpdateKind::SyncFrom { remote_ref })) => {
                return self
                    .dataset_update_task_helper
                    .sync_from_task(target, remote_ref);
            }
            Some((_, DatasetUpdateKind::Transform)) | None => return Ok(None),
        };

        Ok(Some(fs::FlowTaskResource {
            account: target.account.clone(),
            spec: ts::TaskResourceSpecInput::Canonical(ts::TaskResourceSpec::PollingIngest(
                ts::TaskSpecPollingIngest {
                    common: ts::TaskSpecCommon::default(),
                    params: ts::PollingIngestParams {
                        target: Some(target),
                        fetch_uncacheable: Some(Self::fetch_uncacheable(flow)?),
                        target_records_per_slice: None,
                    },
                },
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
                ts::TaskOutcome::Success(match DatasetUpdateTaskHelper::sync_result(&success)? {
                    Some(result) => result,
                    None => Self::map_result(ts::TaskPayload::from_success(success).int_err()?),
                })
            }
            Outcome::NoOp(_) => ts::TaskOutcome::Success(self.up_to_date_result(flow).await?),
            Outcome::Failed(failed) => {
                ts::TaskOutcome::Failed(DatasetTaskHelper::map_failure(flow, failed)?)
            }
            Outcome::Cancelled(_) => ts::TaskOutcome::Cancelled,
        })
    }

    #[tracing::instrument(name = "FlowControllerIngest::propagate_success", skip_all, fields(flow_id = %success_flow_state.flow_id))]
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
                tracing::debug!(flow_id = %success_flow_state.flow_id, "Ingest up-to-date, skipping propagation");
                return Ok(());
            }
            ats::TaskResultDatasetUpdate::Updated {
                old_head,
                new_head,
                has_more,
                increment: dataset_increment,
            } => {
                let dataset_id =
                    FlowScopeDataset::new(&success_flow_state.flow_binding.scope).dataset_id();

                tracing::debug!(flow_id = %success_flow_state.flow_id, %dataset_id, "Ingested new data, propagating changes");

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

                if has_more
                    && let Some(config_snapshot) = success_flow_state.config_snapshot.as_ref()
                    && FlowConfigRuleIngest::from_flow_config(config_snapshot)?.fetch_next_iteration
                {
                    self.run_next_iteration_ingest(success_flow_state, finish_time)
                        .await?;
                }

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

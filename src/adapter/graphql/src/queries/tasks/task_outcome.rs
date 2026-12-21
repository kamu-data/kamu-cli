// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_adapter_task_dataset::{
    TaskErrorDatasetCommit,
    TaskErrorDatasetReset,
    TaskErrorDatasetUpdate,
    TaskErrorDatasetVerify,
};
use kamu_adapter_task_webhook::TaskErrorWebhookDelivery;
use kamu_datasets::DatasetRegistry;
use kamu_task_system as ts;

use crate::prelude::*;
use crate::queries::{Account, Dataset};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Describes a certain final outcome of the task
#[derive(Union, Debug)]
pub enum TaskOutcome {
    /// Task succeeded
    Success(TaskOutcomeSuccess),
    /// Task failed to complete
    Failed(TaskOutcomeFailed),
    /// Task was cancelled by a user
    Cancelled(TaskOutcomeCancelled),
}

impl TaskOutcome {
    pub async fn from_task_outcome(
        ctx: &Context<'_>,
        task_outcome: &ts::TaskOutcome,
    ) -> Result<Self, InternalError> {
        let result = match task_outcome {
            ts::TaskOutcome::Success(_) => Self::Success(TaskOutcomeSuccess {
                message: "SUCCESS".to_owned(),
            }),

            ts::TaskOutcome::Failed(e) => Self::Failed(TaskOutcomeFailed {
                reason: TaskFailureReason::from_task_error(ctx, e).await?,
            }),

            ts::TaskOutcome::Cancelled => Self::Cancelled(TaskOutcomeCancelled {
                message: "CANCELLED".to_owned(),
            }),
        };
        Ok(result)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Task completed successfully
#[derive(SimpleObject, Debug)]
pub struct TaskOutcomeSuccess {
    /// Human-readable success message
    message: String,
}

/// Task was cancelled before completing
#[derive(SimpleObject, Debug)]
pub struct TaskOutcomeCancelled {
    /// Human-readable cancellation message
    message: String,
}

/// Task failed
#[derive(SimpleObject, Debug)]
pub struct TaskOutcomeFailed {
    /// Why the task failed
    reason: TaskFailureReason,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Cause of a task failure
#[derive(Union, Debug)]
pub enum TaskFailureReason {
    General(TaskFailureReasonGeneral),
    InputDatasetCompacted(TaskFailureReasonInputDatasetCompacted),
    WebhookDeliveryProblem(TaskFailureReasonWebhookDeliveryProblem),
    VerificationFailed(TaskFailureReasonVerificationFailed),
}

/// Task failed for a reason without a dedicated type
#[derive(SimpleObject, Debug)]
pub struct TaskFailureReasonGeneral {
    /// Human-readable description of the failure
    message: String,
    /// Whether the failure is transient and the task may be retried
    recoverable: bool,
}

/// Transform failed because an input dataset was compacted
#[derive(SimpleObject, Debug)]
pub struct TaskFailureReasonInputDatasetCompacted {
    /// Input dataset that was compacted
    input_dataset: Dataset,
    /// Human-readable description of the failure
    message: String,
}

/// Webhook could not be delivered to its target
#[derive(SimpleObject, Debug)]
pub struct TaskFailureReasonWebhookDeliveryProblem {
    /// URL the delivery was sent to
    target_url: url::Url,
    /// Description of the delivery problem
    message: String,
}

/// Dataset was verified and found inconsistent
#[derive(SimpleObject, Debug)]
pub struct TaskFailureReasonVerificationFailed {
    /// What is wrong with the dataset
    problem: VerificationProblem,
    /// Hash of the block that has the problem
    block_hash: Multihash<'static>,
    /// Human-readable description of the failure
    message: String,
}

/// What a verification found to be wrong with a dataset
#[derive(Enum, Debug, Copy, Clone, Eq, PartialEq)]
#[graphql(remote = "kamu_adapter_task_dataset::VerificationProblem")]
pub enum VerificationProblem {
    /// Dataset does not store the block
    BlockNotFound,
    /// Block has a version that the node does not support
    BlockVersion,
    /// Block cannot be read, or may not follow the one before it
    BlockMalformed,
    /// Data file of the block is missing, or is not the one it describes
    DataDoesNotMatchMetadata,
    /// Checkpoint of the block is missing, or is not the one it describes
    CheckpointDoesNotMatchMetadata,
    /// Replaying the transformation gives another result than the block records
    TransformNotReproducible,
}

impl TaskFailureReason {
    pub async fn from_task_error(
        ctx: &Context<'_>,
        e: &ts::TaskError,
    ) -> Result<Self, InternalError> {
        Ok(match e.error_type.as_str() {
            ts::TaskError::TASK_ERROR_EMPTY => {
                TaskFailureReason::General(TaskFailureReasonGeneral {
                    message: "FAILED".to_owned(),
                    recoverable: e.recoverable,
                })
            }

            ts::TaskError::TASK_ERROR_GENERAL => {
                TaskFailureReason::General(TaskFailureReasonGeneral {
                    message: e.general_message().unwrap_or("FAILED").to_owned(),
                    recoverable: e.recoverable,
                })
            }

            TaskErrorDatasetUpdate::TYPE_ID => {
                let update_error = TaskErrorDatasetUpdate::from_task_error(e)?;
                match update_error {
                    TaskErrorDatasetUpdate::InputDatasetCompacted(e) => {
                        let dataset_registry = from_catalog_n!(ctx, dyn DatasetRegistry);
                        let hdl = dataset_registry
                            .resolve_dataset_handle_by_ref(&e.dataset_id.as_local_ref())
                            .await
                            .int_err()?;

                        let account = Account::from_handle(hdl.account.clone());

                        let dataset = Dataset::new_access_checked(account, hdl);
                        TaskFailureReason::InputDatasetCompacted(
                            TaskFailureReasonInputDatasetCompacted {
                                message: "Input dataset was compacted".to_owned(),
                                input_dataset: dataset,
                            },
                        )
                    }
                }
            }

            TaskErrorDatasetCommit::TYPE_ID => {
                let commit_error = TaskErrorDatasetCommit::from_task_error(e)?;
                match commit_error {
                    TaskErrorDatasetCommit::RefMoved(_) => {
                        TaskFailureReason::General(TaskFailureReasonGeneral {
                            message: "Dataset reference was moved by a concurrent update"
                                .to_owned(),
                            recoverable: e.recoverable,
                        })
                    }
                }
            }

            TaskErrorDatasetReset::TYPE_ID => {
                let reset_error = TaskErrorDatasetReset::from_task_error(e)?;
                match reset_error {
                    TaskErrorDatasetReset::ResetHeadNotFound => {
                        TaskFailureReason::General(TaskFailureReasonGeneral {
                            message: "New head hash to reset not found".to_owned(),
                            recoverable: e.recoverable,
                        })
                    }
                    TaskErrorDatasetReset::OldHeadMismatch(_) => {
                        TaskFailureReason::General(TaskFailureReasonGeneral {
                            message: "Dataset head is not the expected old head".to_owned(),
                            recoverable: e.recoverable,
                        })
                    }
                }
            }

            TaskErrorDatasetVerify::TYPE_ID => {
                let TaskErrorDatasetVerify::Inconsistent(inconsistency) =
                    TaskErrorDatasetVerify::from_task_error(e)?;
                TaskFailureReason::VerificationFailed(TaskFailureReasonVerificationFailed {
                    problem: inconsistency.details.problem.into(),
                    block_hash: inconsistency.details.block_hash.into(),
                    message: inconsistency.message,
                })
            }

            TaskErrorWebhookDelivery::TYPE_ID => {
                let webhook_error = TaskErrorWebhookDelivery::from_task_error(e)?;
                TaskFailureReason::WebhookDeliveryProblem(TaskFailureReasonWebhookDeliveryProblem {
                    target_url: webhook_error.target_url().clone(),
                    message: match webhook_error {
                        TaskErrorWebhookDelivery::ConnectionTimeout(e) => {
                            format!("Response timeout after {} seconds", e.timeout.as_secs())
                        }
                        TaskErrorWebhookDelivery::FailedToConnect(_) => {
                            "Failed to connect".to_owned()
                        }
                        TaskErrorWebhookDelivery::UnsuccessfulResponse(e) => {
                            format!(
                                "Unsuccessful response code: {} {}",
                                e.status_code,
                                ::http::StatusCode::from_u16(e.status_code)
                                    .unwrap()
                                    .canonical_reason()
                                    .unwrap_or("Unknown")
                            )
                        }
                    },
                })
            }

            _ => {
                tracing::error!("Unexpected task error type: {}", e.error_type,);
                TaskFailureReason::General(TaskFailureReasonGeneral {
                    message: "Unexpected task error type".to_owned(),
                    recoverable: e.recoverable,
                })
            }
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

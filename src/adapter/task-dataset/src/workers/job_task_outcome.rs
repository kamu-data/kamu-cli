// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;

use internal_error::{InternalError, ResultIntoInternal};
use kamu_core::EngineProvisioningError;
use kamu_core::engine::EngineError;
use kamu_datasets::{DatasetPermissionMissingError, InaccessibleTransformInputsError};
use kamu_task_system::{ExecutionDenied, TaskErrorPayload};

use crate::HeadMoved;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Builds the outcomes of tasks that run a job
pub(crate) struct JobTaskOutcome;

impl JobTaskOutcome {
    pub(crate) fn no_op() -> odf::metadata::tasks::TaskOutcome {
        odf::metadata::tasks::TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {})
    }

    /// Fails the task with `message`, which must tell nothing that its readers
    /// may not see. The details of `error` go to the log only
    pub(crate) fn failed(
        error: &impl Error,
        message: impl Into<String>,
        recoverable: bool,
    ) -> odf::metadata::tasks::TaskOutcome {
        Self::failed_outcome(error, message.into(), recoverable, None)
    }

    /// Fails the task because a dataset it needs does not exist
    pub(crate) fn failed_by_missing_dataset(
        error: &odf::DatasetNotFoundError,
        target: &odf::DatasetHandle,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        Self::denied(error, error.dataset_ref.id().unwrap_or(&target.did))
    }

    /// Fails the task because it may not use a dataset it needs: the one that
    /// the error names, else the target
    pub(crate) fn failed_by_access(
        error: &odf::AccessError,
        target: &odf::DatasetHandle,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        let maybe_reason = error.source();
        let maybe_dataset_ref = maybe_reason
            .and_then(|reason| reason.downcast_ref::<DatasetPermissionMissingError>())
            .map(|reason| &reason.dataset_ref)
            .or_else(|| {
                let reason = maybe_reason?.downcast_ref::<InaccessibleTransformInputsError>()?;
                reason.inputs.first().map(|input| &input.dataset_ref)
            });
        let dataset_id = maybe_dataset_ref
            .and_then(odf::DatasetRef::id)
            .unwrap_or(&target.did);
        Self::denied(error, dataset_id)
    }

    /// A missing dataset fails the task as a denied one does, so the task does not
    /// tell whether a dataset exists
    fn denied(
        error: &impl Error,
        dataset_id: &odf::DatasetID,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        Self::failed_with(
            error,
            "A dataset that the task needs does not exist, or the task may not use it",
            false,
            &ExecutionDenied::new(dataset_id.clone()),
        )
    }

    /// Fails the task, recoverably, because another writer moved `HEAD` first
    pub(crate) fn failed_by_moved_head(
        error: &odf::dataset::RefCASError,
        message: impl Into<String>,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        let payload = HeadMoved {
            expected_head: error.expected.clone(),
            actual_head: error.actual.clone(),
        };
        Self::failed_with(error, message, true, &payload)
    }

    /// Fails the task because the engine that runs its transform failed
    pub(crate) fn failed_by_engine(error: &EngineError) -> odf::metadata::tasks::TaskOutcome {
        // The engine's own message may name columns of the inputs
        let message = match error {
            EngineError::InvalidQuery(_) => "The engine rejected the query",
            EngineError::ProcessError(_)
            | EngineError::ContractError(_)
            | EngineError::InternalError(_) => "The engine failed to run the transform",
        };
        Self::failed(error, message, error.is_recoverable())
    }

    /// Fails the task because the engine it needs could not start
    pub(crate) fn failed_by_engine_provisioning(
        error: &EngineProvisioningError,
    ) -> odf::metadata::tasks::TaskOutcome {
        Self::failed(
            error,
            "The engine could not be started",
            error.is_recoverable(),
        )
    }

    /// [`Self::failed`] with a typed error
    pub(crate) fn failed_with(
        error: &impl Error,
        message: impl Into<String>,
        recoverable: bool,
        payload: &impl TaskErrorPayload,
    ) -> Result<odf::metadata::tasks::TaskOutcome, InternalError> {
        let payload = payload.to_task_error().int_err()?;
        Ok(Self::failed_outcome(
            error,
            message.into(),
            recoverable,
            Some(payload),
        ))
    }

    fn failed_outcome(
        error: &impl Error,
        message: String,
        recoverable: bool,
        maybe_payload: Option<odf::metadata::tasks::TaskError>,
    ) -> odf::metadata::tasks::TaskOutcome {
        if recoverable {
            tracing::error!(?error, error_msg = %error, "{message}");
        } else {
            tracing::warn!(?error, error_msg = %error, "{message}");
        }
        odf::metadata::tasks::TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
            message,
            recoverable,
            error: maybe_payload,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use kamu_datasets::{DatasetPermission, InaccessibleTransformInput};
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn test_denied_dataset_is_the_one_the_error_names_or_else_the_target() {
        let target = odf::metadata::testing::handle(&"alice", &"bar", odf::DatasetKind::Derivative);
        let input = odf::DatasetID::new_seeded_ed25519(b"input");
        let missing = |dataset_ref| {
            let error = odf::DatasetNotFoundError::new(dataset_ref);
            JobTaskOutcome::failed_by_missing_dataset(&error, &target)
        };
        let refused = |reason| {
            let error = odf::AccessError::Unauthorized(reason);
            JobTaskOutcome::failed_by_access(&error, &target)
        };

        for (outcome, dataset) in [
            (missing(input.as_local_ref()), &input),
            (missing(target.alias().as_local_ref()), &target.did),
            (
                refused(
                    DatasetPermissionMissingError {
                        permission: DatasetPermission::Read,
                        dataset_ref: input.as_local_ref(),
                    }
                    .into(),
                ),
                &input,
            ),
            (
                refused(
                    InaccessibleTransformInputsError {
                        inputs: vec![InaccessibleTransformInput {
                            dataset_ref: input.as_local_ref(),
                            name: "secret".to_string(),
                        }],
                    }
                    .into(),
                ),
                &input,
            ),
            (refused("secret reason".into()), &target.did),
        ] {
            let odf::metadata::tasks::TaskOutcome::Failed(failed) = outcome.unwrap() else {
                panic!("The task did not fail");
            };
            let denied = ExecutionDenied::from_task_error(&failed.error.unwrap());
            assert_eq!(
                denied.unwrap().unwrap(),
                ExecutionDenied::new(dataset.clone())
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

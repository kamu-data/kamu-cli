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
use kamu_task_system::TaskErrorPayload;
use odf::metadata::tasks::TaskOutcome;

use crate::HeadMoved;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Builds the outcomes of tasks that run a job
pub(crate) struct JobTaskOutcome;

impl JobTaskOutcome {
    pub(crate) fn no_op() -> TaskOutcome {
        TaskOutcome::NoOp(odf::metadata::tasks::TaskOutcomeNoOp {})
    }

    /// Fails the task with `message`, which must tell nothing that its readers
    /// may not see. The details of `error` go to the log only
    pub(crate) fn failed(
        error: &impl Error,
        message: impl Into<String>,
        recoverable: bool,
    ) -> TaskOutcome {
        Self::failed_outcome(error, message.into(), recoverable, None)
    }

    /// Fails the task, recoverably, because another writer moved `HEAD` first
    pub(crate) fn failed_by_moved_head(
        error: &odf::dataset::RefCASError,
        message: impl Into<String>,
    ) -> Result<TaskOutcome, InternalError> {
        let payload = HeadMoved {
            expected_head: error.expected.clone(),
            actual_head: error.actual.clone(),
        };
        Self::failed_with(error, message, true, &payload)
    }

    /// [`Self::failed`] with a typed error
    pub(crate) fn failed_with(
        error: &impl Error,
        message: impl Into<String>,
        recoverable: bool,
        payload: &impl TaskErrorPayload,
    ) -> Result<TaskOutcome, InternalError> {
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
    ) -> TaskOutcome {
        if recoverable {
            tracing::error!(?error, error_msg = %error, "{message}");
        } else {
            tracing::warn!(?error, error_msg = %error, "{message}");
        }
        TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
            message,
            recoverable,
            error: maybe_payload,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

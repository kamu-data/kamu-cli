// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{RECONCILIATION_ERROR_CODE_INTERNAL_ERROR, ResourceReconcileError};

use crate::{TaskErrorPayload, TaskResource, TaskResourceLifecycleError, UnsupportedTaskKind};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why the task controller could not admit a task
pub const RECONCILIATION_ERROR_CODE_UNSUPPORTED_TASK_KIND: &str = "unsupported-task-kind";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum TaskResourceReconcileError {
    /// No worker of this node serves the task's kind
    #[error("No worker serves tasks of kind '{task_kind}'")]
    UnsupportedKind { task_kind: String },

    #[error(transparent)]
    Internal(InternalError),
}

impl TaskResourceReconcileError {
    /// The details of a rejection, as the task's `Failed` outcome records them
    pub fn to_task_error(&self) -> Result<Option<odf::metadata::tasks::TaskError>, InternalError> {
        match self {
            Self::UnsupportedKind { task_kind } => UnsupportedTaskKind {
                task_kind: task_kind.clone(),
            }
            .to_task_error()
            .map(Some)
            .int_err(),
            Self::Internal(_) => Ok(None),
        }
    }
}

impl ResourceReconcileError for TaskResourceReconcileError {
    fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedKind { .. } => RECONCILIATION_ERROR_CODE_UNSUPPORTED_TASK_KIND,
            Self::Internal(_) => RECONCILIATION_ERROR_CODE_INTERNAL_ERROR,
        }
    }

    fn user_message(&self) -> String {
        self.to_string()
    }

    fn is_transient(&self) -> bool {
        match self {
            Self::UnsupportedKind { .. } => false,
            Self::Internal(_) => true,
        }
    }
}

kamu_resources::impl_event_sourced_resource!(
    resource = TaskResource,
    reconcile_error = TaskResourceReconcileError,
    lifecycle_error = TaskResourceLifecycleError,
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

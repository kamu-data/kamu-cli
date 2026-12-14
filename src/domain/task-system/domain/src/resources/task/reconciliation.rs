// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_resources::{RECONCILIATION_ERROR_CODE_INTERNAL_ERROR, ResourceReconcileError};

use crate::{TaskResource, TaskResourceLifecycleError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why the task controller could not admit a task
#[derive(Debug, thiserror::Error)]
pub enum TaskResourceReconcileError {
    #[error(transparent)]
    Internal(InternalError),
}

impl ResourceReconcileError for TaskResourceReconcileError {
    fn code(&self) -> &'static str {
        match self {
            Self::Internal(_) => RECONCILIATION_ERROR_CODE_INTERNAL_ERROR,
        }
    }

    fn user_message(&self) -> String {
        self.to_string()
    }

    fn is_transient(&self) -> bool {
        match self {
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

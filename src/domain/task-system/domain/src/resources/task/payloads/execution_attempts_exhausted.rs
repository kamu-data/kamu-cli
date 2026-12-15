// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};

use crate::TaskErrorPayload;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Workers crashed or abandoned the task more often than the node allows.
/// Recoverable. Recorded by the [`crate::TaskClaimLifecycle`] when it gives up
/// rescheduling the task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ExecutionAttemptsExhausted {
    /// Executions that ended in a crash or an abandoned claim
    pub attempts: u32,
    /// What ended the last of them
    pub last_error: String,
}

impl TaskErrorPayload for ExecutionAttemptsExhausted {
    const KIND: &'static str = "ExecutionAttemptsExhausted";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

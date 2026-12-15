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

/// The worker returned an error it does not classify. Recoverable: whoever
/// scheduled the task decides about a retry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TaskInternalError {
    pub message: String,
}

impl TaskErrorPayload for TaskInternalError {
    const KIND: &'static str = "InternalError";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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

/// No worker for the task's kind is enabled on the node. Not recoverable.
/// The task controller records it when it rejects such a task at admission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct UnsupportedTaskKind {
    /// The task's kind, as its spec names it
    pub task_kind: String,
}

impl TaskErrorPayload for UnsupportedTaskKind {
    const KIND: &'static str = "UnsupportedTaskKind";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

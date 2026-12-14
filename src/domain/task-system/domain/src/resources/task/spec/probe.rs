// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};
use setty::types::DurationString;

use crate::{KamuTaskSpec, TaskSpecCommon, TaskSpecCommonInput};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Test kind: waits and finishes with the requested outcome
pub type TaskSpecProbe = KamuTaskSpec<TaskSpecCommon, ProbeParams>;

pub type TaskSpecInputProbe = KamuTaskSpec<TaskSpecCommonInput, ProbeParams>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProbeParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<DurationString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<ProbeOutcome>,
    /// For `Failed`: whether the failure is marked recoverable
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recoverable: Option<bool>,
    /// Concurrency key, for tests of one running task per key
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
}

impl ProbeParams {
    pub(crate) fn with_defaults(mut self) -> Self {
        self.outcome.get_or_insert(ProbeOutcome::Success);
        self.recoverable.get_or_insert(false);
        self
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::EnumIter)]
pub enum ProbeOutcome {
    Success,
    Failed,
    NoOp,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

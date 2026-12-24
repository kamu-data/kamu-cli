// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use setty::types::DurationString;

use crate::{KamuTaskSpec, TaskSpecCanonicalizationError, TaskSpecCommon, TaskSpecCommonInput};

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
    /// The longest `duration` a probe may wait. Longer values gain nothing in
    /// tests, and values near the limit of the duration format do not read
    /// back after they are written.
    pub const MAX_DURATION: Duration = Duration::from_hours(24);

    /// The longest `concurrencyKey`, in characters. The queue indexes the key,
    /// and an index entry has a size limit.
    pub const MAX_CONCURRENCY_KEY_CHARS: usize = 256;

    pub(crate) fn canonicalized(mut self) -> Result<Self, TaskSpecCanonicalizationError> {
        if self
            .duration
            .is_some_and(|duration| *duration > Self::MAX_DURATION)
        {
            return Err(TaskSpecCanonicalizationError::ProbeDurationTooLong {
                max: DurationString::new(Self::MAX_DURATION),
            });
        }
        if self
            .concurrency_key
            .as_ref()
            .is_some_and(|key| key.chars().count() > Self::MAX_CONCURRENCY_KEY_CHARS)
        {
            return Err(TaskSpecCanonicalizationError::ProbeConcurrencyKeyTooLong {
                max_chars: Self::MAX_CONCURRENCY_KEY_CHARS,
            });
        }
        self.outcome.get_or_insert(ProbeOutcome::Success);
        self.recoverable.get_or_insert(false);
        Ok(self)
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

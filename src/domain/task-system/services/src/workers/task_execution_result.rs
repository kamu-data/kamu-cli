// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How an execution ended, as the agent sees it. The kind is the `outcome`
/// label of the metrics
#[derive(strum::EnumDiscriminants)]
#[strum_discriminants(
    name(TaskExecutionResultKind),
    derive(strum::IntoStaticStr, strum::EnumIter),
    strum(serialize_all = "snake_case")
)]
pub(crate) enum TaskExecutionResult {
    /// The worker ended the claim
    Finished,
    Errored(InternalError),
    Panicked(String),
    ShutDown,
    /// Cut off before it ended, by a crash of the process or the end of the
    /// agent's run. The agent's next run finds its claim
    Abandoned,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use crate::TaskKind;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct TaskWorkersConfig {
    /// Executions a kind runs at once, unless `concurrency_by_kind` names it
    pub default_concurrency: NonZeroUsize,

    pub concurrency_by_kind: BTreeMap<TaskKind, NonZeroUsize>,

    /// Requeues allowed after an execution crashed or left its claim: the
    /// crash after the last one fails the task, and 0 fails it on its first
    pub max_reschedule_attempts: u32,

    /// For the tasks that the node creates, such as those of flows. Any other
    /// task runs as in `Enforce`
    pub execution_identity: TaskExecutionIdentityMode,
}

impl TaskWorkersConfig {
    pub const DEFAULT_MAX_RESCHEDULE_ATTEMPTS: u32 = 3;

    pub fn concurrency_of(&self, task_kind: &TaskKind) -> NonZeroUsize {
        self.concurrency_by_kind
            .get(task_kind)
            .copied()
            .unwrap_or(self.default_concurrency)
    }
}

impl Default for TaskWorkersConfig {
    fn default() -> Self {
        Self {
            default_concurrency: NonZeroUsize::MIN,
            concurrency_by_kind: BTreeMap::new(),
            max_reschedule_attempts: Self::DEFAULT_MAX_RESCHEDULE_ATTEMPTS,
            execution_identity: TaskExecutionIdentityMode::default(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the identity recorded for a task decides when a worker runs it
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, strum::EnumIter, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum TaskExecutionIdentityMode {
    /// The task runs as its identity, with that identity's permissions only
    #[default]
    Enforce,
    /// The task runs as the node, and what its identity would be denied is only
    /// reported
    LogOnly,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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
}

impl TaskWorkersConfig {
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
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

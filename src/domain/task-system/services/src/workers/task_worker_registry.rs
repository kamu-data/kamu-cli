// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::sync::Arc;

use dill::{Singleton, component, scope};
use kamu_task_system::{TaskKind, TaskWorkerDescriptor};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task kinds this node runs: one per registered worker, whether this
/// process hosts the workers' agents or not. Admission rejects any other kind
pub struct TaskWorkerRegistry {
    task_kinds: BTreeSet<TaskKind>,
}

#[component(pub)]
#[scope(Singleton)]
impl TaskWorkerRegistry {
    /// # Panics
    /// If two workers serve one kind: the catalog is misconfigured
    pub fn new(workers: Vec<Arc<dyn TaskWorkerDescriptor>>) -> Self {
        let mut task_kinds = BTreeSet::new();
        for worker in workers {
            let task_kind = worker.task_kind();
            assert!(
                task_kinds.insert(task_kind.clone()),
                "Two task workers serve the kind {task_kind}"
            );
        }
        Self { task_kinds }
    }

    pub fn serves(&self, task_kind: &TaskKind) -> bool {
        self.task_kinds.contains(task_kind)
    }

    pub fn task_kinds(&self) -> impl Iterator<Item = &TaskKind> {
        self.task_kinds.iter()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

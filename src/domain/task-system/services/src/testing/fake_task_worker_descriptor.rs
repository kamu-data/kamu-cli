// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::{TaskKind, TaskWorkerDescriptor};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Declares a kind as served, with no worker running it, so that tasks of the
/// kind are admitted into the queue
pub struct FakeTaskWorkerDescriptor {
    task_kind: TaskKind,
}

impl FakeTaskWorkerDescriptor {
    pub fn new(task_kind: &str) -> Self {
        Self {
            task_kind: TaskKind::try_new(task_kind).unwrap(),
        }
    }
}

impl TaskWorkerDescriptor for FakeTaskWorkerDescriptor {
    fn task_kind(&self) -> &TaskKind {
        &self.task_kind
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

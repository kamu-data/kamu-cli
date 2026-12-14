// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::{ConcurrencyKey, TaskKind, TaskPriority};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewTaskQueueEntry {
    pub task_id: odf::ResourceID,
    pub task_kind: TaskKind,
    /// `None`: claimable independently of every other entry
    pub concurrency_key: Option<ConcurrencyKey>,
    pub priority: TaskPriority,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

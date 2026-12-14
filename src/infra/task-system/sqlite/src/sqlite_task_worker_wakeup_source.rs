// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use kamu_task_system::{TaskKind, TaskWorkerWakeupSource, task_queue_wakeup_channel};
use kamu_wakeup_listener_sqlite::{SqlitePollingChannel, SqlitePollingHub};
use wakeup_listener::{HubWakeupListener, WakeupListener};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Polls the kind's change counter in `task_queue_wakeups`, which the
/// `task_queue` triggers bump
pub struct SqliteTaskWorkerWakeupSource {
    hub: Arc<SqlitePollingHub>,
}

#[dill::component(pub)]
#[dill::scope(dill::scopes::Agnostic)]
#[dill::interface(dyn TaskWorkerWakeupSource)]
impl SqliteTaskWorkerWakeupSource {
    pub fn new(hub: Arc<SqlitePollingHub>) -> Self {
        Self { hub }
    }

    /// The hub takes static queries, so each kind's is allocated once and
    /// kept: there are only a few kinds. A kind holds only ASCII letters and
    /// digits, so it is safe as a literal. The hub reads exactly one row, so
    /// the query wraps the lookup, which finds none before the kind's first
    /// enqueue
    fn polling_channel(task_kind: &TaskKind) -> SqlitePollingChannel {
        static CHANNELS: LazyLock<Mutex<HashMap<TaskKind, SqlitePollingChannel>>> =
            LazyLock::new(Default::default);

        *CHANNELS
            .lock()
            .unwrap()
            .entry(task_kind.clone())
            .or_insert_with(|| SqlitePollingChannel {
                name: task_queue_wakeup_channel(task_kind),
                max_id_query: String::leak(format!(
                    "SELECT (SELECT change_id FROM task_queue_wakeups WHERE task_kind = \
                     '{task_kind}')"
                )),
            })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl TaskWorkerWakeupSource for SqliteTaskWorkerWakeupSource {
    fn new_wakeup_listener(
        &self,
        task_kind: &TaskKind,
        agent_name: &'static str,
    ) -> Box<dyn WakeupListener> {
        Box::new(HubWakeupListener::new(
            self.hub.clone(),
            Self::polling_channel(task_kind),
            agent_name,
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

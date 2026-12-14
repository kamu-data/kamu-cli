// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use wakeup_listener::WakeupListener;

use crate::TaskKind;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Signals the worker agents of a task kind that an entry of their kind may
/// have become claimable: one was enqueued or requeued, or a deletion made it
/// the head of its concurrency key
pub trait TaskWorkerWakeupSource: Send + Sync {
    /// The agent's own listener handle, kept for its lifetime: a shared one
    /// would lose wakeups. Its heartbeat is labelled with the agent's name
    fn new_wakeup_listener(
        &self,
        task_kind: &TaskKind,
        agent_name: &'static str,
    ) -> Box<dyn WakeupListener>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The channel of a kind's wakeups, `task_queue_<kind>`, as the Postgres
/// migration's triggers name it. Hubs take static channel names, so each is
/// allocated once and kept: there are only a few kinds
pub fn task_queue_wakeup_channel(task_kind: &TaskKind) -> &'static str {
    static CHANNELS: LazyLock<Mutex<HashMap<TaskKind, &'static str>>> =
        LazyLock::new(Default::default);

    CHANNELS
        .lock()
        .unwrap()
        .entry(task_kind.clone())
        .or_insert_with(|| String::leak(format!("task_queue_{task_kind}")))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

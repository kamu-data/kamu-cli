// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::*;
use kamu_task_system::{TaskKind, TaskWorkerWakeupSource, task_queue_wakeup_channel};
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use wakeup_listener::{HubWakeupListener, WakeupListener};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Listens on the kind's channel, which `InMemoryTaskQueueRepository` signals
pub struct InMemoryTaskWorkerWakeupSource {
    hub: Arc<InMemoryWakeupHub>,
}

#[component(pub)]
#[interface(dyn TaskWorkerWakeupSource)]
#[scope(Agnostic)]
impl InMemoryTaskWorkerWakeupSource {
    pub fn new(hub: Arc<InMemoryWakeupHub>) -> Self {
        Self { hub }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl TaskWorkerWakeupSource for InMemoryTaskWorkerWakeupSource {
    fn new_wakeup_listener(
        &self,
        task_kind: &TaskKind,
        agent_name: &'static str,
    ) -> Box<dyn WakeupListener> {
        Box::new(HubWakeupListener::new(
            self.hub.clone(),
            task_queue_wakeup_channel(task_kind),
            agent_name,
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

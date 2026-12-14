// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu_task_system::{TaskKind, TaskWorkerWakeupSource, task_queue_wakeup_channel};
use kamu_wakeup_listener_postgres::PostgresNotificationHub;
use wakeup_listener::{HubWakeupListener, WakeupListener};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Listens on the kind's channel, which the `task_queue` triggers notify
pub struct PostgresTaskWorkerWakeupSource {
    hub: Arc<PostgresNotificationHub>,
}

#[dill::component(pub)]
#[dill::scope(dill::scopes::Agnostic)]
#[dill::interface(dyn TaskWorkerWakeupSource)]
impl PostgresTaskWorkerWakeupSource {
    pub fn new(hub: Arc<PostgresNotificationHub>) -> Self {
        Self { hub }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl TaskWorkerWakeupSource for PostgresTaskWorkerWakeupSource {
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

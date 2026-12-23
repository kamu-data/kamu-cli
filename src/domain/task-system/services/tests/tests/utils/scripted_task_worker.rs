// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use background_agent_host::CancellationToken;
use internal_error::InternalError;
use kamu_task_system_services::{
    OnCancellation,
    TaskExecution,
    TaskExecutionEnd,
    TaskExecutionError,
    TaskWorker,
};
use tokio::sync::oneshot;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The kind a scripted worker runs
pub trait ScriptedTaskKind: Send + Sync + 'static {
    const KIND: &'static str;
    const AGENT_NAME: &'static str;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ProbeKind;

impl ScriptedTaskKind for ProbeKind {
    const KIND: &'static str = "Probe";
    const AGENT_NAME: &'static str = "test.TaskWorker.Probe";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The kind of [`FakeDatasetTaskKind`](kamu_task_system_services::testing::FakeDatasetTaskKind)
pub struct FakeDatasetKind;

impl ScriptedTaskKind for FakeDatasetKind {
    const KIND: &'static str = "FakeDataset";
    const AGENT_NAME: &'static str = "test.TaskWorker.FakeDataset";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs each execution until the test sends it a [`WorkerCommand`], or until
/// a shutdown, unless the script makes it ignore one
pub struct ScriptedTaskWorker<K: ScriptedTaskKind> {
    script: Arc<WorkerScript>,
    _kind: PhantomData<fn() -> K>,
}

#[dill::component(pub)]
impl<K: ScriptedTaskKind> ScriptedTaskWorker<K> {
    pub fn new(script: Arc<WorkerScript>) -> Self {
        Self {
            script,
            _kind: PhantomData,
        }
    }
}

#[async_trait::async_trait]
impl<K: ScriptedTaskKind> TaskWorker for ScriptedTaskWorker<K> {
    const KIND: &'static str = K::KIND;
    const AGENT_NAME: &'static str = K::AGENT_NAME;

    async fn execute(
        &self,
        execution: &mut TaskExecution,
        shutdown: CancellationToken,
    ) -> Result<TaskExecutionEnd, TaskExecutionError> {
        let task_id = *execution.id();
        let (command_tx, command_rx) = oneshot::channel();
        let _running = self.script.start(task_id, command_tx);
        self.script.wait_while_held(task_id);

        let command = if self.script.ignores_shutdown(task_id) {
            command_rx.await.unwrap()
        } else {
            tokio::select! {
                command = command_rx => command.unwrap(),
                () = shutdown.cancelled() => return Ok(TaskExecutionEnd::ShutDown),
            }
        };

        match command {
            WorkerCommand::Finish => {
                let outcome = odf::metadata::tasks::TaskOutcome::NoOp(
                    odf::metadata::tasks::TaskOutcomeNoOp {},
                );
                execution.finish(outcome, OnCancellation::Finish).await?;
                Ok(TaskExecutionEnd::Finished)
            }
            WorkerCommand::Fail => Err(InternalError::new("scripted failure").into()),
            WorkerCommand::Panic => panic!("scripted panic"),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerCommand {
    Finish,
    Fail,
    Panic,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the scripted workers did, and the commands their executions wait for
#[derive(Default)]
pub struct WorkerScript {
    commands: Mutex<HashMap<odf::ResourceID, oneshot::Sender<WorkerCommand>>>,
    ignoring_shutdown: Mutex<HashSet<odf::ResourceID>>,
    held: Mutex<HashMap<odf::ResourceID, mpsc::Receiver<()>>>,
    releases: Mutex<HashMap<odf::ResourceID, mpsc::Sender<()>>>,
    started: Mutex<Vec<odf::ResourceID>>,
    running: AtomicUsize,
    max_running: AtomicUsize,
}

impl WorkerScript {
    pub fn ignore_shutdown(&self, task_id: odf::ResourceID) {
        self.ignoring_shutdown.lock().unwrap().insert(task_id);
    }

    /// The task's next execution blocks its thread as it starts, so that an
    /// abort cannot end it, until [`Self::release`]. Needs a multi-threaded
    /// runtime
    pub fn hold(&self, task_id: odf::ResourceID) {
        let (release_tx, release_rx) = mpsc::channel();
        self.held.lock().unwrap().insert(task_id, release_rx);
        self.releases.lock().unwrap().insert(task_id, release_tx);
    }

    pub fn release(&self, task_id: odf::ResourceID) {
        let release_tx = self.releases.lock().unwrap().remove(&task_id).unwrap();
        release_tx.send(()).unwrap();
    }

    /// Executions started so far, in order, one per attempt
    pub fn started(&self) -> Vec<odf::ResourceID> {
        self.started.lock().unwrap().clone()
    }

    pub fn running(&self) -> usize {
        self.running.load(Ordering::SeqCst)
    }

    pub fn max_running(&self) -> usize {
        self.max_running.load(Ordering::SeqCst)
    }

    /// Sends the command to the running execution of the task
    pub fn command(&self, task_id: odf::ResourceID, command: WorkerCommand) {
        let command_tx = self
            .commands
            .lock()
            .unwrap()
            .remove(&task_id)
            .unwrap_or_else(|| panic!("task {task_id} is not running"));
        command_tx.send(command).unwrap();
    }

    fn wait_while_held(&self, task_id: odf::ResourceID) {
        let held = self.held.lock().unwrap().remove(&task_id);
        if let Some(release_rx) = held {
            tokio::task::block_in_place(|| release_rx.recv().unwrap());
        }
    }

    fn ignores_shutdown(&self, task_id: odf::ResourceID) -> bool {
        self.ignoring_shutdown.lock().unwrap().contains(&task_id)
    }

    fn start(
        self: &Arc<Self>,
        task_id: odf::ResourceID,
        command_tx: oneshot::Sender<WorkerCommand>,
    ) -> RunningExecution {
        self.commands.lock().unwrap().insert(task_id, command_tx);
        self.started.lock().unwrap().push(task_id);
        let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_running.fetch_max(running, Ordering::SeqCst);
        RunningExecution {
            script: self.clone(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Counts an execution as running until it ends, aborted or not
struct RunningExecution {
    script: Arc<WorkerScript>,
}

impl Drop for RunningExecution {
    fn drop(&mut self) {
        self.script.running.fetch_sub(1, Ordering::SeqCst);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

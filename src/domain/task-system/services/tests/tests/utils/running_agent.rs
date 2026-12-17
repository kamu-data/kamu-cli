// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use background_agent_host::CancellationToken;
use internal_error::InternalError;
use tokio::task::JoinHandle;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An agent, or the agent host, running in a task of its own
pub struct RunningAgent {
    shutdown: CancellationToken,
    task: JoinHandle<Result<(), InternalError>>,
}

impl RunningAgent {
    pub fn spawn<F, Fut>(run: F) -> Self
    where
        F: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = Result<(), InternalError>> + Send + 'static,
    {
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(run(shutdown.clone()));
        Self { shutdown, task }
    }

    /// Shuts the agent down and waits for its result
    pub async fn stop(self) -> Result<(), InternalError> {
        self.request_stop();
        self.task.await.unwrap()
    }

    /// Starts a shutdown without waiting for it
    pub fn request_stop(&self) {
        self.shutdown.cancel();
    }

    /// Waits for the agent to end on its own
    pub async fn join(self) -> Result<(), InternalError> {
        tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("the agent did not end")
            .unwrap()
    }

    /// Drops the run in the middle, as the agent host does after the
    /// shutdown bound
    pub async fn abort(self) {
        self.task.abort();
        assert!(self.task.await.unwrap_err().is_cancelled());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

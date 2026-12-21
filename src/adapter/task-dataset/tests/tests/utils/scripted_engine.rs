// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::TimeDelta;
use kamu_core::engine::*;
use kamu_core::*;
use kamu_datasets::ResolvedDatasetsMap;
use tokio::sync::Notify;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the engine does: sets the watermark to the time of the request, or
/// hangs until it is stopped or let go on
#[derive(Default)]
pub struct EngineScript {
    hang: Mutex<bool>,
    operation_ids: Mutex<Vec<String>>,
    running: Mutex<usize>,
    started: Notify,
    released: Notify,
    stopped_reproducing: Mutex<bool>,
}

impl EngineScript {
    pub fn hang(&self, hang: bool) {
        *self.hang.lock().unwrap() = hang;
    }

    /// Lets the engine run that hangs go on
    pub fn release(&self) {
        self.released.notify_one();
    }

    /// From now on the engine gives other results for the same requests
    pub fn stop_reproducing(&self) {
        *self.stopped_reproducing.lock().unwrap() = true;
    }

    pub fn operation_ids(&self) -> Vec<String> {
        self.operation_ids.lock().unwrap().clone()
    }

    pub fn running(&self) -> usize {
        *self.running.lock().unwrap()
    }

    pub async fn wait_running(&self) {
        tokio::time::timeout(Duration::from_secs(5), async {
            // An earlier run may have left its signal
            while self.running() == 0 {
                self.started.notified().await;
            }
        })
        .await
        .expect("The engine did not start");
    }
}

#[dill::component]
#[dill::interface(dyn EngineProvisioner)]
pub struct ScriptedEngineProvisioner {
    script: Arc<EngineScript>,
}

#[async_trait::async_trait]
impl EngineProvisioner for ScriptedEngineProvisioner {
    async fn provision_engine(
        &self,
        _engine_id: &str,
        _maybe_listener: Option<Arc<dyn EngineProvisioningListener>>,
    ) -> Result<Arc<dyn Engine>, EngineProvisioningError> {
        Ok(Arc::new(ScriptedEngine {
            script: self.script.clone(),
        }))
    }
}

struct ScriptedEngine {
    script: Arc<EngineScript>,
}

#[async_trait::async_trait]
impl Engine for ScriptedEngine {
    async fn execute_raw_query(
        &self,
        _request: RawQueryRequestExt,
    ) -> Result<RawQueryResponseExt, EngineError> {
        unimplemented!()
    }

    async fn execute_transform(
        &self,
        request: TransformRequestExt,
        operation_id: &str,
        _datasets_map: &ResolvedDatasetsMap,
    ) -> Result<TransformResponseExt, EngineError> {
        self.script
            .operation_ids
            .lock()
            .unwrap()
            .push(operation_id.to_string());
        let _running = RunningEngine::start(&self.script);
        let hang = *self.script.hang.lock().unwrap();
        if hang {
            self.script.released.notified().await;
        }
        let new_watermark = if *self.script.stopped_reproducing.lock().unwrap() {
            request.system_time + TimeDelta::seconds(1)
        } else {
            request.system_time
        };
        Ok(TransformResponseExt {
            new_offset_interval: None,
            new_watermark: Some(new_watermark),
            output_schema: None,
            new_checkpoint: None,
            new_data: None,
            run_dir: None,
        })
    }
}

/// Counts an engine run until it ends or is dropped
struct RunningEngine<'a> {
    script: &'a EngineScript,
}

impl<'a> RunningEngine<'a> {
    fn start(script: &'a EngineScript) -> Self {
        *script.running.lock().unwrap() += 1;
        script.started.notify_one();
        Self { script }
    }
}

impl Drop for RunningEngine<'_> {
    fn drop(&mut self) {
        *self.script.running.lock().unwrap() -= 1;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

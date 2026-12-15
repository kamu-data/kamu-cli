// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Display;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kamu::domain::*;
use strum::EnumCount as _;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct PushIngestProgress {
    dataset_handle: odf::DatasetHandle,
    tenancy_config: TenancyConfig,
    multi_progress: Arc<indicatif::MultiProgress>,
    state: Mutex<PushIngestProgressState>,
}

struct PushIngestProgressState {
    stage: PushIngestStage,
    curr_progress: indicatif::ProgressBar,
}

impl PushIngestProgress {
    pub fn new(
        dataset_handle: &odf::DatasetHandle,
        tenancy_config: TenancyConfig,
        multi_progress: Arc<indicatif::MultiProgress>,
    ) -> Self {
        Self {
            state: Mutex::new(PushIngestProgressState {
                stage: PushIngestStage::Read,
                curr_progress: multi_progress.add(Self::new_spinner(&Self::spinner_message(
                    dataset_handle,
                    tenancy_config,
                    0,
                    "Reading data",
                ))),
            }),
            dataset_handle: dataset_handle.clone(),
            tenancy_config,
            multi_progress,
        }
    }

    fn new_spinner(msg: &str) -> indicatif::ProgressBar {
        let pb = indicatif::ProgressBar::hidden();
        let style = indicatif::ProgressStyle::default_spinner()
            .template("{spinner:.cyan} {msg}")
            .unwrap();
        pb.set_style(style);
        pb.set_message(msg.to_owned());
        pb.enable_steady_tick(Duration::from_millis(100));
        pb
    }

    fn spinner_message<T: Display>(
        dataset_handle: &odf::DatasetHandle,
        tenancy_config: TenancyConfig,
        step: u32,
        msg: T,
    ) -> String {
        let step_str = format!("[{}/{}]", step + 1, PushIngestStage::COUNT);
        let dataset = format!("({})", tenancy_config.display_alias(dataset_handle));
        format!(
            "{} {} {}",
            console::style(step_str).bold().dim(),
            msg,
            console::style(dataset).dim(),
        )
    }

    fn message_for_stage(&self, stage: PushIngestStage) -> String {
        let msg = match stage {
            PushIngestStage::Read => "Reading data",
            PushIngestStage::Preprocess => "Preprocessing data",
            PushIngestStage::Commit => "Committing data",
        };
        Self::spinner_message(&self.dataset_handle, self.tenancy_config, stage as u32, msg)
    }
}

impl PushIngestListener for PushIngestProgress {
    fn on_stage_progress(&self, stage: PushIngestStage, _n: u64, _out_of: TotalSteps) {
        let mut state = self.state.lock().unwrap();
        state.stage = stage;

        if state.curr_progress.is_finished() {
            state.curr_progress.finish();
            state.curr_progress = self
                .multi_progress
                .add(Self::new_spinner(&self.message_for_stage(stage)));
        } else {
            state
                .curr_progress
                .set_message(self.message_for_stage(stage));
        }
    }

    fn success(&self, result: &PushIngestResult) {
        let state = self.state.lock().unwrap();

        match result {
            PushIngestResult::UpToDate => {
                state
                    .curr_progress
                    .finish_with_message(Self::spinner_message(
                        &self.dataset_handle,
                        self.tenancy_config,
                        PushIngestStage::Commit as u32,
                        console::style("Dataset is up-to-date".to_owned()).yellow(),
                    ));
            }
            PushIngestResult::Updated { new_head, .. } => {
                state
                    .curr_progress
                    .finish_with_message(Self::spinner_message(
                        &self.dataset_handle,
                        self.tenancy_config,
                        PushIngestStage::Commit as u32,
                        console::style(format!(
                            "Committed new block {}",
                            new_head.as_multibase().short()
                        ))
                        .green(),
                    ));
            }
        }
    }

    fn error(&self, _error: &PushIngestDataError) {
        let state = self.state.lock().unwrap();
        state
            .curr_progress
            .finish_with_message(Self::spinner_message(
                &self.dataset_handle,
                self.tenancy_config,
                state.stage as u32,
                console::style("Failed to update root dataset").red(),
            ));
    }

    fn get_pull_image_listener(self: Arc<Self>) -> Option<Arc<dyn PullImageListener>> {
        Some(self)
    }

    fn get_engine_provisioning_listener(
        self: Arc<Self>,
    ) -> Option<Arc<dyn EngineProvisioningListener>> {
        Some(self)
    }
}

impl EngineProvisioningListener for PushIngestProgress {
    fn begin(&self, engine_id: &str) {
        let state = self.state.lock().unwrap();

        // This currently happens during the Read stage
        state.curr_progress.set_message(Self::spinner_message(
            &self.dataset_handle,
            self.tenancy_config,
            PushIngestStage::Read as u32,
            format!("Waiting for engine {engine_id}"),
        ));
    }

    fn success(&self) {
        self.on_stage_progress(PushIngestStage::Read, 0, TotalSteps::Exact(0));
    }

    fn get_pull_image_listener(self: Arc<Self>) -> Option<Arc<dyn PullImageListener>> {
        Some(self)
    }
}

impl PullImageListener for PushIngestProgress {
    fn begin(&self, image: &str) {
        let state = self.state.lock().unwrap();

        // This currently happens during the Read stage
        state.curr_progress.set_message(Self::spinner_message(
            &self.dataset_handle,
            self.tenancy_config,
            PushIngestStage::Read as u32,
            format!("Pulling image {image}"),
        ));
    }

    fn success(&self) {
        // Careful not to deadlock
        let stage = {
            let state = self.state.lock().unwrap();
            state.curr_progress.finish();
            state.stage
        };
        self.on_stage_progress(stage, 0, TotalSteps::Exact(0));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

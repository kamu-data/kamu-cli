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

use chrono::{DateTime, Utc};
use kamu::domain::*;
use strum::EnumCount as _;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum ProgressStyle {
    Spinner,
    Bar,
}

pub(crate) struct PrettyIngestProgress {
    dataset_handle: odf::DatasetHandle,
    tenancy_config: TenancyConfig,
    multi_progress: Arc<indicatif::MultiProgress>,
    fetch_uncacheable: bool,
    state: Mutex<PrettyIngestProgressState>,
}

struct PrettyIngestProgressState {
    stage: PollingIngestStage,
    curr_progress: indicatif::ProgressBar,
    curr_progress_style: ProgressStyle,
}

impl PrettyIngestProgress {
    pub fn new(
        dataset_handle: &odf::DatasetHandle,
        tenancy_config: TenancyConfig,
        multi_progress: Arc<indicatif::MultiProgress>,
        fetch_uncacheable: bool,
    ) -> Self {
        Self {
            dataset_handle: dataset_handle.clone(),
            tenancy_config,
            state: Mutex::new(PrettyIngestProgressState {
                stage: PollingIngestStage::CheckCache,
                curr_progress_style: ProgressStyle::Spinner,
                curr_progress: multi_progress.add(Self::new_spinner(&Self::spinner_message(
                    dataset_handle,
                    tenancy_config,
                    0,
                    "Checking for updates",
                ))),
            }),
            multi_progress,
            fetch_uncacheable,
        }
    }

    fn new_progress_bar(prefix: &str, pos: u64, len: u64) -> indicatif::ProgressBar {
        let pb = indicatif::ProgressBar::hidden();
        let style = indicatif::ProgressStyle::default_bar()
            .template(
                "{spinner:.cyan} Downloading {prefix:.white.bold}:\n  [{elapsed_precise}] \
                 [{wide_bar:.cyan/blue}] {bytes}/{total_bytes} ({bytes_per_sec}, {eta})",
            )
            .unwrap()
            .progress_chars("#>-");
        pb.set_style(style);
        pb.set_prefix(prefix.to_owned());
        pb.set_length(len);
        pb.set_position(pos);
        pb.enable_steady_tick(Duration::from_millis(100));
        pb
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
        let step_str = format!("[{}/{}]", step + 1, PollingIngestStage::COUNT);
        let dataset = format!("({})", tenancy_config.display_alias(dataset_handle));
        format!(
            "{} {} {}",
            console::style(step_str).bold().dim(),
            msg,
            console::style(dataset).dim(),
        )
    }

    fn style_for_stage(&self, stage: PollingIngestStage) -> ProgressStyle {
        match stage {
            PollingIngestStage::Fetch => ProgressStyle::Bar,
            PollingIngestStage::CheckCache
            | PollingIngestStage::Prepare
            | PollingIngestStage::Read
            | PollingIngestStage::Preprocess
            | PollingIngestStage::Commit => ProgressStyle::Spinner,
        }
    }

    fn message_for_stage(&self, stage: PollingIngestStage) -> String {
        let msg = match stage {
            PollingIngestStage::CheckCache => "Checking for updates",
            PollingIngestStage::Fetch => "Downloading data",
            PollingIngestStage::Prepare => "Preparing data",
            PollingIngestStage::Read => "Reading data",
            PollingIngestStage::Preprocess => "Preprocessing data",
            PollingIngestStage::Commit => "Committing data",
        };
        Self::spinner_message(&self.dataset_handle, self.tenancy_config, stage as u32, msg)
    }

    fn finish_failed(&self) {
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
}

impl PollingIngestListener for PrettyIngestProgress {
    fn on_cache_hit(&self, created_at: &DateTime<Utc>) {
        let mut state = self.state.lock().unwrap();

        state
            .curr_progress
            .finish_with_message(Self::spinner_message(
                &self.dataset_handle,
                self.tenancy_config,
                PollingIngestStage::Fetch as u32,
                console::style(format!(
                    "Using cached data from {} (use kamu system gc to clear cache)",
                    chrono_humanize::HumanTime::from(*created_at - Utc::now())
                ))
                .yellow(),
            ));
        state.curr_progress = self.multi_progress.add(Self::new_spinner(""));
    }

    fn on_stage_progress(&self, stage: PollingIngestStage, n: u64, out_of: TotalSteps) {
        let mut state = self.state.lock().unwrap();
        state.stage = stage;

        if state.curr_progress.is_finished()
            || state.curr_progress_style != self.style_for_stage(stage)
        {
            state.curr_progress.finish();
            state.curr_progress_style = self.style_for_stage(stage);
            state.curr_progress = match state.curr_progress_style {
                ProgressStyle::Spinner => self
                    .multi_progress
                    .add(Self::new_spinner(&self.message_for_stage(stage))),
                ProgressStyle::Bar => self.multi_progress.add(Self::new_progress_bar(
                    &self
                        .tenancy_config
                        .display_alias(&self.dataset_handle)
                        .to_string(),
                    n,
                    match out_of {
                        TotalSteps::Unknown => n,
                        TotalSteps::Exact(t) => t,
                    },
                )),
            }
        } else {
            state
                .curr_progress
                .set_message(self.message_for_stage(stage));
            if state.curr_progress_style == ProgressStyle::Bar {
                state.curr_progress.set_position(n);
                state.curr_progress.set_length(match out_of {
                    TotalSteps::Unknown => n,
                    TotalSteps::Exact(t) => t,
                });
            }
        }
    }

    fn no_polling_source(&self) {
        let state = self.state.lock().unwrap();

        state
            .curr_progress
            .finish_with_message(Self::spinner_message(
                &self.dataset_handle,
                self.tenancy_config,
                PollingIngestStage::Commit as u32,
                console::style("Dataset does not specify a polling source".to_owned()).yellow(),
            ));
    }

    fn success(&self, result: &PollingIngestResult) {
        let mut state = self.state.lock().unwrap();

        match result {
            PollingIngestResult::UpToDate { uncacheable } => {
                state
                    .curr_progress
                    .finish_with_message(Self::spinner_message(
                        &self.dataset_handle,
                        self.tenancy_config,
                        PollingIngestStage::Commit as u32,
                        if *uncacheable && !self.fetch_uncacheable {
                            console::style(
                                "Dataset is uncacheable (use --fetch-uncacheable to update)"
                                    .to_owned(),
                            )
                            .yellow()
                        } else {
                            console::style("Dataset is up-to-date".to_owned()).yellow()
                        },
                    ));
            }
            PollingIngestResult::Updated {
                new_head,
                uncacheable,
                ..
            } => {
                if *uncacheable {
                    state
                        .curr_progress
                        .finish_with_message(Self::spinner_message(
                            &self.dataset_handle,
                            self.tenancy_config,
                            PollingIngestStage::Commit as u32,
                            console::style("Data source is uncacheable").yellow(),
                        ));
                    state.curr_progress = self.multi_progress.add(Self::new_spinner(""));
                }
                state
                    .curr_progress
                    .finish_with_message(Self::spinner_message(
                        &self.dataset_handle,
                        self.tenancy_config,
                        PollingIngestStage::Commit as u32,
                        console::style(format!(
                            "Committed new block {}",
                            new_head.as_multibase().short()
                        ))
                        .green(),
                    ));
            }
        }
    }

    fn error(&self, _error: &PullError) {
        self.finish_failed();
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

impl EngineProvisioningListener for PrettyIngestProgress {
    fn begin(&self, engine_id: &str) {
        let state = self.state.lock().unwrap();

        // This currently happens during the Read stage
        state.curr_progress.set_message(Self::spinner_message(
            &self.dataset_handle,
            self.tenancy_config,
            PollingIngestStage::Read as u32,
            format!("Waiting for engine {engine_id}"),
        ));
    }

    fn success(&self) {
        self.on_stage_progress(PollingIngestStage::Read, 0, TotalSteps::Exact(0));
    }

    fn get_pull_image_listener(self: Arc<Self>) -> Option<Arc<dyn PullImageListener>> {
        Some(self)
    }
}

impl PullImageListener for PrettyIngestProgress {
    fn begin(&self, image: &str) {
        let state = self.state.lock().unwrap();

        // This currently happens during the Read stage
        state.curr_progress.set_message(Self::spinner_message(
            &self.dataset_handle,
            self.tenancy_config,
            PollingIngestStage::Read as u32,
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

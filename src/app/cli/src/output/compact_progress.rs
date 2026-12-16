// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kamu::domain::{
    CompactionError,
    CompactionListener,
    CompactionMultiListener,
    CompactionPhase,
    CompactionResult,
    TenancyConfig,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone)]
pub struct CompactionMultiProgress {
    pub multi_progress: Arc<indicatif::MultiProgress>,
    pub finished: Arc<AtomicBool>,
    pub tenancy_config: TenancyConfig,
}

impl CompactionMultiProgress {
    pub fn new(tenancy_config: TenancyConfig) -> Self {
        Self {
            multi_progress: Arc::new(indicatif::MultiProgress::new()),
            finished: Arc::new(AtomicBool::new(false)),
            tenancy_config,
        }
    }

    pub fn draw(&self) {
        loop {
            if self.finished.load(Ordering::SeqCst) {
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    pub fn finish(&self) {
        self.finished.store(true, Ordering::SeqCst);
    }
}

impl CompactionMultiListener for CompactionMultiProgress {
    fn begin_compact(
        &self,
        dataset_handle: &odf::DatasetHandle,
    ) -> Option<Arc<dyn CompactionListener>> {
        Some(Arc::new(CompactionProgress::new(
            dataset_handle,
            self.tenancy_config,
            &self.multi_progress,
        )))
    }
}

pub struct CompactionProgress {
    dataset_handle: odf::DatasetHandle,
    tenancy_config: TenancyConfig,
    curr_progress: indicatif::ProgressBar,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl CompactionProgress {
    pub fn new(
        dataset_handle: &odf::DatasetHandle,
        tenancy_config: TenancyConfig,
        multi_progress: &Arc<indicatif::MultiProgress>,
    ) -> Self {
        Self {
            dataset_handle: dataset_handle.clone(),
            tenancy_config,
            curr_progress: multi_progress.add(Self::new_spinner("Initializing")),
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

    fn spinner_message<T: std::fmt::Display>(&self, msg: T) -> String {
        format!(
            "{} {}",
            msg,
            console::style(self.tenancy_config.display_alias(&self.dataset_handle)).dim(),
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl CompactionListener for CompactionProgress {
    fn begin(&self) {
        self.curr_progress
            .set_message(self.spinner_message("Compacting dataset"));
    }

    fn success(&self, res: &CompactionResult) {
        match res {
            CompactionResult::NothingToDo => {
                self.curr_progress.finish_with_message(
                    self.spinner_message(console::style("Dataset was left intact").green()),
                );
            }
            CompactionResult::Success {
                old_head: _,
                new_head: _,
                old_num_blocks,
                new_num_blocks,
            } => {
                self.curr_progress.finish_with_message(
                    self.spinner_message(
                        console::style(format!(
                            "Dataset compacted successfully ({old_num_blocks} -> {new_num_blocks} \
                             blocks)"
                        ))
                        .green(),
                    ),
                );
            }
        }
    }

    fn error(&self, _err: &CompactionError) {
        self.curr_progress.finish_with_message(
            self.spinner_message(console::style("Failed to compact dataset").red()),
        );
    }

    fn begin_phase(&self, phase: CompactionPhase) {
        let message = match phase {
            CompactionPhase::GatherChainInfo => "Gathering chain information",
            CompactionPhase::MergeDataslices => "Merging dataslices",
            CompactionPhase::CommitNewBlocks => "Committing new blocks",
        };
        self.curr_progress
            .set_message(self.spinner_message(message));
    }

    fn end_phase(&self, _phase: CompactionPhase) {}
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

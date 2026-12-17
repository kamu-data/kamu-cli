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

use console::style;
use kamu::domain::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Which way a dataset travels between the workspace and a repository
#[derive(Debug, Clone, Copy)]
pub(crate) enum SyncDirection {
    Pull,
    Push,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct PrettySyncProgress {
    direction: SyncDirection,
    /// Source and destination
    route: String,
    multi_progress: Arc<indicatif::MultiProgress>,
    state: Mutex<PrettySyncProgressState>,
}

impl PrettySyncProgress {
    const COUNT_TEMPLATE: &str = "{pos}/{len} ({eta})";
    const BYTES_TEMPLATE: &str = "{bytes}/{total_bytes} ({bytes_per_sec}, {eta})";

    pub fn new(
        direction: SyncDirection,
        local_ref: &odf::DatasetRef,
        remote_ref: &odf::DatasetRefRemote,
        multi_progress: Arc<indicatif::MultiProgress>,
    ) -> Self {
        let route = match direction {
            SyncDirection::Pull => format!("({remote_ref} > {local_ref})"),
            SyncDirection::Push => format!("({local_ref} > {remote_ref})"),
        };
        Self {
            state: Mutex::new(PrettySyncProgressState {
                stage: SyncStage::CommitBlocks,
                progress: multi_progress.add(Self::new_spinner(direction, &route)),
            }),
            direction,
            route,
            multi_progress,
        }
    }

    fn new_spinner(direction: SyncDirection, route: &str) -> indicatif::ProgressBar {
        let spinner = indicatif::ProgressBar::hidden();
        let style = indicatif::ProgressStyle::default_spinner()
            .template("{spinner:.cyan} {msg} {prefix:.dim}")
            .unwrap();
        spinner.set_style(style);
        spinner.set_prefix(route.to_owned());
        spinner.set_message(match direction {
            SyncDirection::Pull => "Syncing remote dataset",
            SyncDirection::Push => "Syncing dataset to repository",
        });
        spinner.enable_steady_tick(Duration::from_millis(100));
        spinner
    }

    fn new_bar(&self, stage: SyncStage, stats: &SyncStats) -> indicatif::ProgressBar {
        let (title, counter) = match (stage, self.direction) {
            (SyncStage::ReadMetadata, SyncDirection::Pull)
            | (SyncStage::CommitBlocks, SyncDirection::Push) => {
                ("Syncing metadata", Self::COUNT_TEMPLATE)
            }
            (SyncStage::ReadMetadata, SyncDirection::Push) => {
                ("Analyzing metadata", Self::COUNT_TEMPLATE)
            }
            (SyncStage::TransferData, SyncDirection::Pull | SyncDirection::Push) => {
                ("Syncing data & checkpoints", Self::BYTES_TEMPLATE)
            }
            (SyncStage::CommitBlocks, SyncDirection::Pull) => {
                ("Committing blocks", Self::COUNT_TEMPLATE)
            }
        };

        let bar = indicatif::ProgressBar::hidden();
        let style = indicatif::ProgressStyle::default_bar()
            .template(&format!(
                "{{spinner:.cyan}} {title} {{prefix:.dim}}:\n  [{{elapsed_precise}}] \
                 [{{wide_bar:.cyan/blue}}] {counter}"
            ))
            .unwrap()
            .progress_chars("#>-");
        bar.set_style(style);
        bar.set_prefix(self.route.clone());
        self.update_bar(&bar, stage, stats);
        bar.enable_steady_tick(Duration::from_millis(100));
        bar
    }

    fn update_bar(&self, bar: &indicatif::ProgressBar, stage: SyncStage, stats: &SyncStats) {
        let (length, position) = match (stage, self.direction) {
            (SyncStage::ReadMetadata, SyncDirection::Pull | SyncDirection::Push) => (
                stats.src_estimated.metadata_blocks_read,
                stats.src.metadata_blocks_read,
            ),
            (SyncStage::TransferData, SyncDirection::Pull) => {
                (stats.src_estimated.bytes_read, stats.src.bytes_read)
            }
            (SyncStage::TransferData, SyncDirection::Push) => {
                (stats.dst_estimated.bytes_written, stats.dst.bytes_written)
            }
            (SyncStage::CommitBlocks, SyncDirection::Pull | SyncDirection::Push) => (
                stats.dst_estimated.metadata_blocks_written,
                stats.dst.metadata_blocks_written,
            ),
        };
        bar.set_length(length);
        bar.set_position(position);
    }

    fn finish(&self, message: String) {
        let mut state = self.state.lock().unwrap();
        state.progress = self
            .multi_progress
            .add(Self::new_spinner(self.direction, &self.route));
        state.progress.finish_with_message(message);
    }
}

impl SyncListener for PrettySyncProgress {
    fn on_status(&self, stage: SyncStage, stats: &SyncStats) {
        let mut state = self.state.lock().unwrap();

        if state.stage == stage {
            self.update_bar(&state.progress, stage, stats);
        } else {
            state.stage = stage;
            state.progress = self.multi_progress.add(self.new_bar(stage, stats));
        }
    }

    fn success(&self, result: &SyncResult) {
        let (up_to_date, updated) = match self.direction {
            SyncDirection::Pull => ("Dataset is up-to-date", "Updated to"),
            SyncDirection::Push => ("Repository is up-to-date", "Updated repository to"),
        };
        let message = match result {
            SyncResult::UpToDate => style(up_to_date.to_owned()).yellow(),
            SyncResult::Updated {
                new_head,
                num_blocks,
                ..
            } => style(format!(
                "{updated} {} ({num_blocks} block(s))",
                new_head.as_multibase().short(),
            ))
            .green(),
        };
        self.finish(message.to_string());
    }

    fn error(&self, _error: &SyncError) {
        let message = match self.direction {
            SyncDirection::Pull => "Failed to sync remote dataset",
            SyncDirection::Push => "Failed to sync dataset to repository",
        };
        self.finish(style(message).red().to_string());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct PrettySyncProgressState {
    stage: SyncStage,
    progress: indicatif::ProgressBar,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

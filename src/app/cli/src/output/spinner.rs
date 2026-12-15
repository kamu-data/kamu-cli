// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Display;
use std::time::Duration;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The look of the spinners that show the progress of work on a dataset
pub(crate) struct Spinner;

impl Spinner {
    /// Hidden until it is added to an `indicatif::MultiProgress`
    pub fn start(msg: &str) -> indicatif::ProgressBar {
        let pb = indicatif::ProgressBar::hidden();
        let style = indicatif::ProgressStyle::default_spinner()
            .template("{spinner:.cyan} {msg}")
            .unwrap();
        pb.set_style(style);
        pb.set_message(msg.to_owned());
        pb.enable_steady_tick(Duration::from_millis(100));
        pb
    }

    /// `[step/out_of] msg (dataset)`
    pub fn step_message(
        step: impl Display,
        out_of: impl Display,
        msg: impl Display,
        dataset: impl Display,
    ) -> String {
        format!(
            "{} {} {}",
            console::style(format!("[{step}/{out_of}]")).bold().dim(),
            msg,
            console::style(format!("({dataset})")).dim(),
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_cli_puppet::RunningCommand;

use super::ResourceCtx;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reads the rows `kamu list --watch` prints as JSON, one per change
pub struct WatchReader {
    command: RunningCommand,
}

impl WatchReader {
    /// `args` follow `kamu list`
    pub fn start(ctx: &ResourceCtx, args: &[&str]) -> Self {
        let args = ["list"].iter().chain(args).chain(&["--watch"]);
        Self {
            command: ctx.kamu().spawn(args),
        }
    }

    pub async fn next_row(&mut self) -> serde_json::Value {
        self.command.next_json().await
    }

    /// The dataset the task of the next row works on
    pub async fn next_target(&mut self) -> serde_json::Value {
        self.next_row().await["Target"].clone()
    }

    /// Skips rows until the expected one
    pub async fn wait_row(
        &mut self,
        is_expected: impl Fn(&serde_json::Value) -> bool,
    ) -> serde_json::Value {
        loop {
            let row = self.next_row().await;
            if is_expected(&row) {
                return row;
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

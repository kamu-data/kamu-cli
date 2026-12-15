// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader, Lines};
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::timeout;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A command whose output is read while it runs, killed when dropped
pub struct RunningCommand {
    child: Child,
    stdout: Lines<BufReader<ChildStdout>>,
}

impl RunningCommand {
    const TIMEOUT: Duration = Duration::from_mins(1);

    pub(crate) fn spawn(mut command: Command) -> Self {
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        Self { child, stdout }
    }

    /// The next line of the output, `None` once the command has closed it
    pub async fn next_line(&mut self) -> Option<String> {
        timeout(Self::TIMEOUT, self.stdout.next_line())
            .await
            .expect("the command prints nothing more")
            .unwrap()
    }

    /// The next line of the output, which must come, as JSON
    #[cfg(feature = "extensions")]
    pub async fn next_json(&mut self) -> serde_json::Value {
        let line = self.next_line().await.expect("the command has ended");
        serde_json::from_str(&line).unwrap()
    }

    /// Waits for the command to end, which it must do by itself
    pub async fn wait(mut self) -> ExitStatus {
        timeout(Self::TIMEOUT, self.child.wait())
            .await
            .expect("the command does not end")
            .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

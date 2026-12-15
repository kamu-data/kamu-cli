// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::PathBuf;
use std::{fmt, io};

use internal_error::InternalError;
use kamu::domain::engine::normalize_logs;
use thiserror::Error;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub(crate) enum DiagnosticCheckError {
    #[error(transparent)]
    Failed(#[from] CommandExecError),

    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

impl From<io::Error> for DiagnosticCheckError {
    fn from(e: io::Error) -> Self {
        Self::Failed(CommandExecError::new(
            vec![],
            "Unable to perform io operation".to_string(),
            e.to_string(),
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub(crate) struct CommandExecError {
    pub message: String,
    pub error_log: String,
    pub log_files: Vec<PathBuf>,
}

impl CommandExecError {
    pub fn new(log_files: Vec<PathBuf>, message: String, error_log: String) -> Self {
        Self {
            log_files: normalize_logs(log_files),
            message,
            error_log,
        }
    }
}

impl fmt::Display for CommandExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} \n {}", self.message, self.error_log)?;

        if !self.log_files.is_empty() {
            writeln!(f, ", see log files for details:")?;
            for path in &self.log_files {
                writeln!(f, "- {}", path.display())?;
            }
        }
        writeln!(f, "Make sure to follow kamu installation instructions to correctly configure \
            docker or podman:
            https://docs.kamu.dev/cli/get-started/installation/")?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

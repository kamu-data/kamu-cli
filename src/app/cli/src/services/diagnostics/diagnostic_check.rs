// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::{Path, PathBuf};

use super::DiagnosticCheckError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub(crate) trait DiagnosticCheck {
    fn name(&self) -> String;

    async fn run(&self) -> Result<(), DiagnosticCheckError>;

    fn stderr_file_path(&self, run_info_dir: &Path) -> PathBuf;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use database_common::transaction;
use futures::TryStreamExt;
use internal_error::ResultIntoInternal;
use kamu::domain::{TenancyConfig, VerificationOptions, VerifyJob};
use kamu_datasets::DatasetRegistry;

use super::{DiagnosticCheck, DiagnosticCheckError};
use crate::VerificationMultiProgress;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct CheckWorkspaceConsistent {
    pub catalog: dill::Catalog,
    pub verify_job: Arc<dyn VerifyJob>,
    pub tenancy_config: TenancyConfig,
}

#[async_trait::async_trait]
impl DiagnosticCheck for CheckWorkspaceConsistent {
    fn name(&self) -> String {
        "workspace consistent".to_string()
    }

    fn stderr_file_path(&self, _: &Path) -> PathBuf {
        unimplemented!()
    }

    async fn run(&self) -> Result<(), DiagnosticCheckError> {
        let progress = Arc::new(VerificationMultiProgress::new(self.tenancy_config));

        let progress_cloned = progress.clone();
        let draw_thread = thread::spawn(move || {
            progress_cloned.draw();
        });

        let dataset_handles: Vec<_> = transaction!(|dataset_registry: Arc<dyn DatasetRegistry>| {
            dataset_registry.all_dataset_handles().try_collect().await?
        });

        let results = self
            .verify_job
            .run_whole_chains(
                dataset_handles,
                &VerificationOptions {
                    check_integrity: true,
                    check_logical_hashes: false,
                    replay_transformations: false,
                },
                Some(progress.as_ref()),
            )
            .await;

        for result in results {
            // TODO: This will currently not show which dataset validation failed for
            result.outcome.int_err()?;
        }

        progress.finish();
        draw_thread.join().unwrap();

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::ResultIntoInternal;
use kamu_resources::ResourcePhase;
use kamu_resources_facade::ResourceFacade;

use super::{
    DeleteResourceTarget,
    DeleteResourcesSummary,
    DeletionNotCompletedError,
    DeletionsInProgress,
};
use crate::output::{DeleteResourcesPrinter, OutputConfig};
use crate::{CLIError, PostCommandAction};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reports the phase each resource reached once its controllers had the chance
/// to clean up
pub(crate) struct ReportDeletionPhases {
    pub(crate) deletions: Vec<(DeleteResourceTarget, ResourcePhase)>,
    pub(crate) summary: DeleteResourcesSummary,
    pub(crate) output_config: Arc<OutputConfig>,
    /// Fail if a resource is still being deleted. Nothing is left to wait for:
    /// no controller runs in a local workspace once the command ends
    pub(crate) wait: bool,
}

#[async_trait::async_trait]
impl PostCommandAction for ReportDeletionPhases {
    async fn run(self: Box<Self>, catalog: dill::Catalog) -> Result<(), CLIError> {
        let resource_facade = catalog.get_one::<dyn ResourceFacade>().int_err()?;

        let mut deletions = self.deletions;
        match DeletionsInProgress::read_phases(resource_facade.as_ref(), &deletions).await {
            Ok(phases) => {
                for ((_, phase), read_phase) in deletions.iter_mut().zip(phases) {
                    // The command has just read the resource, so one not found
                    // now was purged
                    *phase = read_phase.unwrap_or(ResourcePhase::Deleted);
                }
            }
            Err(err) => {
                tracing::warn!(error = ?err, "Failed to read deleted resources again");
            }
        }

        let mut summary = self.summary;
        for (target, phase) in &deletions {
            let phase = *phase;
            summary.record_success(phase);
            DeleteResourcesPrinter::print_success(target, phase, self.output_config.as_ref());
            // Controllers had their chance to clean up, so a resource still
            // being deleted waits for its cleanup to be retried
            if phase == ResourcePhase::Deleting {
                DeleteResourcesPrinter::print_retry_hint(self.output_config.as_ref());
            }
        }
        DeleteResourcesPrinter::print_summary(&summary, false);

        if self.wait {
            let in_progress = deletions
                .iter()
                .filter(|(_, phase)| *phase == ResourcePhase::Deleting)
                .map(|(target, _)| target);
            if let Some(resources) = DeleteResourceTarget::join_display_names(in_progress) {
                return Err(CLIError::failure(
                    DeletionNotCompletedError::InLocalWorkspace { resources },
                ));
            }
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

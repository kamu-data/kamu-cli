// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::mem::take;
use std::ops::ControlFlow;
use std::sync::Arc;

use kamu_resources::{ResourcePhase, ResourceVisibility};
use kamu_resources_facade::{
    BatchResourceError,
    ResourceFacade,
    ResourceLookupProblem,
    SpecViewOpts,
};

use super::DeleteResourceTarget;
use crate::output::{DeleteResourcesPrinter, OutputConfig};
use crate::{CLIError, Watched, WatchedReadError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The deletions a server has not completed yet. Done when none is left
pub(crate) struct DeletionsInProgress {
    pub(crate) resource_facade: Arc<dyn ResourceFacade>,
    pub(crate) output_config: Arc<OutputConfig>,
    pub(crate) deletions: Vec<(DeleteResourceTarget, ResourcePhase)>,
    /// Those the server no longer finds, which does not tell whether their
    /// deletion completed
    pub(crate) unconfirmed: Vec<DeleteResourceTarget>,
}

impl DeletionsInProgress {
    /// Reads the phases the resources are in now, `None` for one its ID no longer
    /// finds: it was purged, or the caller may not read it any more. One that cannot
    /// be read for another reason keeps its phase.
    pub(crate) async fn read_phases(
        resource_facade: &dyn ResourceFacade,
        deletions: &[(DeleteResourceTarget, ResourcePhase)],
    ) -> Result<Vec<Option<ResourcePhase>>, BatchResourceError> {
        let resource_refs = deletions
            .iter()
            .map(|(target, _)| target.resource_ref())
            .collect();
        let response = resource_facade
            .get(
                resource_refs,
                SpecViewOpts::ENCRYPTED,
                ResourceVisibility::Active,
            )
            .await?;

        let mut phases = deletions
            .iter()
            .map(|(_, phase)| Some(*phase))
            .collect::<Vec<_>>();
        for success in response.successes {
            phases[success.request_index] = Some(success.item.status.phase);
        }
        for problem in response.problems {
            match problem.error {
                ResourceLookupProblem::IDNotFound(_) => phases[problem.request_index] = None,
                // The last phase stays until the resource can be read again
                ResourceLookupProblem::NameNotFound(_)
                | ResourceLookupProblem::SchemaMismatch(_)
                | ResourceLookupProblem::NameMismatch(_)
                | ResourceLookupProblem::EmptyRef
                | ResourceLookupProblem::UntypedName
                | ResourceLookupProblem::DeletedNotRevealed(_)
                | ResourceLookupProblem::Access(_) => {}
            }
        }
        Ok(phases)
    }

    /// Prints the completed deletions and drops them
    pub(crate) fn report_completed(&mut self) {
        self.deletions.retain(|(target, phase)| {
            let in_progress = *phase == ResourcePhase::Deleting;
            if !in_progress {
                DeleteResourcesPrinter::print_success(target, *phase, self.output_config.as_ref());
            }
            in_progress
        });
    }
}

#[async_trait::async_trait]
impl Watched for DeletionsInProgress {
    type Reading = Vec<Option<ResourcePhase>>;

    async fn read(&mut self) -> Result<Self::Reading, WatchedReadError> {
        Ok(Self::read_phases(self.resource_facade.as_ref(), &self.deletions).await?)
    }

    fn observe(&mut self, phases: Self::Reading) -> Result<ControlFlow<()>, CLIError> {
        for ((target, _), read_phase) in take(&mut self.deletions).into_iter().zip(phases) {
            match read_phase {
                Some(phase) => self.deletions.push((target, phase)),
                // Nothing in the caller's own account is hidden from them, so
                // it was purged
                None if target.is_in_own_account() => {
                    self.deletions.push((target, ResourcePhase::Deleted));
                }
                None => {
                    DeleteResourcesPrinter::print_unconfirmed(&target);
                    self.unconfirmed.push(target);
                }
            }
        }
        self.report_completed();

        Ok(if self.deletions.is_empty() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

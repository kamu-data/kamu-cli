// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu_resources::ResourcePhase;
use kamu_resources_facade::ResourceFacade;
use setty::types::DurationString;

use super::{
    DeleteResourceTarget,
    DeleteResourcesSummary,
    DeletionNotCompletedError,
    DeletionsInProgress,
};
use crate::output::{DeleteResourcesPrinter, OutputConfig};
use crate::{CLIError, PollingWatch, PostCommandAction};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Waits until a server has deleted the resources. Runs after the command, so
/// that no transaction on the workspace stays open meanwhile
pub(crate) struct WaitForRemoteDeletions {
    pub(crate) resource_facade: Arc<dyn ResourceFacade>,
    pub(crate) deletions: Vec<(DeleteResourceTarget, ResourcePhase)>,
    pub(crate) summary: DeleteResourcesSummary,
    pub(crate) output_config: Arc<OutputConfig>,
    pub(crate) timeout: DurationString,
}

#[async_trait::async_trait]
impl PostCommandAction for WaitForRemoteDeletions {
    fn needs_transaction(&self) -> bool {
        false
    }

    async fn run(self: Box<Self>, _catalog: dill::Catalog) -> Result<(), CLIError> {
        let requested_count = self.deletions.len();
        let mut watched = DeletionsInProgress {
            resource_facade: self.resource_facade,
            output_config: self.output_config,
            deletions: self.deletions,
            unconfirmed: Vec::new(),
        };

        let watch = PollingWatch::with_timeout(self.timeout.into());
        watched.report_completed();
        for (target, phase) in &watched.deletions {
            DeleteResourcesPrinter::print_success(target, *phase, watched.output_config.as_ref());
        }
        if !watched.deletions.is_empty() {
            watch.run(&mut watched).await?;
        }

        let in_progress = watched.deletions;
        let unconfirmed = watched.unconfirmed;
        let mut summary = self.summary;
        for _ in in_progress.len() + unconfirmed.len()..requested_count {
            summary.record_success(ResourcePhase::Deleted);
        }
        for (_, phase) in &in_progress {
            summary.record_success(*phase);
        }
        for _ in &unconfirmed {
            summary.record_unconfirmed();
        }
        DeleteResourcesPrinter::print_summary(&summary, false);

        // Each unconfirmed one was reported when it was no longer found
        if let Some(resources) =
            DeleteResourceTarget::join_display_names(in_progress.iter().map(|(target, _)| target))
        {
            return Err(CLIError::failure(DeletionNotCompletedError::TimedOut {
                resources,
                timeout: self.timeout,
            }));
        }
        if let Some(resources) = DeleteResourceTarget::join_display_names(&unconfirmed) {
            return Err(CLIError::failure(DeletionNotCompletedError::Unconfirmed {
                resources,
            }));
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use kamu_resources::{ResourceID, ResourceIDNotFoundError, ResourceSelectorName};
    use kamu_resources_facade::{BatchResourceProblem, BatchResourceResponse, MockResourceFacade};
    use uuid::Uuid;

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn test_resource_no_longer_found_is_deleted_only_in_own_account() {
        use RemoteDeletionsHarness as H;

        let in_own_account = H::target(None);
        assert_matches!(
            H::finding_nothing()
                .wait(vec![in_own_account.clone()])
                .await,
            Ok(())
        );

        let in_any_account = H::target(Some("alice"));
        let err = H::finding_nothing()
            .wait(vec![in_own_account, in_any_account])
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Cannot confirm that the deletion completed: VariableSet/vars."),
            "{err}"
        );
    }

    /// Deletions in progress on a server
    struct RemoteDeletionsHarness {
        resource_facade: MockResourceFacade,
    }

    impl RemoteDeletionsHarness {
        /// The server finds none of the resources any more
        fn finding_nothing() -> Self {
            let mut resource_facade = MockResourceFacade::new();
            resource_facade
                .expect_get()
                .once()
                .returning(|resource_refs, _, _| {
                    Ok(BatchResourceResponse {
                        successes: Vec::new(),
                        problems: resource_refs
                            .into_iter()
                            .enumerate()
                            .map(|(request_index, resource_ref)| BatchResourceProblem {
                                request_index,
                                error: ResourceIDNotFoundError(resource_ref.id.unwrap()).into(),
                            })
                            .collect(),
                    })
                });
            Self { resource_facade }
        }

        fn target(account_to_confirm: Option<&str>) -> DeleteResourceTarget {
            DeleteResourceTarget {
                canonical_selector: ResourceSelectorName::new_unchecked_static("VariableSet"),
                schema: odf::metadata::config::VariableSet::type_uri().clone(),
                id: ResourceID::new(Uuid::new_v4()),
                name: "vars".to_owned(),
                account_to_confirm: account_to_confirm.map(ToOwned::to_owned),
            }
        }

        async fn wait(self, targets: Vec<DeleteResourceTarget>) -> Result<(), CLIError> {
            let wait = WaitForRemoteDeletions {
                resource_facade: Arc::new(self.resource_facade),
                deletions: targets
                    .into_iter()
                    .map(|target| (target, ResourcePhase::Deleting))
                    .collect(),
                summary: DeleteResourcesSummary::default(),
                output_config: Arc::new(OutputConfig::default()),
                timeout: "1m".parse().unwrap(),
            };
            Box::new(wait)
                .run(dill::CatalogBuilder::new().build())
                .await
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::sync::Arc;

use internal_error::{BoxedError, InternalError};
use kamu_resources::{
    ResourceLabelFilterInput,
    ResourcePhase,
    ResourceRef,
    ResourceVisibility,
    TypeUri,
};
use kamu_resources_facade::{
    BatchResourceError,
    BatchResourceResponse,
    ResourceDeletion,
    ResourceFacade,
    ResourceLookupProblem,
};
use setty::types::DurationString;

use crate::output::{DeleteResourcesPrinter, OutputConfig};
use crate::resource_context::{ResolvedResourceContext, ResourceContextReporter};
use crate::resources::{
    DeleteResourceTarget,
    DeleteResourcesSummary,
    ReportDeletionPhases,
    ResourceSelectionResolutionOptions,
    ResourceSelectionResolutionService,
    ResourceSelectionSyntax,
    WaitForRemoteDeletions,
};
use crate::{BatchError, CLIError, Command, Interact, PostCommandActions};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct DeleteResourcesCommand {
    resource_facade: Arc<dyn ResourceFacade>,
    resource_selection_resolution_service: Arc<dyn ResourceSelectionResolutionService>,
    resource_context_reporter: Arc<ResourceContextReporter>,
    interact: Arc<Interact>,
    output_config: Arc<OutputConfig>,
    post_command_actions: Arc<PostCommandActions>,

    resolved_context: ResolvedResourceContext,
    syntax: ResourceSelectionSyntax,
    label_filter: Option<ResourceLabelFilterInput>,
    force: bool,
    ignore_not_found: bool,
    dry_run: bool,
    wait_timeout: Option<DurationString>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl DeleteResourcesCommand {
    pub fn new(
        resource_facade: Arc<dyn ResourceFacade>,
        resource_selection_resolution_service: Arc<dyn ResourceSelectionResolutionService>,
        resource_context_reporter: Arc<ResourceContextReporter>,
        interact: Arc<Interact>,
        output_config: Arc<OutputConfig>,
        post_command_actions: Arc<PostCommandActions>,
        resolved_context: ResolvedResourceContext,
        syntax: ResourceSelectionSyntax,
        label_filter: Option<ResourceLabelFilterInput>,
        force: bool,
        ignore_not_found: bool,
        dry_run: bool,
        wait_timeout: Option<DurationString>,
    ) -> Self {
        Self {
            resource_facade,
            resource_selection_resolution_service,
            resource_context_reporter,
            interact,
            output_config,
            post_command_actions,
            resolved_context,
            syntax,
            label_filter,
            force,
            ignore_not_found,
            dry_run,
            wait_timeout,
        }
    }

    async fn prepare_targets(&self) -> Result<PreparedDeleteTargets, CLIError> {
        // Resolve once up front so dry-run, confirmation, and delete execution all
        // operate on the same canonical target set.
        let resolved = self
            .resource_selection_resolution_service
            .resolve(
                self.syntax.clone(),
                self.resource_facade.as_ref(),
                &ResourceSelectionResolutionOptions {
                    ignore_not_found: self.ignore_not_found,
                    max_expanded_results: None,
                    label_filter: self.label_filter.clone(),
                    owner: None,
                    visibility: ResourceVisibility::Active,
                    // Deleting a resource being deleted again reports where
                    // its deletion stands
                    id_visibility: ResourceVisibility::IncludeDeleting,
                },
            )
            .await?;

        Ok(PreparedDeleteTargets {
            targets: resolved
                .targets
                .into_iter()
                .map(DeleteResourceTarget::from_resource_target)
                .collect(),
            ignored_selectors: resolved
                .ignored_selectors
                .into_iter()
                .map(|selector| selector.selector_input)
                .collect(),
        })
    }

    pub(crate) async fn validate_and_prepare(&self) -> Result<PreparedDeleteTargets, CLIError> {
        self.validate_args().await?;
        self.prepare_targets().await
    }

    pub(crate) async fn run_prepared(
        &self,
        prepared: PreparedDeleteTargets,
    ) -> Result<(), CLIError> {
        if !self.output_config.quiet {
            self.resource_context_reporter.report_usage(
                if self.dry_run {
                    "Previewing resource deletion in context"
                } else {
                    "Deleting resources from context"
                },
                &self.resolved_context,
            );
        }

        let PreparedDeleteTargets {
            targets,
            ignored_selectors,
        } = prepared;

        let mut summary = DeleteResourcesSummary::default();
        let mut errors = Vec::new();

        for ignored_selector in ignored_selectors {
            summary.record_ignored();
            DeleteResourcesPrinter::print_ignored(
                &ignored_selector,
                self.dry_run,
                self.output_config.as_ref(),
            );
        }

        if targets.is_empty() {
            if summary.total_items == 0 {
                eprintln!(
                    "{}",
                    console::style("There are no matching resources to delete").yellow()
                );
            }
            DeleteResourcesPrinter::print_summary(&summary, self.dry_run);

            if errors.is_empty() {
                return Ok(());
            }

            return Err(BatchError {
                summary: DeleteResourcesPrinter::batch_failure_summary(errors.len(), self.dry_run),
                errors_with_context: errors,
            }
            .into());
        }

        if !self.dry_run {
            self.confirm_delete(&targets)?;
        }

        let deletions = self
            .execute_delete_phase(targets, &mut summary, &mut errors)
            .await;

        if errors.is_empty() && !deletions.is_empty() {
            if self.phases_known_after_command() {
                self.post_command_actions.add(ReportDeletionPhases {
                    deletions,
                    summary,
                    output_config: self.output_config.clone(),
                    wait: self.wait_timeout.is_some(),
                });
                return Ok(());
            }
            if let Some(timeout) = self.wait_timeout {
                self.post_command_actions.add(WaitForRemoteDeletions {
                    resource_facade: self.resource_facade.clone(),
                    deletions,
                    summary,
                    output_config: self.output_config.clone(),
                    timeout,
                });
                return Ok(());
            }
        }

        let rolled_back = !errors.is_empty() && self.errors_roll_back_deletions();
        for (target, phase) in &deletions {
            if rolled_back {
                summary.record_rolled_back();
                DeleteResourcesPrinter::print_rolled_back(target, self.output_config.as_ref());
            } else {
                summary.record_success(*phase);
                DeleteResourcesPrinter::print_success(target, *phase, self.output_config.as_ref());
            }
        }
        DeleteResourcesPrinter::print_summary(&summary, self.dry_run);

        if errors.is_empty() {
            Ok(())
        } else {
            Err(BatchError {
                summary: DeleteResourcesPrinter::batch_failure_summary(errors.len(), self.dry_run),
                errors_with_context: errors,
            }
            .into())
        }
    }

    /// A local workspace processes the messages of a command once its
    /// transaction has committed, so controllers clean up only then. A server
    /// reports the phase at the time of its response.
    fn phases_known_after_command(&self) -> bool {
        match self.resolved_context {
            ResolvedResourceContext::LocalWorkspace => true,
            ResolvedResourceContext::RemoteWorkspace { .. } => false,
        }
    }

    /// A local workspace runs the whole command in one transaction, which an
    /// error rolls back together with the deletions requested before it. A
    /// server commits each request on its own.
    fn errors_roll_back_deletions(&self) -> bool {
        match self.resolved_context {
            ResolvedResourceContext::LocalWorkspace => true,
            ResolvedResourceContext::RemoteWorkspace { .. } => false,
        }
    }

    fn confirm_delete(&self, targets: &[DeleteResourceTarget]) -> Result<(), CLIError> {
        if self.force {
            return Ok(());
        }

        let listed_resources = targets
            .iter()
            .map(|target| match &target.account_to_confirm {
                Some(account) => format!("  {} (account {account})", target.display_name()),
                None => format!("  {}", target.display_name()),
            })
            .collect::<Vec<_>>()
            .join("\n");

        self.interact.require_confirmation(format!(
            "{}\n{}\n{}",
            console::style("You are about to delete following resource(s):").yellow(),
            listed_resources,
            console::style("This operation is irreversible!").yellow(),
        ))
    }

    /// Returns the deleted targets with the phase each one reached
    async fn execute_delete_phase(
        &self,
        targets: Vec<DeleteResourceTarget>,
        summary: &mut DeleteResourcesSummary,
        errors: &mut Vec<(BoxedError, String)>,
    ) -> Vec<(DeleteResourceTarget, ResourcePhase)> {
        let mut deletions = Vec::new();

        if self.dry_run {
            for target in targets {
                summary.record_deleted();
                DeleteResourcesPrinter::print_dry_run_success(&target, self.output_config.as_ref());
            }
            return deletions;
        }

        // The facade batches by descriptor, so cross-type selections are split into one
        // `delete(...)` call per resolved schema.
        for (_schema, entries) in Self::group_targets_by_schema(targets) {
            match self
                .resource_facade
                .delete(Self::entry_resource_refs(&entries))
                .await
            {
                Ok(response) => {
                    self.handle_delete_result(
                        &entries,
                        response,
                        &mut deletions,
                        summary,
                        errors,
                        self.output_config.as_ref(),
                    );
                }
                Err(error) => {
                    Self::record_delete_batch_error(
                        &entries,
                        &error,
                        summary,
                        errors,
                        self.output_config.as_ref(),
                    );
                }
            }

            if !errors.is_empty() {
                break;
            }
        }

        deletions
    }

    /// Builds one ref per already-resolved target, naming the type by its
    /// resolved schema rather than by the selector the user typed.
    fn entry_resource_refs(entries: &[(usize, DeleteResourceTarget)]) -> Vec<ResourceRef> {
        entries
            .iter()
            .map(|(_, target)| target.resource_ref())
            .collect()
    }

    fn group_targets_by_schema(
        targets: Vec<DeleteResourceTarget>,
    ) -> BTreeMap<TypeUri, Vec<(usize, DeleteResourceTarget)>> {
        let mut groups = BTreeMap::new();

        for (index, target) in targets.into_iter().enumerate() {
            groups
                .entry(target.schema.clone())
                .or_insert_with(Vec::new)
                .push((index, target));
        }

        groups
    }

    fn handle_delete_result(
        &self,
        entries: &[(usize, DeleteResourceTarget)],
        response: BatchResourceResponse<ResourceDeletion, ResourceLookupProblem>,
        deletions: &mut Vec<(DeleteResourceTarget, ResourcePhase)>,
        summary: &mut DeleteResourcesSummary,
        errors: &mut Vec<(BoxedError, String)>,
        output_config: &OutputConfig,
    ) {
        // Batch responses preserve request indexes, so we can report results in terms
        // of the original resolved targets even though deletion happens per
        // descriptor group.
        for success in response.successes {
            let (_, target) = &entries[success.request_index];
            deletions.push((target.clone(), success.item.phase));
        }

        for problem in response.problems {
            let (_, target) = &entries[problem.request_index];
            let error = problem.error;

            if self.ignore_not_found
                && matches!(
                    &error,
                    ResourceLookupProblem::NameNotFound(_) | ResourceLookupProblem::IDNotFound(_)
                )
            {
                summary.record_ignored();
                DeleteResourcesPrinter::print_ignored(&target.display_name(), false, output_config);
                continue;
            }

            summary.record_failed();
            let message = error.to_string();
            DeleteResourcesPrinter::print_failed(&target.display_name(), &message, false);

            errors.push((
                BoxedError::from(error),
                format!("Failed to delete resource {}", target.display_name()),
            ));
        }
    }

    fn record_delete_batch_error(
        entries: &[(usize, DeleteResourceTarget)],
        error: &BatchResourceError,
        summary: &mut DeleteResourcesSummary,
        errors: &mut Vec<(BoxedError, String)>,
        _output_config: &OutputConfig,
    ) {
        // A transport- or facade-level batch failure applies to every item in the group
        // because the backend did not return per-item outcomes.
        let error_message = error.to_string();

        for (_, target) in entries {
            summary.record_failed();
            DeleteResourcesPrinter::print_failed(&target.display_name(), &error_message, false);

            errors.push((
                BoxedError::from(InternalError::new(error_message.clone())),
                format!("Failed to delete resource {}", target.display_name()),
            ));
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait(?Send)]
impl Command for DeleteResourcesCommand {
    async fn validate_args(&self) -> Result<(), CLIError> {
        Ok(())
    }

    async fn run(&self) -> Result<(), CLIError> {
        let prepared = self.prepare_targets().await?;
        self.run_prepared(prepared).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub(crate) struct PreparedDeleteTargets {
    targets: Vec<DeleteResourceTarget>,
    ignored_selectors: Vec<String>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

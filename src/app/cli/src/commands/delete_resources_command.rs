// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::mem::take;
use std::ops::ControlFlow;
use std::sync::Arc;

use internal_error::{BoxedError, InternalError, ResultIntoInternal};
use kamu_resources::{
    ResourceID,
    ResourceLabelFilterInput,
    ResourcePhase,
    ResourceRef,
    ResourceSelectorName,
    ResourceVisibility,
    TypeUri,
};
use kamu_resources_facade::{
    BatchResourceError,
    ResourceDeletion,
    ResourceFacade,
    ResourceLookupProblem,
    SpecViewOpts,
};
use setty::types::DurationString;

use super::{BatchError, CLIError, Command};
use crate::output::OutputConfig;
use crate::resource_context::{ResolvedResourceContext, ResourceContextReporter};
use crate::resources::{
    ResourceSelectionResolutionOptions,
    ResourceSelectionResolutionService,
    ResourceSelectionSyntax,
    ResourceTarget,
    is_resource_id,
};
use crate::{Interact, PollingWatch, PostCommandAction, PostCommandActions, Watched};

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

    pub(super) async fn validate_and_prepare(&self) -> Result<PreparedDeleteTargets, CLIError> {
        self.validate_args().await?;
        self.prepare_targets().await
    }

    pub(super) async fn run_prepared(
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
        response: kamu_resources_facade::BatchResourceResponse<
            ResourceDeletion,
            ResourceLookupProblem,
        >,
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
                Box::<dyn std::error::Error + Send + Sync>::from(error),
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
                Box::<dyn std::error::Error + Send + Sync>::from(InternalError::new(
                    error_message.clone(),
                )),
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

/// Reports the phase each resource reached once its controllers had the chance
/// to clean up
struct ReportDeletionPhases {
    deletions: Vec<(DeleteResourceTarget, ResourcePhase)>,
    summary: DeleteResourcesSummary,
    output_config: Arc<OutputConfig>,
    /// Fail if a resource is still being deleted. Nothing is left to wait for:
    /// no controller runs in a local workspace once the command ends
    wait: bool,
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

/// Waits until a server has deleted the resources. Runs after the command, so
/// that no transaction on the workspace stays open meanwhile
struct WaitForRemoteDeletions {
    resource_facade: Arc<dyn ResourceFacade>,
    deletions: Vec<(DeleteResourceTarget, ResourcePhase)>,
    summary: DeleteResourcesSummary,
    output_config: Arc<OutputConfig>,
    timeout: DurationString,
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

/// The deletions a server has not completed yet. Done when none is left
struct DeletionsInProgress {
    resource_facade: Arc<dyn ResourceFacade>,
    output_config: Arc<OutputConfig>,
    deletions: Vec<(DeleteResourceTarget, ResourcePhase)>,
    /// Those the server no longer finds, which does not tell whether their
    /// deletion completed
    unconfirmed: Vec<DeleteResourceTarget>,
}

impl DeletionsInProgress {
    /// Reads the phases the resources are in now, `None` for one its ID no longer
    /// finds: it was purged, or the caller may not read it any more. One that cannot
    /// be read for another reason keeps its phase.
    async fn read_phases(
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
    fn report_completed(&mut self) {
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

    async fn read(&mut self) -> Result<Self::Reading, CLIError> {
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

#[derive(Debug, thiserror::Error)]
enum DeletionNotCompletedError {
    #[error("Still being deleted after {timeout}: {resources}. The deletion goes on")]
    TimedOut {
        resources: String,
        timeout: DurationString,
    },

    #[error("Still being deleted: {resources}")]
    InLocalWorkspace { resources: String },

    #[error(
        "Cannot confirm that the deletion completed: {resources}. Either it did and the resource \
         was purged, or you can no longer read the resource"
    )]
    Unconfirmed { resources: String },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub(super) struct PreparedDeleteTargets {
    targets: Vec<DeleteResourceTarget>,
    ignored_selectors: Vec<String>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
struct DeleteResourceTarget {
    canonical_selector: ResourceSelectorName,
    schema: TypeUri,
    id: ResourceID,
    name: String,
    /// Set when the resource was named by ID, which finds it in any account
    account_to_confirm: Option<String>,
}

impl DeleteResourceTarget {
    fn from_resource_target(target: ResourceTarget) -> Self {
        let is_named_by_id = target
            .selector_input
            .rsplit('/')
            .next()
            .is_some_and(is_resource_id);
        Self {
            account_to_confirm: is_named_by_id.then(|| target.account.name.to_string()),
            canonical_selector: target.canonical_selector,
            schema: target.schema,
            id: target.id,
            name: target.name.to_string(),
        }
    }

    fn display_name(&self) -> String {
        format!("{}/{}", self.canonical_selector, self.name)
    }

    /// `None` if there are no targets
    fn join_display_names<'a>(targets: impl IntoIterator<Item = &'a Self>) -> Option<String> {
        let names = targets
            .into_iter()
            .map(Self::display_name)
            .collect::<Vec<_>>();
        (!names.is_empty()).then(|| names.join(", "))
    }

    /// `false` for a resource named by ID, which may be in any account
    fn is_in_own_account(&self) -> bool {
        self.account_to_confirm.is_none()
    }

    fn resource_ref(&self) -> ResourceRef {
        ResourceRef {
            account: None,
            r#type: Some(self.schema.clone().into()),
            id: Some(self.id),
            did: None,
            name: None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Default)]
struct DeleteResourcesSummary {
    total_items: usize,
    deleted: usize,
    deleting: usize,
    ignored: usize,
    failed: usize,
    rolled_back: usize,
    unconfirmed: usize,
}

impl DeleteResourcesSummary {
    fn record_deleted(&mut self) {
        self.total_items += 1;
        self.deleted += 1;
    }

    /// Controllers may still be cleaning up after the deletion was requested.
    fn record_success(&mut self, phase: ResourcePhase) {
        match phase {
            ResourcePhase::Deleting => {
                self.total_items += 1;
                self.deleting += 1;
            }
            ResourcePhase::Pending
            | ResourcePhase::Reconciling
            | ResourcePhase::Ready
            | ResourcePhase::Degraded
            | ResourcePhase::Failed
            | ResourcePhase::Deleted => self.record_deleted(),
        }
    }

    fn record_ignored(&mut self) {
        self.total_items += 1;
        self.ignored += 1;
    }

    fn record_failed(&mut self) {
        self.total_items += 1;
        self.failed += 1;
    }

    fn record_rolled_back(&mut self) {
        self.total_items += 1;
        self.rolled_back += 1;
    }

    fn record_unconfirmed(&mut self) {
        self.total_items += 1;
        self.unconfirmed += 1;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct DeleteResourcesPrinter;

impl DeleteResourcesPrinter {
    fn print_success(
        target: &DeleteResourceTarget,
        phase: ResourcePhase,
        output_config: &OutputConfig,
    ) {
        if output_config.quiet {
            return;
        }

        let label = match phase {
            ResourcePhase::Deleting => console::style("Deleting").yellow().bold(),
            ResourcePhase::Pending
            | ResourcePhase::Reconciling
            | ResourcePhase::Ready
            | ResourcePhase::Degraded
            | ResourcePhase::Failed
            | ResourcePhase::Deleted => console::style("Deleted").green().bold(),
        };

        eprintln!("{label}: {}", target.display_name());
    }

    fn print_retry_hint(output_config: &OutputConfig) {
        if output_config.quiet {
            return;
        }

        eprintln!(
            "  {} its cleanup has not finished; a later command retries it once its backoff ends",
            console::style("hint").yellow().bold(),
        );
    }

    fn print_rolled_back(target: &DeleteResourceTarget, output_config: &OutputConfig) {
        if output_config.quiet {
            return;
        }

        eprintln!(
            "{}: {}",
            console::style("Not deleted (rolled back)").yellow().bold(),
            target.display_name()
        );
    }

    fn print_unconfirmed(target: &DeleteResourceTarget) {
        eprintln!(
            "{}: {}",
            console::style("Not confirmed").yellow().bold(),
            target.display_name()
        );
    }

    fn print_dry_run_success(target: &DeleteResourceTarget, output_config: &OutputConfig) {
        if output_config.quiet {
            return;
        }

        eprintln!(
            "{}: {}",
            console::style("Deleted (dry-run)").cyan().bold(),
            target.display_name()
        );
    }

    fn print_ignored(selector: &str, dry_run: bool, output_config: &OutputConfig) {
        if output_config.quiet {
            return;
        }

        let label = if dry_run {
            "Ignored (dry-run)"
        } else {
            "Ignored"
        };

        eprintln!("{}: {}", console::style(label).yellow().bold(), selector);
    }

    fn print_failed(selector: &str, message: &str, dry_run: bool) {
        let label = if dry_run {
            "Failed (dry-run)"
        } else {
            "Failed"
        };

        eprintln!("{}: {selector}", console::style(label).red().bold());
        eprintln!("  {} {}", console::style("error").red().bold(), message);
    }

    fn print_summary(summary: &DeleteResourcesSummary, dry_run: bool) {
        let deleted_label = if dry_run {
            "deleted (dry-run)"
        } else {
            "deleted"
        };

        let deleting = if summary.deleting > 0 {
            format!(", {} deleting", summary.deleting)
        } else {
            String::new()
        };
        let rolled_back = if summary.rolled_back > 0 {
            format!(", {} rolled back", summary.rolled_back)
        } else {
            String::new()
        };

        let unconfirmed = if summary.unconfirmed > 0 {
            format!(", {} not confirmed", summary.unconfirmed)
        } else {
            String::new()
        };

        eprintln!(
            "{} {} item(s): {} {}{deleting}{unconfirmed}, {} ignored, {} failed{rolled_back}",
            console::style("Summary").bold(),
            summary.total_items,
            summary.deleted,
            deleted_label,
            summary.ignored,
            summary.failed,
        );
    }

    fn batch_failure_summary(error_count: usize, dry_run: bool) -> String {
        format!(
            "Failed to {} {} resource(s)",
            if dry_run {
                "preview deletion of"
            } else {
                "delete"
            },
            error_count
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use kamu_resources::ResourceIDNotFoundError;
    use kamu_resources_facade::{BatchResourceProblem, BatchResourceResponse, MockResourceFacade};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn test_resource_no_longer_found_is_deleted_only_in_own_account() {
        assert_matches!(wait_until_not_found(vec![target(None)]).await, Ok(()));

        let in_any_account = target(Some("alice"));
        let err = wait_until_not_found(vec![target(None), in_any_account])
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("Cannot confirm that the deletion completed: VariableSet/vars."),
            "{err}"
        );
    }

    fn target(account_to_confirm: Option<&str>) -> DeleteResourceTarget {
        DeleteResourceTarget {
            canonical_selector: ResourceSelectorName::new_unchecked_static("VariableSet"),
            schema: odf::metadata::config::VariableSet::type_uri().clone(),
            id: ResourceID::new(uuid::Uuid::new_v4()),
            name: "vars".to_owned(),
            account_to_confirm: account_to_confirm.map(ToOwned::to_owned),
        }
    }

    /// Waits for deletions in progress on a server that finds none of the
    /// resources any more
    async fn wait_until_not_found(targets: Vec<DeleteResourceTarget>) -> Result<(), CLIError> {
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

        let wait = WaitForRemoteDeletions {
            resource_facade: Arc::new(resource_facade),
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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

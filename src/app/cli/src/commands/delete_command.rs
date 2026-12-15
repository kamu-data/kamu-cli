// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu::domain::TenancyConfig;
use kamu_accounts::CurrentAccountSubject;
use kamu_datasets::{DatasetRegistry, DeleteDatasetUseCase};
use setty::types::DurationString;

use super::{CLIError, Command, DeleteDatasetsCommand, DeleteResourcesCommand};
use crate::cli_commands::validate_many_dataset_patterns_with_workspace;
use crate::output::OutputConfig;
use crate::resource_context::{ResourceContextReporter, ResourceContextResolver};
use crate::resources::{
    DeleteRequestResolver,
    DeleteRequestResolverParams,
    ResolvedDeleteRequest,
    ResourceFacadeFactory,
    ResourceLabelSelectorParser,
    ResourceSelectionResolutionService,
    ResourceSelectionSyntax,
    ResourceSelectionSyntaxService,
    ResourceTypeLookupService,
};
use crate::{
    ConfirmDeleteService,
    Interact,
    PostCommandActions,
    WorkspaceService,
    cli_value_parser as parsers,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn Command)]
pub struct DeleteCommand {
    tenancy_config: TenancyConfig,
    current_account_subject: Arc<CurrentAccountSubject>,
    workspace_service: Arc<WorkspaceService>,
    dataset_registry: Arc<dyn DatasetRegistry>,
    delete_dataset: Arc<dyn DeleteDatasetUseCase>,
    confirm_delete_service: Arc<ConfirmDeleteService>,
    resource_facade_factory: Arc<dyn ResourceFacadeFactory>,
    resource_type_lookup_service: Arc<dyn ResourceTypeLookupService>,
    resource_selection_syntax_service: Arc<dyn ResourceSelectionSyntaxService>,
    resource_selection_resolution_service: Arc<dyn ResourceSelectionResolutionService>,
    resource_context_resolver: Arc<ResourceContextResolver>,
    resource_context_reporter: Arc<ResourceContextReporter>,
    interact: Arc<Interact>,
    output_config: Arc<OutputConfig>,
    post_command_actions: Arc<PostCommandActions>,

    #[dill::component(explicit)]
    target: Option<String>,

    #[dill::component(explicit)]
    args: Vec<String>,

    #[dill::component(explicit)]
    explicit_context_name: Option<String>,

    #[dill::component(explicit)]
    all: bool,

    #[dill::component(explicit)]
    recursive: bool,

    #[dill::component(explicit)]
    force: bool,

    #[dill::component(explicit)]
    ignore_not_found: bool,

    #[dill::component(explicit)]
    dry_run: bool,

    /// How long to wait for resources to be deleted, if at all
    #[dill::component(explicit)]
    wait_timeout: Option<DurationString>,

    #[dill::component(explicit)]
    label_selectors: Vec<String>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl DeleteCommand {
    async fn resolved_request(&self) -> Result<ResolvedDeleteRequest, CLIError> {
        DeleteRequestResolver::new(
            self.resource_type_lookup_service.as_ref(),
            self.resource_selection_syntax_service.as_ref(),
            DeleteRequestResolverParams {
                target: self.target.as_deref(),
                args: &self.args,
                explicit_context_name: self.explicit_context_name.as_deref(),
                all: self.all,
            },
        )
        .resolve()
        .await
    }

    fn make_delete_datasets_command(
        &self,
        request: &ResolvedDeleteRequest,
    ) -> Result<DeleteDatasetsCommand, CLIError> {
        let dataset_args = match request {
            ResolvedDeleteRequest::Datasets { dataset_args }
            | ResolvedDeleteRequest::Mixed { dataset_args, .. } => dataset_args,
            ResolvedDeleteRequest::Resources { .. } => {
                unreachable!();
            }
        };

        self.make_delete_datasets_command_from_args(dataset_args)
    }

    fn make_delete_datasets_command_from_args(
        &self,
        dataset_args: &[String],
    ) -> Result<DeleteDatasetsCommand, CLIError> {
        let parsed_dataset_ref_patterns = dataset_args
            .iter()
            .map(|raw_pattern| {
                parsers::dataset_ref_pattern(raw_pattern).map_err(CLIError::usage_error)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let dataset_ref_patterns = validate_many_dataset_patterns_with_workspace(
            self.workspace_service.as_ref(),
            parsed_dataset_ref_patterns,
        )?;

        Ok(DeleteDatasetsCommand::new(
            self.tenancy_config,
            self.dataset_registry.clone(),
            self.delete_dataset.clone(),
            self.confirm_delete_service.clone(),
            self.current_account_subject.clone(),
            dataset_ref_patterns,
            self.all,
            self.recursive,
            self.force,
            self.ignore_not_found,
            self.dry_run,
        ))
    }

    fn resolve_delete_resources_command(
        &self,
        request: &ResolvedDeleteRequest,
    ) -> Result<DeleteResourcesCommand, CLIError> {
        let syntax = match request {
            ResolvedDeleteRequest::Resources { syntax }
            | ResolvedDeleteRequest::Mixed { syntax, .. } => syntax,
            ResolvedDeleteRequest::Datasets { .. } => {
                unreachable!();
            }
        };

        self.resolve_delete_resources_command_from_syntax(syntax.clone())
    }

    fn label_selector_unsupported_for_datasets_error() -> CLIError {
        CLIError::usage_error("Label selectors are not supported when deleting datasets")
    }

    fn resolve_delete_resources_command_from_syntax(
        &self,
        syntax: ResourceSelectionSyntax,
    ) -> Result<DeleteResourcesCommand, CLIError> {
        let resolved_context = self
            .resource_context_resolver
            .resolve(self.explicit_context_name.as_deref())?;

        let resource_facade = self
            .resource_facade_factory
            .get_resource_facade(self.explicit_context_name.as_deref())?;

        Ok(DeleteResourcesCommand::new(
            resource_facade,
            self.resource_selection_resolution_service.clone(),
            self.resource_context_reporter.clone(),
            self.interact.clone(),
            self.output_config.clone(),
            self.post_command_actions.clone(),
            resolved_context,
            syntax,
            ResourceLabelSelectorParser::parse(&self.label_selectors)?,
            self.force,
            self.ignore_not_found,
            self.dry_run,
            self.wait_timeout,
        ))
    }

    async fn run_mixed(
        &self,
        dataset_args: &[String],
        syntax: ResourceSelectionSyntax,
    ) -> Result<(), CLIError> {
        let delete_datasets_command = self.make_delete_datasets_command_from_args(dataset_args)?;
        let delete_resources_command = self.resolve_delete_resources_command_from_syntax(syntax)?;

        let prepared_datasets = delete_datasets_command.validate_and_prepare().await?;
        let prepared_resources = delete_resources_command.validate_and_prepare().await?;

        delete_datasets_command
            .run_prepared(prepared_datasets)
            .await?;
        delete_resources_command
            .run_prepared(prepared_resources)
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait(?Send)]
impl Command for DeleteCommand {
    async fn validate_args(&self) -> Result<(), CLIError> {
        let request = self.resolved_request().await?;

        match &request {
            ResolvedDeleteRequest::Datasets { .. } => {
                if self.explicit_context_name.is_some() {
                    return Err(CLIError::usage_error(
                        "--context is supported only when deleting resources",
                    ));
                }

                if !self.label_selectors.is_empty() {
                    return Err(Self::label_selector_unsupported_for_datasets_error());
                }

                if self.wait_timeout.is_some() {
                    return Err(CLIError::usage_error(
                        "--wait is supported only when deleting resources",
                    ));
                }

                self.make_delete_datasets_command(&request)?
                    .validate_args()
                    .await
            }

            ResolvedDeleteRequest::Resources { .. } => {
                if self.recursive {
                    return Err(CLIError::usage_error(
                        "--recursive is supported only when deleting datasets",
                    ));
                }
                self.resolve_delete_resources_command(&request)?
                    .validate_args()
                    .await
            }

            ResolvedDeleteRequest::Mixed { .. } => {
                if self.explicit_context_name.is_some() {
                    return Err(CLIError::usage_error(
                        "--context is supported only for pure resource deletion",
                    ));
                }

                // Applying the filter to only the resource half would still
                // delete every named dataset unfiltered.
                if !self.label_selectors.is_empty() {
                    return Err(Self::label_selector_unsupported_for_datasets_error());
                }

                self.make_delete_datasets_command(&request)?
                    .validate_args()
                    .await?;
                self.resolve_delete_resources_command(&request)?
                    .validate_args()
                    .await
            }
        }
    }

    async fn run(&self) -> Result<(), CLIError> {
        let request = self.resolved_request().await?;

        match &request {
            ResolvedDeleteRequest::Datasets { .. } => {
                self.make_delete_datasets_command(&request)?.run().await
            }
            ResolvedDeleteRequest::Resources { .. } => {
                self.resolve_delete_resources_command(&request)?.run().await
            }
            ResolvedDeleteRequest::Mixed {
                dataset_args,
                syntax,
            } => {
                if self.explicit_context_name.is_some() {
                    return Err(CLIError::usage_error(
                        "--context is supported only for pure resource deletion",
                    ));
                }

                self.run_mixed(dataset_args, syntax.clone()).await
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

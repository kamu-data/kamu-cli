// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::io::{Write, stdout};
use std::mem::take;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;

use database_common::transaction;
use internal_error::ResultIntoInternal;
use kamu_resources::{Resource, ResourceVisibility, TypeUri};
use kamu_resources_facade::{
    BatchResourceError,
    GetResourceError,
    ResourceFacade,
    ResourceLookupProblem,
    ResourceManifestFormat as FacadeResourceManifestFormat,
    SpecViewOpts,
};

use super::{CLIError, Command};
use crate::cli::GetOutputFormat;
use crate::output::ResourceManifestRenderer;
use crate::resource_context::ResourceContextResolver;
use crate::resources::{
    ResourceFacadeFactory,
    ResourceLabelSelectorParser,
    ResourceSelectionResolutionOptions,
    ResourceSelectionResolutionService,
    ResourceSelectionSyntaxService,
    ResourceTarget,
};
use crate::{PollingWatch, PostCommandAction, PostCommandActions, Watched, WatchedReadError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn Command)]
pub struct GetResourceCommand {
    resource_facade_factory: Arc<dyn ResourceFacadeFactory>,
    resource_selection_syntax_service: Arc<dyn ResourceSelectionSyntaxService>,
    resource_selection_resolution_service: Arc<dyn ResourceSelectionResolutionService>,
    resource_context_resolver: Arc<ResourceContextResolver>,
    post_command_actions: Arc<PostCommandActions>,

    #[dill::component(explicit)]
    explicit_context_name: Option<String>,

    #[dill::component(explicit)]
    args: Vec<String>,

    #[dill::component(explicit)]
    output_format: GetOutputFormat,

    #[dill::component(explicit)]
    spec: bool,

    #[dill::component(explicit)]
    revealed: bool,

    #[dill::component(explicit)]
    ignore_not_found: bool,

    #[dill::component(explicit)]
    max_results: NonZeroUsize,

    #[dill::component(explicit)]
    unbounded: bool,

    #[dill::component(explicit)]
    label_selectors: Vec<String>,

    #[dill::component(explicit)]
    owner: Option<String>,

    #[dill::component(explicit)]
    visibility: ResourceVisibility,

    #[dill::component(explicit)]
    watch: bool,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl GetResourceCommand {
    const MATERIALIZATION_BATCH_SIZE: usize = 100;

    async fn resolution_options(&self) -> Result<ResourceSelectionResolutionOptions, CLIError> {
        let owner = self
            .resource_selection_syntax_service
            .parse_owner(self.explicit_context_name.as_deref(), self.owner.as_deref())
            .await?;

        Ok(ResourceSelectionResolutionOptions {
            ignore_not_found: self.ignore_not_found,
            max_expanded_results: if self.unbounded {
                None
            } else {
                Some(self.max_results.get())
            },
            label_filter: ResourceLabelSelectorParser::parse(&self.label_selectors)?,
            owner,
            visibility: self.visibility,
            id_visibility: self.visibility.of_ids(),
        })
    }

    fn spec_view(&self) -> SpecViewOpts {
        SpecViewOpts {
            revealed: self.revealed,
        }
    }

    fn run_mode(&self) -> GetRunMode {
        match self.output_format {
            GetOutputFormat::Name => GetRunMode::Name,
            GetOutputFormat::Json => GetRunMode::Manifest {
                format: FacadeResourceManifestFormat::Json,
                spec: self.spec,
            },
            GetOutputFormat::Yaml => GetRunMode::Manifest {
                format: FacadeResourceManifestFormat::Yaml,
                spec: self.spec,
            },
        }
    }

    fn render_full_resource(
        &self,
        resource: &Resource,
        format: FacadeResourceManifestFormat,
    ) -> Result<String, CLIError> {
        match format {
            FacadeResourceManifestFormat::Json => ResourceManifestRenderer::to_json(resource),
            FacadeResourceManifestFormat::Yaml => ResourceManifestRenderer::to_yaml(resource),
        }
    }

    fn print_name(&self, target: &ResourceTarget) -> Result<(), CLIError> {
        let mut out = stdout();
        writeln!(out, "{}/{}", target.canonical_selector, target.handle.name).int_err()?;
        Ok(())
    }

    fn print_shadowed_selector_warning(selector_input: &str) {
        eprintln!(
            "Warning: selector `{selector_input}` ignored because a broader selector already \
             covers it"
        );
    }

    fn write_stdout(&self, rendered: &str) -> Result<(), CLIError> {
        let mut out = stdout();
        out.write_all(rendered.as_bytes()).int_err()?;
        Ok(())
    }

    async fn run_spec_views(
        &self,
        resource_facade: &dyn ResourceFacade,
        targets: &[ResourceTarget],
        format: FacadeResourceManifestFormat,
    ) -> Result<Vec<String>, CLIError> {
        let mut rendered_items = vec![None; targets.len()];

        for (_schema, entries) in Self::group_targets_by_schema(targets) {
            for chunk in entries.chunks(Self::MATERIALIZATION_BATCH_SIZE) {
                let result = resource_facade
                    .render_manifests(
                        Self::chunk_resource_refs(chunk),
                        format,
                        self.spec_view(),
                        self.visibility,
                    )
                    .await?;

                for problem in result.problems {
                    self.handle_lookup_problem(problem.error)?;
                }

                for success in result.successes {
                    let (original_index, _) = chunk[success.request_index];
                    rendered_items[original_index] = Some(success.item.manifest);
                }
            }
        }

        Ok(rendered_items.into_iter().flatten().collect())
    }

    async fn run_full_views(
        &self,
        resource_facade: &dyn ResourceFacade,
        targets: &[ResourceTarget],
        format: FacadeResourceManifestFormat,
    ) -> Result<Vec<String>, CLIError> {
        self.load_resources(resource_facade, targets)
            .await?
            .iter()
            .map(|(_, resource)| self.render_full_resource(resource, format))
            .collect()
    }

    async fn load_resources(
        &self,
        resource_facade: &dyn ResourceFacade,
        targets: &[ResourceTarget],
    ) -> Result<Vec<(ResourceTarget, Resource)>, CLIError> {
        let results =
            Self::get_resources(resource_facade, targets, self.spec_view(), self.visibility)
                .await?;

        let mut resources = Vec::with_capacity(targets.len());
        for (target, result) in targets.iter().zip(results) {
            match result {
                Ok(resource) => resources.push((target.clone(), resource)),
                Err(error) => self.handle_lookup_problem(error)?,
            }
        }
        Ok(resources)
    }

    /// One result per target, in order
    async fn get_resources(
        resource_facade: &dyn ResourceFacade,
        targets: &[ResourceTarget],
        spec_view: SpecViewOpts,
        visibility: ResourceVisibility,
    ) -> Result<Vec<Result<Resource, ResourceLookupProblem>>, BatchResourceError> {
        let mut results = targets.iter().map(|_| None).collect::<Vec<_>>();

        for (_schema, entries) in Self::group_targets_by_schema(targets) {
            for chunk in entries.chunks(Self::MATERIALIZATION_BATCH_SIZE) {
                let response = resource_facade
                    .get(Self::chunk_resource_refs(chunk), spec_view, visibility)
                    .await?;

                for problem in response.problems {
                    results[chunk[problem.request_index].0] = Some(Err(problem.error));
                }
                for success in response.successes {
                    results[chunk[success.request_index].0] = Some(Ok(success.item));
                }
            }
        }

        Ok(results
            .into_iter()
            .map(|result| result.expect("a batch answers every ref"))
            .collect())
    }

    async fn run_watch(
        &self,
        resource_facade: &dyn ResourceFacade,
        targets: &[ResourceTarget],
        format: FacadeResourceManifestFormat,
    ) -> Result<(), CLIError> {
        let resources = self.load_resources(resource_facade, targets).await?;
        let context = self
            .resource_context_resolver
            .resolve(self.explicit_context_name.as_deref())?;

        self.post_command_actions.add(WatchResources {
            context_name: context.name().to_owned(),
            visibility: self.visibility,
            resources,
            printer: ResourceStreamPrinter::new(format),
        });
        Ok(())
    }

    /// Builds one ref per already-resolved target.
    ///
    /// Targets carry their resolved schema, so the ref names the type by URI
    /// rather than by the selector the user typed — no second resolution, and
    /// no dependence on the chunk being single-type.
    fn chunk_resource_refs(chunk: &[(usize, &ResourceTarget)]) -> Vec<kamu_resources::ResourceRef> {
        chunk
            .iter()
            .map(|(_, target)| kamu_resources::ResourceRef {
                account: None,
                r#type: Some(target.handle.r#type.clone().into()),
                id: Some(target.handle.id),
                did: None,
                name: None,
            })
            .collect()
    }

    fn group_targets_by_schema(
        targets: &[ResourceTarget],
    ) -> BTreeMap<TypeUri, Vec<(usize, &ResourceTarget)>> {
        let mut groups = BTreeMap::new();
        for (index, target) in targets.iter().enumerate() {
            groups
                .entry(target.handle.r#type.clone())
                .or_insert_with(Vec::new)
                .push((index, target));
        }
        groups
    }

    /// Fails on a problem that `--ignore-not-found` does not excuse.
    ///
    /// Shared by the view and render paths: both address resources the same
    /// way, so a ref that fails one fails the other identically.
    fn handle_lookup_problem(&self, problem: ResourceLookupProblem) -> Result<(), CLIError> {
        match problem {
            ResourceLookupProblem::NameNotFound(_) | ResourceLookupProblem::IDNotFound(_)
                if self.ignore_not_found =>
            {
                Ok(())
            }
            error @ (ResourceLookupProblem::IDNotFound(_)
            | ResourceLookupProblem::NameNotFound(_)
            | ResourceLookupProblem::SchemaMismatch(_)
            | ResourceLookupProblem::NameMismatch(_)
            | ResourceLookupProblem::EmptyRef
            | ResourceLookupProblem::UntypedName
            | ResourceLookupProblem::DeletedNotRevealed(_)
            | ResourceLookupProblem::Access(_)) => {
                Err(GetResourceError::LookupProblem(error).into())
            }
        }
    }

    fn output_rendered_items(
        &self,
        mut rendered_items: Vec<String>,
        format: FacadeResourceManifestFormat,
    ) -> Result<(), CLIError> {
        match rendered_items.len().cmp(&1) {
            std::cmp::Ordering::Equal => self.write_stdout(&rendered_items.remove(0)),
            std::cmp::Ordering::Greater => {
                let output = match format {
                    FacadeResourceManifestFormat::Json => Self::wrap_items_json(rendered_items)?,
                    FacadeResourceManifestFormat::Yaml => Self::wrap_items_yaml(rendered_items)?,
                };
                self.write_stdout(&output)
            }
            std::cmp::Ordering::Less => Ok(()),
        }
    }

    fn wrap_items_json(rendered_items: Vec<String>) -> Result<String, CLIError> {
        let values: Vec<serde_json::Value> = rendered_items
            .into_iter()
            .map(|s| serde_json::from_str(&s))
            .collect::<Result<_, _>>()
            .map_err(CLIError::critical)?;
        #[derive(serde::Serialize)]
        struct ItemList {
            items: Vec<serde_json::Value>,
        }
        serde_json::to_string_pretty(&ItemList { items: values }).map_err(CLIError::critical)
    }

    fn wrap_items_yaml(rendered_items: Vec<String>) -> Result<String, CLIError> {
        let values: Vec<serde_yaml::Value> = rendered_items
            .into_iter()
            .map(|s| serde_yaml::from_str(&s))
            .collect::<Result<_, _>>()
            .map_err(CLIError::critical)?;
        #[derive(serde::Serialize)]
        struct ItemList {
            items: Vec<serde_yaml::Value>,
        }
        serde_yaml::to_string(&ItemList { items: values }).map_err(CLIError::critical)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait(?Send)]
impl Command for GetResourceCommand {
    async fn validate_args(&self) -> Result<(), CLIError> {
        if self.spec && self.output_format == GetOutputFormat::Name {
            return Err(CLIError::usage_error(
                "`--spec` cannot be used with `-o name`",
            ));
        }
        if self.revealed && self.output_format == GetOutputFormat::Name {
            eprintln!("Warning: `--revealed` has no effect with `-o name`");
        }
        if self.watch && self.output_format == GetOutputFormat::Name {
            return Err(CLIError::usage_error(
                "`--watch` cannot be used with `-o name`",
            ));
        }
        Ok(())
    }

    async fn run(&self) -> Result<(), CLIError> {
        let syntax = self
            .resource_selection_syntax_service
            .parse_get_args(self.explicit_context_name.as_deref(), &self.args)
            .await?;

        for shadowed_selector in &syntax.shadowed_selectors {
            Self::print_shadowed_selector_warning(&shadowed_selector.selector_input);
        }

        let resource_facade = self
            .resource_facade_factory
            .get_resource_facade(self.explicit_context_name.as_deref())?;

        let resolved_targets = self
            .resource_selection_resolution_service
            .resolve(
                syntax,
                resource_facade.as_ref(),
                &self.resolution_options().await?,
            )
            .await?;

        match self.run_mode() {
            GetRunMode::Name => {
                for target in resolved_targets.targets {
                    self.print_name(&target)?;
                }
                Ok(())
            }
            GetRunMode::Manifest { format, spec: _ } if self.watch => {
                self.run_watch(resource_facade.as_ref(), &resolved_targets.targets, format)
                    .await
            }
            GetRunMode::Manifest { format, spec } => {
                let rendered_items = if spec {
                    self.run_spec_views(resource_facade.as_ref(), &resolved_targets.targets, format)
                        .await?
                } else {
                    self.run_full_views(resource_facade.as_ref(), &resolved_targets.targets, format)
                        .await?
                };
                self.output_rendered_items(rendered_items, format)
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Prints the resources and then each one again when it changes, until all of
/// them are deleted
struct WatchResources {
    context_name: String,
    visibility: ResourceVisibility,
    resources: Vec<(ResourceTarget, Resource)>,
    printer: ResourceStreamPrinter,
}

#[async_trait::async_trait]
impl PostCommandAction for WatchResources {
    fn needs_transaction(&self) -> bool {
        false
    }

    async fn run(self: Box<Self>, catalog: dill::Catalog) -> Result<(), CLIError> {
        let mut watched = WatchedResources {
            catalog,
            context_name: self.context_name,
            visibility: self.visibility,
            resources: self.resources,
            printer: self.printer,
            lost: Vec::new(),
        };
        for (_, resource) in &watched.resources {
            watched.printer.print(resource)?;
        }
        watched.drop_deleted();
        if !watched.resources.is_empty() {
            PollingWatch::unbounded().run(&mut watched).await?;
        }

        if watched.lost.is_empty() {
            Ok(())
        } else {
            Err(CLIError::failure(ResourcesLostError {
                resources: watched.lost.join(", "),
            }))
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct WatchedResources {
    catalog: dill::Catalog,
    context_name: String,
    visibility: ResourceVisibility,
    /// Those not deleted yet, as last printed
    resources: Vec<(ResourceTarget, Resource)>,
    printer: ResourceStreamPrinter,
    /// Names of those no longer found, which does not tell whether they were
    /// deleted
    lost: Vec<String>,
}

impl WatchedResources {
    fn drop_deleted(&mut self) {
        self.resources
            .retain(|(_, resource)| resource.headers.deleted_at.is_none());
    }
}

#[async_trait::async_trait]
impl Watched for WatchedResources {
    type Reading = Vec<Result<Resource, ResourceLookupProblem>>;

    async fn read(&mut self) -> Result<Self::Reading, WatchedReadError> {
        let targets = self
            .resources
            .iter()
            .map(|(target, _)| target.clone())
            .collect::<Vec<_>>();
        let Self {
            catalog,
            context_name,
            visibility,
            ..
        } = self;
        transaction!(
            #[catalog(*catalog)]
            |resource_facade_factory: Arc<dyn ResourceFacadeFactory>| -> Result<_, WatchedReadError> {
                let resource_facade =
                    resource_facade_factory.get_resource_facade(Some(context_name))?;
                Ok(GetResourceCommand::get_resources(
                    resource_facade.as_ref(),
                    &targets,
                    SpecViewOpts::ENCRYPTED,
                    *visibility,
                )
                .await?)
            }
        )
    }

    fn observe(&mut self, results: Self::Reading) -> Result<ControlFlow<()>, CLIError> {
        for ((target, printed), result) in take(&mut self.resources).into_iter().zip(results) {
            match result {
                Ok(resource) => {
                    if resource != printed {
                        self.printer.print(&resource)?;
                    }
                    self.resources.push((target, resource));
                }
                Err(problem) => {
                    let name = format!("{}/{}", target.canonical_selector, target.handle.name);
                    eprintln!(
                        "{}: {name}: {problem}",
                        console::style("Not followed any more").yellow().bold()
                    );
                    self.lost.push(name);
                }
            }
        }
        self.drop_deleted();

        Ok(if self.resources.is_empty() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
#[error(
    "Cannot tell whether these were deleted: {resources}. Either they were and then purged, or \
     you can no longer read them"
)]
struct ResourcesLostError {
    resources: String,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Prints resources one by one so that the output stays parseable: YAML
/// documents, or one JSON object per line
struct ResourceStreamPrinter {
    format: FacadeResourceManifestFormat,
    is_first: bool,
}

impl ResourceStreamPrinter {
    fn new(format: FacadeResourceManifestFormat) -> Self {
        Self {
            format,
            is_first: true,
        }
    }

    fn print(&mut self, resource: &Resource) -> Result<(), CLIError> {
        // A reader that stops early (`| head`) ends the command, as in `kamu log`
        let mut out = pipecheck::wrap(stdout());
        match self.format {
            FacadeResourceManifestFormat::Json => {
                writeln!(out, "{}", ResourceManifestRenderer::to_json_line(resource)?)?;
            }
            FacadeResourceManifestFormat::Yaml => {
                if !self.is_first {
                    writeln!(out, "---")?;
                }
                write!(out, "{}", ResourceManifestRenderer::to_yaml(resource)?)?;
            }
        }
        out.flush()?;
        self.is_first = false;
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

enum GetRunMode {
    Name,
    Manifest {
        format: FacadeResourceManifestFormat,
        spec: bool,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use chrono::Utc;
    use kamu_resources::{
        ResourceAnnotations,
        ResourceHandle,
        ResourceHeaders,
        ResourceID,
        ResourceIDNotFoundError,
        ResourceLabels,
        ResourcePhase,
        ResourceSelectorName,
        ResourceStatus,
        empty_resource_conditions,
    };
    use uuid::Uuid;

    use super::*;

    #[test]
    fn test_watch_ends_when_each_resource_is_deleted_or_lost() {
        let (deleted, lost) = (resource("deleted"), resource("lost"));
        let mut watched = WatchedResources {
            catalog: dill::CatalogBuilder::new().build(),
            context_name: "local".to_owned(),
            visibility: ResourceVisibility::Active,
            resources: vec![deleted.clone(), lost.clone()],
            printer: ResourceStreamPrinter::new(FacadeResourceManifestFormat::Json),
            lost: Vec::new(),
        };

        let not_found = ResourceIDNotFoundError(lost.0.handle.id).into();
        assert_matches!(
            watched.observe(vec![Ok(deleted.1.clone()), Err(not_found)]),
            Ok(ControlFlow::Continue(()))
        );

        let mut after_deletion = deleted.1;
        after_deletion.headers.deleted_at = Some(Utc::now());
        assert_matches!(
            watched.observe(vec![Ok(after_deletion)]),
            Ok(ControlFlow::Break(()))
        );
        assert_eq!(watched.lost, ["VariableSet/lost"]);
    }

    fn resource(name: &str) -> (ResourceTarget, Resource) {
        let id = ResourceID::new(Uuid::new_v4());
        let schema = odf::metadata::config::VariableSet::type_uri().clone();
        let account = odf::ResourceOwnerHandle {
            r#type: odf::metadata::auth::User::type_uri().clone(),
            id: ResourceID::new(Uuid::new_v4()),
            did: odf::AccountID::new_seeded_ed25519(b"kamu"),
            name: odf::AccountName::new_unchecked("kamu"),
        };
        let now = Utc::now();
        let target = ResourceTarget {
            canonical_selector: ResourceSelectorName::new_unchecked_static("VariableSet"),
            handle: ResourceHandle {
                account: account.clone(),
                r#type: schema.clone(),
                id,
                did: None,
                name: name.parse().unwrap(),
            },
            selector_input: format!("vs/{name}"),
        };
        let resource = Resource {
            schema,
            headers: ResourceHeaders {
                id,
                name: name.parse().unwrap(),
                account,
                labels: ResourceLabels {
                    entries: BTreeMap::new(),
                },
                annotations: ResourceAnnotations {
                    entries: BTreeMap::new(),
                },
                owner_references: None,
                generation: 1,
                status_generation: 1,
                created_at: now,
                updated_at: now,
                deletion_requested_at: None,
                deleted_at: None,
            },
            spec: serde_json::json!({}),
            status: ResourceStatus {
                phase: ResourcePhase::Ready,
                observed_generation: None,
                observed_at: None,
                reconciled_generation: None,
                reconciled_at: None,
                conditions: empty_resource_conditions(),
            },
        };
        (target, resource)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

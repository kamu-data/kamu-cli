// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Ordering;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;

use database_common::{PaginationOpts, collect_all_pages, sql_like_escape_literal, transaction};
use kamu_resources::{
    ResourceLabelFilterInput,
    ResourceRef,
    ResourceSelector,
    ResourceSummaryView,
    ResourceVisibility,
};
use kamu_resources_facade::{ResourceFacade, ResourceSearchTargets, SearchResourcesRequest};
use odf::utils::data::format::RecordsWriter;

use super::{CLIError, Command};
use crate::output::*;
use crate::resource_context::{ResolvedResourceContext, ResourceContextReporter};
use crate::resources::{
    ListResourcesScope,
    ResourceChanges,
    ResourceFacadeFactory,
    ResourceListRenderer,
};
use crate::{PollingWatch, PostCommandAction, PostCommandActions, Watched, accounts};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const RESOURCE_PAGE_SIZE: usize = 100;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ListResourcesCommand {
    resource_facade: Arc<dyn ResourceFacade>,
    resource_context_reporter: Arc<ResourceContextReporter>,
    resolved_context: ResolvedResourceContext,
    related_account: accounts::RelatedAccountIndication,
    scope: ListResourcesScope,
    output_config: Arc<OutputConfig>,
    detail_level: u8,
    max_results: Option<NonZeroUsize>,
    label_filter: Option<ResourceLabelFilterInput>,
    owner: Option<ResourceRef>,
    targets: Option<ResourceSearchTargets>,
    visibility: ResourceVisibility,
    watch: bool,
    post_command_actions: Arc<PostCommandActions>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ListResourcesCommand {
    pub fn new(
        resource_facade: Arc<dyn ResourceFacade>,
        resource_context_reporter: Arc<ResourceContextReporter>,
        resolved_context: ResolvedResourceContext,
        related_account: accounts::RelatedAccountIndication,
        scope: ListResourcesScope,
        output_config: Arc<OutputConfig>,
        detail_level: u8,
        max_results: Option<NonZeroUsize>,
        label_filter: Option<ResourceLabelFilterInput>,
        owner: Option<ResourceRef>,
        targets: Option<ResourceSearchTargets>,
        visibility: ResourceVisibility,
        watch: bool,
        post_command_actions: Arc<PostCommandActions>,
    ) -> Self {
        let visibility = scope.effective_visibility(visibility);
        Self {
            resource_facade,
            resource_context_reporter,
            resolved_context,
            related_account,
            scope,
            output_config,
            detail_level,
            max_results,
            label_filter,
            owner,
            targets,
            visibility,
            watch,
            post_command_actions,
        }
    }

    fn selectors(&self) -> Vec<ResourceSelector> {
        let label_filter = self.label_filter.as_ref();

        match &self.scope {
            ListResourcesScope::ByType(type_descriptor, query) => {
                selectors_for_type(&type_descriptor.schema, query.as_ref(), label_filter)
            }
            ListResourcesScope::Types(type_queries) => type_queries
                .iter()
                .flat_map(|(type_descriptor, query)| {
                    selectors_for_type(&type_descriptor.schema, query.as_ref(), label_filter)
                })
                .collect(),
            ListResourcesScope::All(query) => any_type_selectors(query.as_ref(), label_filter),
        }
    }

    /// One listing path for every scope: `search` spans types, so a single-type
    /// scope is just a one-selector case rather than a separate operation.
    fn search_request(&self) -> SearchResourcesRequest {
        SearchResourcesRequest {
            selectors: self.selectors(),
            owner: self.owner.clone(),
            targets: self.targets.clone(),
            visibility: self.visibility,
            pagination: PaginationOpts::from_page(0, RESOURCE_PAGE_SIZE),
        }
    }

    async fn load_resources(
        &self,
        request: &SearchResourcesRequest,
    ) -> Result<Vec<ResourceSummaryView>, CLIError> {
        let search = async |pagination| {
            let response = self
                .resource_facade
                .search(SearchResourcesRequest {
                    pagination,
                    ..request.clone()
                })
                .await?;
            Ok::<_, CLIError>(response.items)
        };

        let mut resources = if let Some(max_results) = self.max_results {
            search(PaginationOpts::from_max_results(max_results.get())).await?
        } else {
            collect_all_pages(RESOURCE_PAGE_SIZE, search).await?
        };

        // A listing of deleted resources runs newest deletion first, so only
        // the live ones, which precede them, are sorted by name.
        let sorted_count = if self.visibility.includes_deleted() {
            resources
                .iter()
                .take_while(|resource| !resource.is_deletion_requested())
                .count()
        } else {
            resources.len()
        };

        resources[..sorted_count].sort_by(Self::compare_by_name);
        Ok(resources)
    }

    /// By name, then type; under one name the live resource comes before those
    /// being deleted.
    fn compare_by_name(lhs: &ResourceSummaryView, rhs: &ResourceSummaryView) -> Ordering {
        lhs.name
            .cmp(&rhs.name)
            .then_with(|| lhs.schema.cmp(&rhs.schema))
            .then_with(|| {
                lhs.is_deletion_requested()
                    .cmp(&rhs.is_deletion_requested())
            })
            .then_with(|| lhs.id.to_string().cmp(&rhs.id.to_string()))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait(?Send)]
impl Command for ListResourcesCommand {
    async fn validate_args(&self) -> Result<(), CLIError> {
        if self.related_account.is_explicit() {
            return Err(CLIError::usage_error(
                "Listing resources does not support --target-account or --all-accounts",
            ));
        }

        Ok(())
    }

    async fn run(&self) -> Result<(), CLIError> {
        let request = self.search_request();
        let renderer = ResourceListRenderer::new(self.scope.clone(), self.detail_level);

        let maybe_changes = if self.watch {
            Some(ResourceChanges::prepare(self.resource_facade.as_ref(), request.clone()).await?)
        } else {
            None
        };
        let resources = self.load_resources(&request).await?;

        if self.output_config.format == OutputFormat::Table {
            self.resource_context_reporter
                .report_usage("Fetching resources from context", &self.resolved_context);
        }

        if let Some(mut changes) = maybe_changes {
            changes.start(&resources);
            self.post_command_actions.add(WatchResourceList {
                context_name: self.resolved_context.name().to_owned(),
                changes,
                renderer,
                output_config: self.output_config.clone(),
                listed: resources,
            });
            return Ok(());
        }

        let mut writer = self
            .output_config
            .get_records_writer(&renderer.schema(), renderer.records_format());
        writer.write_batch(&renderer.record_batch(&resources)?)?;
        writer.finish()?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Prints the listing and then what changes in it, until interrupted
struct WatchResourceList {
    context_name: String,
    changes: ResourceChanges,
    renderer: ResourceListRenderer,
    output_config: Arc<OutputConfig>,
    listed: Vec<ResourceSummaryView>,
}

#[async_trait::async_trait]
impl PostCommandAction for WatchResourceList {
    fn needs_transaction(&self) -> bool {
        false
    }

    async fn run(self: Box<Self>, catalog: dill::Catalog) -> Result<(), CLIError> {
        let mut watched = WatchedResourceList {
            catalog,
            context_name: self.context_name,
            changes: self.changes,
            writer: self
                .output_config
                .get_streaming_records_writer(self.renderer.records_format())?,
            renderer: self.renderer,
        };
        if self.listed.is_empty() && !self.output_config.quiet {
            eprintln!(
                "{}",
                console::style("No matching resources yet, waiting for changes").yellow()
            );
        }
        watched.print(&self.listed)?;
        PollingWatch::unbounded().run(&mut watched).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct WatchedResourceList {
    catalog: dill::Catalog,
    context_name: String,
    changes: ResourceChanges,
    renderer: ResourceListRenderer,
    writer: Box<dyn RecordsWriter + Send>,
}

impl WatchedResourceList {
    fn print(&mut self, resources: &[ResourceSummaryView]) -> Result<(), CLIError> {
        if !resources.is_empty() {
            self.writer
                .write_batch(&self.renderer.record_batch(resources)?)?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Watched for WatchedResourceList {
    type Reading = Vec<ResourceSummaryView>;

    async fn read(&mut self) -> Result<Self::Reading, CLIError> {
        let Self {
            catalog,
            context_name,
            changes,
            ..
        } = self;
        transaction!(
            #[catalog(*catalog)]
            |resource_facade_factory: Arc<dyn ResourceFacadeFactory>| -> Result<_, CLIError> {
                let resource_facade =
                    resource_facade_factory.get_resource_facade(Some(context_name))?;
                Ok(changes.read(resource_facade.as_ref()).await?)
            }
        )
    }

    fn observe(&mut self, resources: Self::Reading) -> Result<ControlFlow<()>, CLIError> {
        let changed = self.changes.accept(resources);
        self.print(&changed)?;
        Ok(ControlFlow::Continue(()))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A selector for one type, carrying whatever narrows it.
///
/// Every `ResourceQuery` form reaches this path, exact-id lists included — a
/// bare UUID or `vs/<uuid>` arrives as `ExactIds`. Since a selector carries a
/// single `id` and a single `name` pattern, the list forms fan out into one
/// selector each rather than collapsing into one.
fn selectors_for_type(
    schema: &kamu_resources::TypeUri,
    query: Option<&kamu_resources::ResourceQuery>,
    label_filter: Option<&ResourceLabelFilterInput>,
) -> Vec<kamu_resources::ResourceSelector> {
    selectors_for_query(Some(schema), query, label_filter)
}

/// The same, spanning every type.
fn any_type_selectors(
    query: Option<&kamu_resources::ResourceQuery>,
    label_filter: Option<&ResourceLabelFilterInput>,
) -> Vec<kamu_resources::ResourceSelector> {
    selectors_for_query(None, query, label_filter)
}

/// Fans a query out into scalar, ODF-shaped selectors — one per exact id or
/// name, since a selector carries a single `id` and a single `name` pattern.
/// The facade's coalescer folds them back into one repository row per type.
///
/// The match is exhaustive on purpose: a variant falling through would widen
/// the selector to the whole type rather than narrowing it.
fn selectors_for_query(
    schema: Option<&kamu_resources::TypeUri>,
    query: Option<&kamu_resources::ResourceQuery>,
    label_filter: Option<&ResourceLabelFilterInput>,
) -> Vec<kamu_resources::ResourceSelector> {
    // `-l` narrows the whole invocation, which the facade expresses as the same
    // filter on every selector. See `with_labels` in the selection-resolution
    // service for why that is equivalent rather than merely close.
    let base = || kamu_resources::ResourceSelector {
        r#type: schema.map(|schema| schema.clone().into()),
        labels: label_filter.cloned(),
        ..Default::default()
    };

    let Some(query) = query else {
        return vec![base()];
    };

    match query {
        kamu_resources::ResourceQuery::NamePattern(pattern) => {
            vec![kamu_resources::ResourceSelector {
                name: Some(pattern.clone()),
                ..base()
            }]
        }
        kamu_resources::ResourceQuery::ExactIds(ids) => ids
            .iter()
            .map(|id| kamu_resources::ResourceSelector {
                id: Some(*id),
                ..base()
            })
            .collect(),
        // An exact name is a wildcard-free `LIKE` pattern: a selector's `name`
        // is a pattern by ODF definition, so the literal must be escaped rather
        // than passed through.
        kamu_resources::ResourceQuery::ExactNames(names) => names
            .iter()
            .map(|name| kamu_resources::ResourceSelector {
                name: Some(sql_like_escape_literal(name.as_str())),
                ..base()
            })
            .collect(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};
    use kamu_resources::{ResourceID, ResourcePhase, ResourceStatusSummaryView};
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn test_live_resource_is_listed_before_those_being_deleted_under_its_name() {
        // The ids would order them the other way round
        let mut resources = [
            summary(1, "b", ResourcePhase::Deleting),
            summary(2, "b", ResourcePhase::Ready),
            summary(3, "a", ResourcePhase::Deleting),
        ];

        resources.sort_by(ListResourcesCommand::compare_by_name);

        assert_eq!(
            resources
                .iter()
                .map(|resource| (
                    resource.name.as_str(),
                    resource.status.as_ref().unwrap().phase.unwrap()
                ))
                .collect::<Vec<_>>(),
            [
                ("a", ResourcePhase::Deleting),
                ("b", ResourcePhase::Ready),
                ("b", ResourcePhase::Deleting)
            ]
        );
    }

    fn summary(id: u128, name: &str, phase: ResourcePhase) -> ResourceSummaryView {
        ResourceSummaryView {
            schema: "https://example.com/schemas/v1/Test".parse().unwrap(),
            id: ResourceID::new(uuid::Uuid::from_u128(id)),
            name: name.parse().unwrap(),
            description: None,
            generation: 1,
            created_at: DateTime::<Utc>::UNIX_EPOCH,
            updated_at: DateTime::<Utc>::UNIX_EPOCH,
            status: Some(ResourceStatusSummaryView {
                phase: Some(phase),
                observed_generation: None,
                observed_at: None,
                reconciled_generation: None,
                reconciled_at: None,
            }),
            list_values: Vec::new(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

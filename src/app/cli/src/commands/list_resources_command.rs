// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;

use database_common::{PaginationOpts, sql_like_escape_literal, transaction};
use kamu_resources::{
    ResourceLabelFilterInput,
    ResourceQuery,
    ResourceRef,
    ResourceSelector,
    ResourceSummaryView,
    ResourceVisibility,
    TypeUri,
};
use kamu_resources_facade::{ResourceFacade, SearchResourcesRequest};
use odf::utils::data::format::RecordsWriter;

use super::{CLIError, Command};
use crate::output::*;
use crate::resource_context::{ResolvedResourceContext, ResourceContextReporter};
use crate::resources::{
    ListResourcesScope,
    ResourceChanges,
    ResourceFacadeFactory,
    ResourceListRenderer,
    ResourceListing,
    ResourceTargetLookupService,
};
use crate::{
    PollingWatch,
    PostCommandAction,
    PostCommandActions,
    Watched,
    WatchedReadError,
    accounts,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ListResourcesCommand {
    resource_facade: Arc<dyn ResourceFacade>,
    resource_target_lookup_service: Arc<ResourceTargetLookupService>,
    resource_context_reporter: Arc<ResourceContextReporter>,
    resolved_context: ResolvedResourceContext,
    related_account: accounts::RelatedAccountIndication,
    scope: ListResourcesScope,
    output_config: Arc<OutputConfig>,
    detail_level: u8,
    max_results: Option<NonZeroUsize>,
    label_filter: Option<ResourceLabelFilterInput>,
    owner: Option<ResourceRef>,
    target_datasets: Vec<odf::DatasetRefPattern>,
    visibility: ResourceVisibility,
    watch: bool,
    post_command_actions: Arc<PostCommandActions>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ListResourcesCommand {
    pub fn new(
        resource_facade: Arc<dyn ResourceFacade>,
        resource_target_lookup_service: Arc<ResourceTargetLookupService>,
        resource_context_reporter: Arc<ResourceContextReporter>,
        resolved_context: ResolvedResourceContext,
        related_account: accounts::RelatedAccountIndication,
        scope: ListResourcesScope,
        output_config: Arc<OutputConfig>,
        detail_level: u8,
        max_results: Option<NonZeroUsize>,
        label_filter: Option<ResourceLabelFilterInput>,
        owner: Option<ResourceRef>,
        target_datasets: Vec<odf::DatasetRefPattern>,
        visibility: ResourceVisibility,
        watch: bool,
        post_command_actions: Arc<PostCommandActions>,
    ) -> Self {
        let visibility = scope.effective_visibility(visibility);
        Self {
            resource_facade,
            resource_target_lookup_service,
            resource_context_reporter,
            resolved_context,
            related_account,
            scope,
            output_config,
            detail_level,
            max_results,
            label_filter,
            owner,
            target_datasets,
            visibility,
            watch,
            post_command_actions,
        }
    }

    fn selectors(&self) -> Vec<ResourceSelector> {
        let label_filter = self.label_filter.as_ref();

        match &self.scope {
            ListResourcesScope::ByType(type_descriptor, query) => {
                Self::selectors_for_type(&type_descriptor.schema, query.as_ref(), label_filter)
            }
            ListResourcesScope::Types(type_queries) => type_queries
                .iter()
                .flat_map(|(type_descriptor, query)| {
                    Self::selectors_for_type(&type_descriptor.schema, query.as_ref(), label_filter)
                })
                .collect(),
            ListResourcesScope::All(query) => {
                Self::any_type_selectors(query.as_ref(), label_filter)
            }
        }
    }

    /// One listing path for every scope: `search` spans types, so a single-type
    /// scope is just a one-selector case rather than a separate operation.
    fn search_request(&self) -> SearchResourcesRequest {
        SearchResourcesRequest {
            owner: self.owner.clone(),
            visibility: self.visibility,
            with_total_count: false,
            ..SearchResourcesRequest::new(
                self.selectors(),
                PaginationOpts::from_page(0, ResourceListing::PAGE_SIZE),
            )
        }
    }

    /// A selector for one type, carrying whatever narrows it.
    ///
    /// Every `ResourceQuery` form reaches this path, exact-id lists included — a
    /// bare UUID or `vs/<uuid>` arrives as `ExactIds`. Since a selector carries a
    /// single `id` and a single `name` pattern, the list forms fan out into one
    /// selector each rather than collapsing into one.
    fn selectors_for_type(
        schema: &TypeUri,
        query: Option<&ResourceQuery>,
        label_filter: Option<&ResourceLabelFilterInput>,
    ) -> Vec<ResourceSelector> {
        Self::selectors_for_query(Some(schema), query, label_filter)
    }

    /// Selectors spanning every type, carrying whatever narrows them.
    fn any_type_selectors(
        query: Option<&ResourceQuery>,
        label_filter: Option<&ResourceLabelFilterInput>,
    ) -> Vec<ResourceSelector> {
        Self::selectors_for_query(None, query, label_filter)
    }

    /// Fans a query out into scalar, ODF-shaped selectors — one per exact id or
    /// name, since a selector carries a single `id` and a single `name` pattern.
    /// The facade's coalescer folds them back into one repository row per type.
    ///
    /// The match is exhaustive on purpose: a variant falling through would widen
    /// the selector to the whole type rather than narrowing it.
    fn selectors_for_query(
        schema: Option<&TypeUri>,
        query: Option<&ResourceQuery>,
        label_filter: Option<&ResourceLabelFilterInput>,
    ) -> Vec<ResourceSelector> {
        // `-l` narrows the whole invocation, which the facade expresses as the same
        // filter on every selector. See `with_labels` in the selection-resolution
        // service for why that is equivalent rather than merely close.
        let base = || ResourceSelector {
            r#type: schema.map(|schema| schema.clone().into()),
            labels: label_filter.cloned(),
            ..Default::default()
        };

        let Some(query) = query else {
            return vec![base()];
        };

        match query {
            ResourceQuery::NamePattern(pattern) => {
                vec![ResourceSelector {
                    name: Some(pattern.clone()),
                    ..base()
                }]
            }
            ResourceQuery::ExactIds(ids) => ids
                .iter()
                .map(|id| ResourceSelector {
                    id: Some(*id),
                    ..base()
                })
                .collect(),
            // An exact name is a wildcard-free `LIKE` pattern: a selector's `name`
            // is a pattern by ODF definition, so the literal must be escaped rather
            // than passed through.
            ResourceQuery::ExactNames(names) => names
                .iter()
                .map(|name| ResourceSelector {
                    name: Some(sql_like_escape_literal(name.as_str())),
                    ..base()
                })
                .collect(),
        }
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
        let targets = if self.target_datasets.is_empty() {
            None
        } else {
            let targets = self
                .resource_target_lookup_service
                .find_targets(&self.resolved_context, &self.target_datasets)
                .await?;
            if self.watch && targets.is_empty() {
                return Err(CLIError::usage_error(
                    "No dataset matches --target, so there is nothing to watch",
                ));
            }
            Some(targets)
        };
        let target_ids = targets.as_ref().map(|targets| {
            targets
                .dataset_ids()
                .map(|id| odf::DatasetRefPattern::Ref(id.as_local_ref()))
                .collect::<Vec<_>>()
        });
        let request = SearchResourcesRequest {
            targets,
            ..self.search_request()
        };
        let searches = request.clone().split_by_target_access();
        let renderer = ResourceListRenderer::new(self.scope.clone(), self.detail_level);

        let maybe_changes = if self.watch {
            Some(ResourceChanges::prepare(self.resource_facade.as_ref(), request).await?)
        } else {
            None
        };
        let resources = ResourceListing::new(
            self.resource_facade.clone(),
            self.visibility,
            self.max_results,
        )
        .load(&searches)
        .await?;

        if self.output_config.format == OutputFormat::Table {
            self.resource_context_reporter
                .report_usage("Fetching resources from context", &self.resolved_context);
        }

        if let Some(mut changes) = maybe_changes {
            changes.start(&resources);
            self.post_command_actions.add(WatchResourceList {
                resolved_context: self.resolved_context.clone(),
                target_ids,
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
    resolved_context: ResolvedResourceContext,
    /// Datasets the targets matched at the start
    target_ids: Option<Vec<odf::DatasetRefPattern>>,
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
            resolved_context: self.resolved_context,
            target_ids: self.target_ids,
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
    resolved_context: ResolvedResourceContext,
    /// Datasets the targets matched at the start
    target_ids: Option<Vec<odf::DatasetRefPattern>>,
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

    async fn read(&mut self) -> Result<Self::Reading, WatchedReadError> {
        let Self {
            catalog,
            resolved_context,
            target_ids,
            changes,
            ..
        } = self;
        transaction!(
            #[catalog(*catalog)]
            |resource_facade_factory: Arc<dyn ResourceFacadeFactory>,
             resource_target_lookup_service: Arc<ResourceTargetLookupService>|
             -> Result<_, WatchedReadError> {
                let resource_facade =
                    resource_facade_factory.get_resource_facade(Some(resolved_context.name()))?;
                // Who may read which dataset may have changed since the last reading
                let targets = match target_ids {
                    Some(target_ids) => Some(
                        resource_target_lookup_service
                            .find_targets(resolved_context, target_ids)
                            .await?,
                    ),
                    None => None,
                };
                Ok(changes.read(resource_facade.as_ref(), targets).await?)
            }
        )
    }

    fn observe(&mut self, reading: Self::Reading) -> Result<ControlFlow<()>, CLIError> {
        let changed = self.changes.accept(reading);
        self.print(&changed)?;
        Ok(ControlFlow::Continue(()))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

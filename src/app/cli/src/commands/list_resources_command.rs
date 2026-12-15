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
use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::{PaginationOpts, collect_all_pages, sql_like_escape_literal};
use datafusion::arrow::array::{
    ArrayRef,
    BooleanArray,
    StringArray,
    TimestampMicrosecondArray,
    UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use internal_error::InternalError;
use kamu_resources::{
    ResourceLabelFilterInput,
    ResourceListColumnDataType,
    ResourceListColumnDescriptor,
    ResourceListColumnValue,
    ResourceListColumnVisibility,
    ResourcePhase,
    ResourceQuery,
    ResourceRef,
    ResourceSummaryView,
    ResourceTypeDescriptor,
    ResourceVisibility,
    resource_type_name,
};
use kamu_resources_facade::{ResourceFacade, ResourceSearchTargets, SearchResourcesRequest};
use odf::utils::data::format::RecordsWriter;

use super::{CLIError, Command, common};
use crate::accounts;
use crate::output::*;
use crate::resource_context::{ResolvedResourceContext, ResourceContextReporter};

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
        }
    }

    fn generic_resource_columns(&self) -> Vec<ResourceGenericColumn> {
        let mut columns = vec![ResourceGenericColumn::Name];

        if self.is_all_scope() {
            columns.push(ResourceGenericColumn::Type);
        }

        if self.detail_level > 0 {
            columns.push(ResourceGenericColumn::Id);
        }

        columns.extend([ResourceGenericColumn::Phase, ResourceGenericColumn::Updated]);

        if self.detail_level > 0 {
            columns.extend([
                ResourceGenericColumn::Generation,
                ResourceGenericColumn::ObservedGeneration,
                ResourceGenericColumn::ObservedAt,
                ResourceGenericColumn::ReconciledGeneration,
                ResourceGenericColumn::ReconciledAt,
                ResourceGenericColumn::Age,
                ResourceGenericColumn::Description,
            ]);
        }

        columns
    }

    fn selected_resource_columns(&self) -> Vec<ResourceListColumnDescriptor> {
        match &self.scope {
            ListResourcesScope::All(_) | ListResourcesScope::Types(_) => Vec::new(),
            ListResourcesScope::ByType(type_descriptor, _) => type_descriptor
                .list_columns
                .iter()
                .filter(|column| {
                    column.visibility == ResourceListColumnVisibility::Default
                        || (self.detail_level > 0
                            && column.visibility == ResourceListColumnVisibility::WideOnly)
                })
                .cloned()
                .collect(),
        }
    }

    fn is_all_scope(&self) -> bool {
        self.scope.is_generic()
    }

    fn resource_schema(&self, extra_columns: &[ResourceListColumnDescriptor]) -> Arc<Schema> {
        let tz = Some(Arc::from("+00:00"));
        let mut fields = Vec::new();

        for column in self.generic_resource_columns() {
            fields.push(match column {
                ResourceGenericColumn::Name => Field::new("Name", DataType::Utf8, false),
                ResourceGenericColumn::Type => Field::new("Type", DataType::Utf8, false),
                ResourceGenericColumn::Id => Field::new("ID", DataType::Utf8, false),
                ResourceGenericColumn::Phase => Field::new("Phase", DataType::Utf8, true),
                ResourceGenericColumn::Updated => Field::new(
                    "Updated",
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
                    false,
                ),
                ResourceGenericColumn::Description => {
                    Field::new("Description", DataType::Utf8, true)
                }
                ResourceGenericColumn::Generation => {
                    Field::new("Generation", DataType::UInt64, false)
                }
                ResourceGenericColumn::ObservedGeneration => {
                    Field::new("Observed Gen", DataType::UInt64, true)
                }
                ResourceGenericColumn::ObservedAt => Field::new(
                    "Observed At",
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
                    true,
                ),
                ResourceGenericColumn::ReconciledGeneration => {
                    Field::new("Reconciled Gen", DataType::UInt64, true)
                }
                ResourceGenericColumn::ReconciledAt => Field::new(
                    "Reconciled At",
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
                    true,
                ),
                ResourceGenericColumn::Age => Field::new(
                    "Age",
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
                    false,
                ),
            });
        }

        for column in extra_columns {
            let data_type = match column.data_type {
                ResourceListColumnDataType::String => DataType::Utf8,
                ResourceListColumnDataType::UInt64 => DataType::UInt64,
                ResourceListColumnDataType::Bool => DataType::Boolean,
                ResourceListColumnDataType::DateTime => {
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone())
                }
            };
            fields.push(Field::new(column.header.clone(), data_type, true));
        }

        Arc::new(Schema::new(fields))
    }

    fn resource_records_format(
        &self,
        extra_columns: &[ResourceListColumnDescriptor],
    ) -> RecordsFormat {
        let mut column_formats = Vec::new();

        for column in self.generic_resource_columns() {
            column_formats.push(match column {
                ResourceGenericColumn::Name
                | ResourceGenericColumn::Type
                | ResourceGenericColumn::Id
                | ResourceGenericColumn::Description => ColumnFormat::new().with_style_spec("l"),
                ResourceGenericColumn::Phase => ColumnFormat::new().with_style_spec("c"),
                ResourceGenericColumn::Updated
                | ResourceGenericColumn::Age
                | ResourceGenericColumn::ObservedAt
                | ResourceGenericColumn::ReconciledAt => ColumnFormat::new()
                    .with_style_spec("c")
                    .with_value_fmt_t(common::humanize_relative_date),
                ResourceGenericColumn::Generation
                | ResourceGenericColumn::ObservedGeneration
                | ResourceGenericColumn::ReconciledGeneration => ColumnFormat::new()
                    .with_style_spec("r")
                    .with_value_fmt_t(common::humanize_quantity),
            });
        }

        for column in extra_columns {
            column_formats.push(match column.data_type {
                ResourceListColumnDataType::String => ColumnFormat::new().with_style_spec("l"),
                ResourceListColumnDataType::UInt64 => ColumnFormat::new()
                    .with_style_spec("r")
                    .with_value_fmt_t(common::humanize_quantity),
                ResourceListColumnDataType::Bool => ColumnFormat::new().with_style_spec("c"),
                ResourceListColumnDataType::DateTime => ColumnFormat::new()
                    .with_style_spec("c")
                    .with_value_fmt_t(common::humanize_relative_date),
            });
        }

        RecordsFormat::new()
            .with_default_column_format(ColumnFormat::default().with_null_value("-"))
            .with_column_formats(column_formats)
    }

    fn resource_column_value<'a>(
        resource: &'a ResourceSummaryView,
        key: &str,
    ) -> Option<&'a ResourceListColumnValue> {
        resource
            .list_values
            .iter()
            .find(|value| value.key == key)
            .map(|value| &value.value)
    }

    fn resource_column_string(
        resource: &ResourceSummaryView,
        column: &ResourceListColumnDescriptor,
    ) -> Result<Option<String>, CLIError> {
        match Self::resource_column_value(resource, &column.key) {
            None => Ok(None),
            Some(ResourceListColumnValue::String(value)) => Ok(Some(value.clone())),
            Some(other) => Err(CLIError::critical(InternalError::new(format!(
                "List column '{}' expected string value but got {:?}",
                column.key, other
            )))),
        }
    }

    fn resource_column_u64(
        resource: &ResourceSummaryView,
        column: &ResourceListColumnDescriptor,
    ) -> Result<Option<u64>, CLIError> {
        match Self::resource_column_value(resource, &column.key) {
            None => Ok(None),
            Some(ResourceListColumnValue::UInt64(value)) => Ok(Some(*value)),
            Some(other) => Err(CLIError::critical(InternalError::new(format!(
                "List column '{}' expected uint64 value but got {:?}",
                column.key, other
            )))),
        }
    }

    fn resource_column_bool(
        resource: &ResourceSummaryView,
        column: &ResourceListColumnDescriptor,
    ) -> Result<Option<bool>, CLIError> {
        match Self::resource_column_value(resource, &column.key) {
            None => Ok(None),
            Some(ResourceListColumnValue::Bool(value)) => Ok(Some(*value)),
            Some(other) => Err(CLIError::critical(InternalError::new(format!(
                "List column '{}' expected bool value but got {:?}",
                column.key, other
            )))),
        }
    }

    fn resource_column_date_time(
        resource: &ResourceSummaryView,
        column: &ResourceListColumnDescriptor,
    ) -> Result<Option<DateTime<Utc>>, CLIError> {
        match Self::resource_column_value(resource, &column.key) {
            None => Ok(None),
            Some(ResourceListColumnValue::DateTime(value)) => Ok(Some(*value)),
            Some(other) => Err(CLIError::critical(InternalError::new(format!(
                "List column '{}' expected date-time value but got {:?}",
                column.key, other
            )))),
        }
    }

    async fn search_resources(
        &self,
        selectors: &[kamu_resources::ResourceSelector],
    ) -> Result<Vec<ResourceSummaryView>, CLIError> {
        let search = async |pagination| {
            let response = self
                .resource_facade
                .search(SearchResourcesRequest {
                    selectors: selectors.to_vec(),
                    owner: self.owner.clone(),
                    targets: self.targets.clone(),
                    visibility: self.visibility,
                    pagination,
                })
                .await?;
            Ok(response.items)
        };

        if let Some(max_results) = self.max_results {
            search(PaginationOpts::from_max_results(max_results.get())).await
        } else {
            collect_all_pages(RESOURCE_PAGE_SIZE, search).await
        }
    }

    /// One listing path for every scope: `search` spans types, so a single-type
    /// scope is just a one-selector case rather than a separate operation.
    async fn load_resources(&self) -> Result<Vec<ResourceSummaryView>, CLIError> {
        let label_filter = self.label_filter.as_ref();

        let selectors = match &self.scope {
            ListResourcesScope::ByType(type_descriptor, query) => {
                selectors_for_type(&type_descriptor.schema, query.as_ref(), label_filter)
            }
            ListResourcesScope::Types(type_queries) => type_queries
                .iter()
                .flat_map(|(type_descriptor, query)| {
                    selectors_for_type(&type_descriptor.schema, query.as_ref(), label_filter)
                })
                .collect::<Vec<_>>(),
            ListResourcesScope::All(query) => any_type_selectors(query.as_ref(), label_filter),
        };

        let mut resources = self.search_resources(&selectors).await?;

        // A listing of deleted resources runs newest deletion first, so only
        // the live ones, which precede them, are sorted by name.
        let sorted_count = if self.visibility.includes_deleted() {
            resources
                .iter()
                .take_while(|resource| !Self::is_being_deleted_or_deleted(resource))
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
                Self::is_being_deleted_or_deleted(lhs).cmp(&Self::is_being_deleted_or_deleted(rhs))
            })
            .then_with(|| lhs.id.to_string().cmp(&rhs.id.to_string()))
    }

    fn is_being_deleted_or_deleted(resource: &ResourceSummaryView) -> bool {
        match resource.status.as_ref().and_then(|status| status.phase) {
            Some(ResourcePhase::Deleting | ResourcePhase::Deleted) => true,
            Some(
                ResourcePhase::Pending
                | ResourcePhase::Reconciling
                | ResourcePhase::Ready
                | ResourcePhase::Degraded
                | ResourcePhase::Failed,
            )
            | None => false,
        }
    }

    fn make_writer(
        &self,
        extra_columns: &[ResourceListColumnDescriptor],
    ) -> (Arc<Schema>, Box<dyn RecordsWriter>) {
        let schema = self.resource_schema(extra_columns);
        let records_format = self.resource_records_format(extra_columns);
        let writer = self
            .output_config
            .get_records_writer(&schema, records_format);

        (schema, writer)
    }

    fn generic_resource_arrays(
        &self,
        resources: &[ResourceSummaryView],
    ) -> Result<Vec<ArrayRef>, CLIError> {
        let mut columns: Vec<ArrayRef> = Vec::new();

        for column in self.generic_resource_columns() {
            columns.push(match column {
                ResourceGenericColumn::Name => Arc::new(StringArray::from(
                    resources
                        .iter()
                        .map(|resource| resource.name.to_string())
                        .collect::<Vec<_>>(),
                )),
                ResourceGenericColumn::Type => Arc::new(StringArray::from(
                    resources
                        .iter()
                        .map(|resource| {
                            resource_type_name(&resource.schema)
                                .map(|type_name| type_name.to_string())
                        })
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(CLIError::critical)?,
                )),
                ResourceGenericColumn::Id => Arc::new(StringArray::from(
                    resources
                        .iter()
                        .map(|resource| resource.id.to_string())
                        .collect::<Vec<_>>(),
                )),
                ResourceGenericColumn::Phase => Arc::new(StringArray::from(
                    resources
                        .iter()
                        .map(|resource| {
                            resource
                                .status
                                .as_ref()
                                .and_then(|status| status.phase.map(|phase| phase.to_string()))
                        })
                        .collect::<Vec<_>>(),
                )),
                ResourceGenericColumn::Updated => Arc::new(
                    TimestampMicrosecondArray::from(
                        resources
                            .iter()
                            .map(|resource| Some(resource.updated_at.timestamp_micros()))
                            .collect::<Vec<_>>(),
                    )
                    .with_timezone_utc(),
                ),
                ResourceGenericColumn::Description => Arc::new(StringArray::from(
                    resources
                        .iter()
                        .map(|resource| resource.description.clone())
                        .collect::<Vec<_>>(),
                )),
                ResourceGenericColumn::Generation => Arc::new(UInt64Array::from(
                    resources
                        .iter()
                        .map(|resource| resource.generation)
                        .collect::<Vec<_>>(),
                )),
                ResourceGenericColumn::ObservedGeneration => Arc::new(UInt64Array::from(
                    resources
                        .iter()
                        .map(|resource| {
                            resource
                                .status
                                .as_ref()
                                .and_then(|status| status.observed_generation)
                        })
                        .collect::<Vec<_>>(),
                )),
                ResourceGenericColumn::ObservedAt => Arc::new(
                    TimestampMicrosecondArray::from(
                        resources
                            .iter()
                            .map(|resource| {
                                resource.status.as_ref().and_then(|status| {
                                    status.observed_at.map(|t| t.timestamp_micros())
                                })
                            })
                            .collect::<Vec<_>>(),
                    )
                    .with_timezone_utc(),
                ),
                ResourceGenericColumn::ReconciledGeneration => Arc::new(UInt64Array::from(
                    resources
                        .iter()
                        .map(|resource| {
                            resource
                                .status
                                .as_ref()
                                .and_then(|status| status.reconciled_generation)
                        })
                        .collect::<Vec<_>>(),
                )),
                ResourceGenericColumn::ReconciledAt => Arc::new(
                    TimestampMicrosecondArray::from(
                        resources
                            .iter()
                            .map(|resource| {
                                resource.status.as_ref().and_then(|status| {
                                    status.reconciled_at.map(|t| t.timestamp_micros())
                                })
                            })
                            .collect::<Vec<_>>(),
                    )
                    .with_timezone_utc(),
                ),
                ResourceGenericColumn::Age => Arc::new(
                    TimestampMicrosecondArray::from(
                        resources
                            .iter()
                            .map(|resource| Some(resource.created_at.timestamp_micros()))
                            .collect::<Vec<_>>(),
                    )
                    .with_timezone_utc(),
                ),
            });
        }

        Ok(columns)
    }

    fn extra_resource_arrays(
        &self,
        resources: &[ResourceSummaryView],
        extra_columns: &[ResourceListColumnDescriptor],
    ) -> Result<Vec<ArrayRef>, CLIError> {
        let mut columns: Vec<ArrayRef> = Vec::new();

        for column in extra_columns {
            columns.push(match column.data_type {
                ResourceListColumnDataType::String => Arc::new(StringArray::from(
                    resources
                        .iter()
                        .map(|resource| Self::resource_column_string(resource, column))
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                ResourceListColumnDataType::UInt64 => Arc::new(UInt64Array::from(
                    resources
                        .iter()
                        .map(|resource| Self::resource_column_u64(resource, column))
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                ResourceListColumnDataType::Bool => Arc::new(BooleanArray::from(
                    resources
                        .iter()
                        .map(|resource| Self::resource_column_bool(resource, column))
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                ResourceListColumnDataType::DateTime => Arc::new(
                    resources
                        .iter()
                        .map(|resource| {
                            Ok(Self::resource_column_date_time(resource, column)?
                                .map(|time| time.timestamp_micros()))
                        })
                        .collect::<Result<TimestampMicrosecondArray, CLIError>>()?
                        .with_timezone_utc(),
                ),
            });
        }

        Ok(columns)
    }

    fn make_record_batch(
        &self,
        schema: Arc<Schema>,
        resources: &[ResourceSummaryView],
        extra_columns: &[ResourceListColumnDescriptor],
    ) -> Result<RecordBatch, CLIError> {
        let mut columns = self.generic_resource_arrays(resources)?;
        columns.extend(self.extra_resource_arrays(resources, extra_columns)?);

        Ok(RecordBatch::try_new(schema, columns).unwrap())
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
        let resources = self.load_resources().await?;
        let extra_columns = self.selected_resource_columns();
        let (schema, mut writer) = self.make_writer(&extra_columns);

        if self.output_config.format == OutputFormat::Table {
            self.resource_context_reporter
                .report_usage("Fetching resources from context", &self.resolved_context);
        }

        let records = self.make_record_batch(schema, &resources, &extra_columns)?;
        writer.write_batch(&records)?;
        writer.finish()?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What `kamu list` was asked to show.
///
/// Column shape follows the *arity* of the request, not its results: one type
/// keeps that type's own columns, more than one falls back to generic columns
/// plus `Type`. Letting the results decide would make the output schema depend
/// on the data, so the same command could emit different columns on different
/// days.
#[derive(Debug, Clone)]
pub enum ListResourcesScope {
    /// One type, optionally narrowed by a name pattern or exact ID.
    ByType(ResourceTypeDescriptor, Option<ResourceQuery>),
    /// Two or more named types, each with its own query.
    Types(Vec<(ResourceTypeDescriptor, Option<ResourceQuery>)>),
    /// Every type, optionally narrowed by one query applying to all.
    All(Option<ResourceQuery>),
}

impl ListResourcesScope {
    /// Whether the generic column set applies (`Type` column, no per-type
    /// columns).
    pub(crate) fn is_generic(&self) -> bool {
        !matches!(self, Self::ByType(..))
    }

    /// Ids find resources in any state, so a scope of ids alone includes
    /// deleted ones; any other scope follows the requested visibility.
    pub(crate) fn effective_visibility(&self, requested: ResourceVisibility) -> ResourceVisibility {
        let only_ids = match self {
            Self::ByType(_, query) | Self::All(query) => Self::is_id_query(query.as_ref()),
            Self::Types(type_queries) => type_queries
                .iter()
                .all(|(_, query)| Self::is_id_query(query.as_ref())),
        };

        if only_ids {
            requested.of_ids()
        } else {
            requested
        }
    }

    fn is_id_query(query: Option<&ResourceQuery>) -> bool {
        match query {
            Some(ResourceQuery::ExactIds(_)) => true,
            Some(ResourceQuery::ExactNames(_) | ResourceQuery::NamePattern(_)) | None => false,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResourceGenericColumn {
    Name,
    Type,
    Id,
    Phase,
    Updated,
    Description,
    Generation,
    ObservedGeneration,
    ObservedAt,
    ReconciledGeneration,
    ReconciledAt,
    Age,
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
    use kamu_resources::{ResourceID, ResourceStatusSummaryView};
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

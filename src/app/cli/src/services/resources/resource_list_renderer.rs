// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::{DateTime, Utc};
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
    ResourceListColumnDataType,
    ResourceListColumnDescriptor,
    ResourceListColumnValue,
    ResourceListColumnVisibility,
    ResourceSummaryView,
    resource_type_name,
};

use crate::CLIError;
use crate::output::{humanize_quantity, humanize_relative_date};
use crate::records_writers::{ColumnFormat, RecordsFormat};
use crate::resources::ListResourcesScope;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Turns resources into the rows of a `kamu list`, whose columns follow from
/// what was asked for, not from what was found
pub struct ResourceListRenderer {
    scope: ListResourcesScope,
    detail_level: u8,
}

impl ResourceListRenderer {
    pub fn new(scope: ListResourcesScope, detail_level: u8) -> Self {
        Self {
            scope,
            detail_level,
        }
    }

    fn generic_columns(&self) -> Vec<ResourceGenericColumn> {
        let mut columns = vec![ResourceGenericColumn::Name];

        if self.scope.is_generic() {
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

    fn type_columns(&self) -> Vec<ResourceListColumnDescriptor> {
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

    pub fn schema(&self) -> Arc<Schema> {
        let tz = Some(Arc::from("+00:00"));
        let mut fields = Vec::new();

        for column in self.generic_columns() {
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

        for column in self.type_columns() {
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

    pub fn records_format(&self) -> RecordsFormat {
        let mut column_formats = Vec::new();

        for column in self.generic_columns() {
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
                    .with_value_fmt_t(humanize_relative_date),
                ResourceGenericColumn::Generation
                | ResourceGenericColumn::ObservedGeneration
                | ResourceGenericColumn::ReconciledGeneration => ColumnFormat::new()
                    .with_style_spec("r")
                    .with_value_fmt_t(humanize_quantity),
            });
        }

        for column in self.type_columns() {
            column_formats.push(match column.data_type {
                ResourceListColumnDataType::String => ColumnFormat::new().with_style_spec("l"),
                ResourceListColumnDataType::UInt64 => ColumnFormat::new()
                    .with_style_spec("r")
                    .with_value_fmt_t(humanize_quantity),
                ResourceListColumnDataType::Bool => ColumnFormat::new().with_style_spec("c"),
                ResourceListColumnDataType::DateTime => ColumnFormat::new()
                    .with_style_spec("c")
                    .with_value_fmt_t(humanize_relative_date),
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

    fn generic_resource_arrays(
        &self,
        resources: &[ResourceSummaryView],
    ) -> Result<Vec<ArrayRef>, CLIError> {
        let mut columns: Vec<ArrayRef> = Vec::new();

        for column in self.generic_columns() {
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
    ) -> Result<Vec<ArrayRef>, CLIError> {
        let mut columns: Vec<ArrayRef> = Vec::new();

        for column in self.type_columns() {
            columns.push(match column.data_type {
                ResourceListColumnDataType::String => Arc::new(StringArray::from(
                    resources
                        .iter()
                        .map(|resource| Self::resource_column_string(resource, &column))
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                ResourceListColumnDataType::UInt64 => Arc::new(UInt64Array::from(
                    resources
                        .iter()
                        .map(|resource| Self::resource_column_u64(resource, &column))
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                ResourceListColumnDataType::Bool => Arc::new(BooleanArray::from(
                    resources
                        .iter()
                        .map(|resource| Self::resource_column_bool(resource, &column))
                        .collect::<Result<Vec<_>, _>>()?,
                )),
                ResourceListColumnDataType::DateTime => Arc::new(
                    resources
                        .iter()
                        .map(|resource| {
                            Ok(Self::resource_column_date_time(resource, &column)?
                                .map(|time| time.timestamp_micros()))
                        })
                        .collect::<Result<TimestampMicrosecondArray, CLIError>>()?
                        .with_timezone_utc(),
                ),
            });
        }

        Ok(columns)
    }

    pub fn record_batch(&self, resources: &[ResourceSummaryView]) -> Result<RecordBatch, CLIError> {
        let mut columns = self.generic_resource_arrays(resources)?;
        columns.extend(self.extra_resource_arrays(resources)?);

        Ok(RecordBatch::try_new(self.schema(), columns).unwrap())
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

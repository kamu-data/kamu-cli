// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::AccountHandle;
use kamu_auth_rebac::RebacDatasetRefUnresolvedError;
use kamu_molecule_domain::{
    molecule_activity_search_schema as activity_schema,
    molecule_search_schema_common as molecule_schema,
    *,
};
use kamu_search::*;

use crate::MoleculeGlobalDataRoomActivitiesService;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const LATEST_EVENT_TIME_COLUMN: &str = "latest_event_time";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn MoleculeViewProjectsLatestFileActivityUseCase)]
pub struct MoleculeViewProjectsLatestFileActivityUseCaseImpl {
    catalog: dill::Catalog,
    global_data_room_activities_service: Arc<dyn MoleculeGlobalDataRoomActivitiesService>,
    search_service: Arc<dyn SearchService>,
}

impl MoleculeViewProjectsLatestFileActivityUseCaseImpl {
    async fn latest_event_times_from_search(
        &self,
        molecule_subject: &AccountHandle,
        ocl_ids: &[OclId],
    ) -> Result<HashMap<OclId, DateTime<Utc>>, MoleculeViewProjectsLatestFileActivityError> {
        let ctx = SearchContext {
            catalog: &self.catalog,
            security: SearchSecurityContext::Restricted {
                current_principal_ids: vec![molecule_subject.did.to_string()],
            },
        };

        // Every document of the activity index is a file activity: announcements
        // live in an index of their own
        let response = self
            .search_service
            .group_max_search(
                ctx,
                GroupMaxSearchRequest {
                    entity_schemas: vec![activity_schema::SCHEMA_NAME],
                    filter: Some(field_in_str(
                        molecule_schema::fields::OCL_ID,
                        ocl_ids.iter().map(OclId::to_string),
                    )),
                    group_by: molecule_schema::fields::OCL_ID,
                    max_of: molecule_schema::fields::EVENT_TIME,
                    // The index keeps event times in milliseconds; among events within one
                    // millisecond, the later write has the higher offset
                    tie_breaker: Some(activity_schema::fields::OFFSET),
                    max_groups: ocl_ids.len(),
                },
            )
            .await
            .int_err()?;

        response
            .groups
            .into_iter()
            .map(|group| {
                let ocl_id = OclId::try_new(group.key).int_err()?;
                let max_value = group.max_value.as_str().ok_or_else(|| {
                    InternalError::new(format!(
                        "No latest event time in the aggregation of project [{ocl_id}]"
                    ))
                })?;
                Ok((ocl_id, Self::parse_event_time(max_value)?))
            })
            .collect()
    }

    async fn latest_event_times_from_source(
        &self,
        molecule_subject: &AccountHandle,
        ocl_ids: &[OclId],
    ) -> Result<HashMap<OclId, DateTime<Utc>>, MoleculeViewProjectsLatestFileActivityError> {
        // Get read access to global activities dataset
        let data_room_activities_reader = match self
            .global_data_room_activities_service
            .reader(&molecule_subject.name)
            .await
        {
            Ok(reader) => reader,

            // No activities dataset yet: no project has file activity
            Err(RebacDatasetRefUnresolvedError::NotFound(_)) => return Ok(HashMap::new()),

            Err(e) => {
                return Err(MoleculeDatasetErrorExt::adapt::<
                    MoleculeViewProjectsLatestFileActivityError,
                >(e));
            }
        };

        // Load raw ledger DF; as in the global activity listing, every record is an
        // activity
        let maybe_df = data_room_activities_reader
            .raw_ledger_data_frame()
            .await
            .map_err(
                MoleculeDatasetErrorExt::adapt::<MoleculeViewProjectsLatestFileActivityError>,
            )?;

        let Some(df) = maybe_df else {
            return Ok(HashMap::new());
        };

        use datafusion::functions_aggregate::expr_fn::max;
        use datafusion::logical_expr::{col, lit};

        let df = df
            .filter(
                col(molecule_schema::fields::OCL_ID).in_list(
                    ocl_ids
                        .iter()
                        .map(|ocl_id| lit(ocl_id.to_string()))
                        .collect(),
                    false,
                ),
            )
            .int_err()?
            .aggregate(
                vec![col(molecule_schema::fields::OCL_ID)],
                vec![max(col(molecule_schema::fields::EVENT_TIME)).alias(LATEST_EVENT_TIME_COLUMN)],
            )
            .int_err()?;

        let records = df.collect_json_aos().await.int_err()?;

        records
            .into_iter()
            .map(|record| {
                let ocl_id = Self::string_column(&record, molecule_schema::fields::OCL_ID)?;
                let latest_event_time = Self::string_column(&record, LATEST_EVENT_TIME_COLUMN)?;
                Ok((
                    OclId::try_new(ocl_id.to_string()).int_err()?,
                    Self::parse_event_time(latest_event_time)?,
                ))
            })
            .collect()
    }

    fn string_column<'a>(
        record: &'a serde_json::Value,
        column: &str,
    ) -> Result<&'a str, InternalError> {
        record[column].as_str().ok_or_else(|| {
            InternalError::new(format!("Missing string column [{column}]: {record}"))
        })
    }

    fn parse_event_time(value: &str) -> Result<DateTime<Utc>, InternalError> {
        Ok(DateTime::parse_from_rfc3339(value)
            .int_err()?
            .with_timezone(&Utc))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl MoleculeViewProjectsLatestFileActivityUseCase
    for MoleculeViewProjectsLatestFileActivityUseCaseImpl
{
    #[tracing::instrument(level = "debug", name = MoleculeViewProjectsLatestFileActivityUseCaseImpl_execute, skip_all, fields(?mode, num_ocl_ids = ocl_ids.len()))]
    async fn execute(
        &self,
        molecule_subject: &AccountHandle,
        mode: MoleculeViewGlobalActivitiesMode,
        ocl_ids: &[OclId],
    ) -> Result<HashMap<OclId, DateTime<Utc>>, MoleculeViewProjectsLatestFileActivityError> {
        if ocl_ids.is_empty() {
            return Ok(HashMap::new());
        }

        match mode {
            MoleculeViewGlobalActivitiesMode::LatestProjection => {
                self.latest_event_times_from_search(molecule_subject, ocl_ids)
                    .await
            }
            MoleculeViewGlobalActivitiesMode::LatestSource => {
                self.latest_event_times_from_source(molecule_subject, ocl_ids)
                    .await
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

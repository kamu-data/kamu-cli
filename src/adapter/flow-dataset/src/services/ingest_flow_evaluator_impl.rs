// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::{ErrorIntoInternal, InternalError};
use kamu_core::{PollingIngestPlanError, PollingIngestPlanner, ScanMetadataError};
use kamu_datasets::{DatasetRegistry, DatasetRegistryExt};

use crate::IngestFlowEvaluator;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn IngestFlowEvaluator)]
pub struct IngestFlowEvaluatorImpl {
    dataset_registry: Arc<dyn DatasetRegistry>,
    polling_ingest_planner: Arc<dyn PollingIngestPlanner>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl IngestFlowEvaluator for IngestFlowEvaluatorImpl {
    async fn is_source_uncacheable(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<bool, InternalError> {
        let Some(target) = self
            .dataset_registry
            .try_get_dataset_by_ref(&dataset_id.as_local_ref())
            .await?
        else {
            return Ok(false);
        };

        match self.polling_ingest_planner.plan_ingest(target).await {
            Ok(plan) => Ok(plan.is_uncacheable()),
            Err(
                PollingIngestPlanError::SourceNotDefined(_)
                | PollingIngestPlanError::ScanMetadata(ScanMetadataError::SourceNotFound(_)),
            ) => Ok(false),
            Err(
                e @ (PollingIngestPlanError::ScanMetadata(
                    ScanMetadataError::HeadNotFound(_) | ScanMetadataError::Internal(_),
                )
                | PollingIngestPlanError::Internal(_)),
            ) => Err(e.int_err()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

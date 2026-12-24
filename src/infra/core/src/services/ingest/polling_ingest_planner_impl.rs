// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_core::*;
use kamu_datasets::ResolvedDataset;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn PollingIngestPlanner)]
pub struct PollingIngestPlannerImpl {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl PollingIngestPlanner for PollingIngestPlannerImpl {
    #[tracing::instrument(name = PollingIngestPlannerImpl_plan_ingest, level = "debug", skip_all, fields(target=%target.get_handle()))]
    async fn plan_ingest(
        &self,
        target: ResolvedDataset,
    ) -> Result<PollingIngestPlan, PollingIngestPlanError> {
        // Building the metadata state panics on a derivative. A root without a
        // polling source passes it, and is refused when the plan is built
        if target.get_kind() != odf::DatasetKind::Root {
            return Err(PollingSourceNotDefinedError {
                dataset_handle: target.get_handle().clone(),
            }
            .into());
        }

        let metadata_state =
            DataWriterMetadataState::build(target.clone(), &odf::BlockRef::Head, None, None)
                .await?;

        Ok(PollingIngestPlan::new(
            target.get_handle(),
            Box::new(metadata_state),
        )?)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

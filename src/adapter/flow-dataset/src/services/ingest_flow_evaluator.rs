// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg_attr(feature = "testing", mockall::automock)]
#[async_trait::async_trait]
pub trait IngestFlowEvaluator: Send + Sync {
    /// Whether the next ingest at the current head of the dataset would skip its
    /// source as [uncacheable](kamu_core::PollingIngestPlan::is_uncacheable).
    /// A dataset that was deleted or has no polling source any more would not
    async fn is_source_uncacheable(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<bool, InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

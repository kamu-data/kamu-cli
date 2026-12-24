// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use job_hooks::{JobAttempt, JobError, JobHookError};
use kamu_datasets::DatasetPermissionError;
use thiserror::Error;

use crate::{
    DataWriterMetadataState,
    PollingIngestError,
    PollingIngestListener,
    PollingIngestOptions,
    PollingIngestPlanError,
    PollingIngestPlanPayload,
    PollingIngestResult,
    map_set_chain_ref_error,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs one polling ingest iteration of one dataset. In a short transaction it
/// authorizes the ingest for the acting principal, plans it and resolves the
/// dataset's environment variables; it fetches and stages data with no
/// transaction open, and moves `HEAD` with a compare-and-swap in another one.
///
/// It calls the hooks of `attempt` in both transactions. It always plans at the
/// current head and ignores a stored plan of `attempt`
#[async_trait::async_trait]
pub trait PollingIngestJob: Send + Sync {
    /// `maybe_continuation` is the writer state the previous iteration of the
    /// same ingest ended with; the iteration starts from it instead of
    /// scanning the metadata again
    async fn run(
        &self,
        target: &odf::DatasetHandle,
        options: PollingIngestOptions,
        maybe_continuation: Option<Box<DataWriterMetadataState>>,
        maybe_listener: Option<Arc<dyn PollingIngestListener>>,
        attempt: PollingIngestJobAttempt<'_>,
    ) -> Result<PollingIngestResult, PollingIngestJobError>;
}

pub type PollingIngestJobAttempt<'a> =
    JobAttempt<'a, PollingIngestPlanPayload, PollingIngestResult>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum PollingIngestJobError {
    /// The dataset does not exist, or no longer does
    #[error(transparent)]
    NotFound(#[from] odf::DatasetNotFoundError),

    /// The principal may not ingest into the dataset or move its `HEAD`
    #[error(transparent)]
    Access(
        #[from]
        #[backtrace]
        odf::AccessError,
    ),

    #[error(transparent)]
    Planning(
        #[from]
        #[backtrace]
        PollingIngestPlanError,
    ),

    #[error(transparent)]
    Ingest(
        #[from]
        #[backtrace]
        PollingIngestError,
    ),

    /// `HEAD` moved since planning; nothing was committed
    #[error(transparent)]
    RefCASFailed(#[from] odf::dataset::RefCASError),

    /// A hook of the attempt ended the job; nothing was committed
    #[error(transparent)]
    Hook(#[from] JobHookError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl JobError for PollingIngestJobError {
    fn hook_error(&self) -> Option<&JobHookError> {
        if let Self::Hook(e) = self {
            Some(e)
        } else {
            None
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<DatasetPermissionError> for PollingIngestJobError {
    fn from(v: DatasetPermissionError) -> Self {
        v.into_error()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<odf::dataset::SetChainRefError> for PollingIngestJobError {
    fn from(v: odf::dataset::SetChainRefError) -> Self {
        map_set_chain_ref_error(v)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

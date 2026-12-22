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

use crate::{SyncError, SyncListener, SyncOptions, SyncResult, SyncToPlanPayload};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Pushes one local dataset to a remote destination. In a short transaction
/// it authorizes reading the dataset for the acting principal and resolves
/// the source and the destination; it transfers with no transaction open, and
/// the destination commits by a compare-and-swap of its head where it
/// supports one.
///
/// It follows the stored plan of `attempt`: it pushes the head of that plan,
/// reports a push that an earlier attempt completed as its own, and fails when
/// the destination is at any other head than planned. The `on_planned` hook runs
/// before the transfer, in a transaction of its own, unless the destination
/// already has the head. `on_commit` is never called, as no transaction of this
/// node covers the commit
#[async_trait::async_trait]
pub trait SyncToJob: Send + Sync {
    async fn run(
        &self,
        src: &odf::DatasetHandle,
        dst: odf::DatasetRefRemote,
        dst_access: &odf::dataset::RemoteAccess,
        options: SyncOptions,
        maybe_listener: Option<Arc<dyn SyncListener>>,
        attempt: SyncToJobAttempt<'_>,
    ) -> Result<SyncResult, SyncToJobError>;
}

pub type SyncToJobAttempt<'a> = JobAttempt<'a, SyncToPlanPayload, SyncResult>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum SyncToJobError {
    /// The source does not exist, or the principal may not read it: the same
    /// for both. The remote's missing dataset is a [`SyncError`]
    #[error(transparent)]
    SourceNotFound(odf::DatasetNotFoundError),

    /// The principal may not push the source. A refusal by the remote is a
    /// [`SyncError::Access`]
    #[error(transparent)]
    Access(odf::AccessError),

    #[error(transparent)]
    Sync(
        #[from]
        #[backtrace]
        SyncError,
    ),

    /// A hook of the attempt ended the job; nothing was transferred
    #[error(transparent)]
    Hook(#[from] JobHookError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl JobError for SyncToJobError {
    fn hook_error(&self) -> Option<&JobHookError> {
        if let Self::Hook(e) = self {
            Some(e)
        } else {
            None
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<DatasetPermissionError> for SyncToJobError {
    fn from(v: DatasetPermissionError) -> Self {
        use DatasetPermissionError as E;

        match v {
            E::NotFound(e) => Self::SourceNotFound(e),
            E::Access(e) => Self::Access(e),
            E::Internal(e) => Self::Sync(SyncError::Internal(e)),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<odf::DatasetNotFoundError> for SyncToJobError {
    fn from(v: odf::DatasetNotFoundError) -> Self {
        Self::SourceNotFound(v)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<InternalError> for SyncToJobError {
    fn from(v: InternalError) -> Self {
        Self::Sync(SyncError::Internal(v))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

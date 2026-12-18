// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use thiserror::Error;

use crate::ScanMetadataError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum PollingIngestPlanError {
    #[error(transparent)]
    SourceNotDefined(
        #[from]
        #[backtrace]
        PollingSourceNotDefinedError,
    ),
    #[error(transparent)]
    ScanMetadata(
        #[from]
        #[backtrace]
        ScanMetadataError,
    ),
    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

impl PollingIngestPlanError {
    /// Whether planning again could succeed. A dataset without a polling
    /// source needs a change of metadata first.
    pub fn is_recoverable(&self) -> bool {
        match self {
            Self::SourceNotDefined(_) => false,
            Self::ScanMetadata(e) => e.is_recoverable(),
            Self::Internal(_) => true,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
#[error("Dataset {dataset_handle} does not define a polling source")]
pub struct PollingSourceNotDefinedError {
    pub dataset_handle: odf::DatasetHandle,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

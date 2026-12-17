// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_resources_facade::{BatchResourceError, ListResourcesError};

use crate::CLIError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why a [`crate::Watched`] could not be read
#[derive(Debug)]
pub(crate) enum WatchedReadError {
    /// The caller is unknown, such as after their token expired, or not allowed
    /// to read
    AccessRefused(CLIError),
    Failed(CLIError),
}

impl From<CLIError> for WatchedReadError {
    fn from(err: CLIError) -> Self {
        Self::Failed(err)
    }
}

impl From<InternalError> for WatchedReadError {
    fn from(err: InternalError) -> Self {
        Self::Failed(err.into())
    }
}

impl From<BatchResourceError> for WatchedReadError {
    fn from(err: BatchResourceError) -> Self {
        if err.is_access_refused() {
            Self::AccessRefused(err.into())
        } else {
            Self::Failed(err.into())
        }
    }
}

impl From<ListResourcesError> for WatchedReadError {
    fn from(err: ListResourcesError) -> Self {
        if err.is_access_refused() {
            Self::AccessRefused(err.into())
        } else {
            Self::Failed(err.into())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

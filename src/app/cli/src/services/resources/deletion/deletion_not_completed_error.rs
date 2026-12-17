// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use setty::types::DurationString;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub(crate) enum DeletionNotCompletedError {
    #[error("Still being deleted after {timeout}: {resources}. The deletion goes on")]
    TimedOut {
        resources: String,
        timeout: DurationString,
    },

    #[error("Still being deleted: {resources}")]
    InLocalWorkspace { resources: String },

    #[error(
        "Cannot confirm that the deletion completed: {resources}. Either it did and the resource \
         was purged, or you can no longer read the resource"
    )]
    Unconfirmed { resources: String },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

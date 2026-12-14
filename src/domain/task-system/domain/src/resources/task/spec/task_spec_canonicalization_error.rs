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

/// Why a task spec has no stored form on this node
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TaskSpecCanonicalizationError {
    #[error("serviceAccount is not supported yet")]
    ServiceAccountNotSupported,

    #[error("task kind '{kind}' is not supported yet")]
    KindNotSupported { kind: &'static str },

    #[error("a probe's duration must be at most {max}")]
    ProbeDurationTooLong { max: DurationString },

    #[error("a probe's concurrencyKey must be at most {max_chars} characters")]
    ProbeConcurrencyKeyTooLong { max_chars: usize },
}

impl TaskSpecCanonicalizationError {
    /// The stored service account: none, as none can be resolved yet
    pub(crate) fn check_no_service_account(
        given: bool,
    ) -> Result<Option<odf::metadata::auth::PrincipalHandle>, Self> {
        if given {
            Err(Self::ServiceAccountNotSupported)
        } else {
            Ok(None)
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

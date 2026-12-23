// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why a task spec has no stored form on this node
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TaskSpecCanonicalizationError {
    #[error("serviceAccount is not supported yet")]
    ServiceAccountNotSupported,

    #[error("task kind '{kind}' is not supported yet")]
    KindNotSupported { kind: String },

    /// A rule of the kind; the message names it
    #[error("{0}")]
    Refused(String),
}

impl TaskSpecCanonicalizationError {
    pub fn refused(message: impl Into<String>) -> Self {
        Self::Refused(message.into())
    }
}

/// Fields that do not read as the kind's
impl From<serde_json::Error> for TaskSpecCanonicalizationError {
    fn from(error: serde_json::Error) -> Self {
        Self::Refused(error.to_string())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

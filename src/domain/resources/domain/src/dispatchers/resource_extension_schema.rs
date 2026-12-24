// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::{ResourceSchemaId, TypeUri};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ResourceExtensionKind {
    Label,
    Annotation,
    Condition,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ResourceExtensionScope {
    AnyResource,
    ResourceContext {
        authority: String,
        context: String,
        version: Option<String>,
    },
    ResourceType {
        schema: ResourceSchemaId,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct ResourceExtensionSchemaMeta {
    pub schema_id: &'static str,
    pub kind: ResourceExtensionKind,
    /// JSON schema of a Kamu-defined extension. `None` for one defined by ODF,
    /// whose schema lives in the ODF spec
    pub document: Option<&'static str>,
    pub applications: &'static [ResourceExtensionApplicationMeta],
    /// Declared by every condition schema and by no other kind
    pub condition: Option<ResourceConditionSchemaMeta>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The limit of a condition whose schema declares none
pub const RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE: usize = 16 * 1024;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How a condition may be written and reported. Kamu declares it at
/// registration, so it also covers conditions whose schema ODF publishes
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ResourceConditionSchemaMeta {
    /// Whether a `StatusUpdated` lifecycle message carries the condition's new
    /// value. Otherwise the message names only its key
    pub carried: bool,
    /// The most bytes the condition's value may take as compact JSON. Every
    /// status event stores the whole status, so each write is checked against
    /// it; loading never is. `None` means
    /// [`RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE`]
    pub max_serialized_size: Option<usize>,
}

impl ResourceConditionSchemaMeta {
    pub fn max_serialized_size(&self) -> usize {
        self.max_serialized_size
            .unwrap_or(RESOURCE_CONDITION_DEFAULT_MAX_SERIALIZED_SIZE)
    }

    /// Checks the value written under `key` against the condition's limit
    pub fn check_serialized_size(
        &self,
        key: &TypeUri,
        value: &serde_json::Value,
    ) -> Result<(), ResourceConditionTooLargeError> {
        let size = value.to_string().len();
        let limit = self.max_serialized_size();
        if size > limit {
            return Err(ResourceConditionTooLargeError {
                key: key.clone(),
                size,
                limit,
            });
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
#[error("condition '{key}' takes {size} bytes, more than its limit of {limit}")]
pub struct ResourceConditionTooLargeError {
    pub key: TypeUri,
    pub size: usize,
    pub limit: usize,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct ResourceExtensionApplicationMeta {
    pub scope: ResourceExtensionScopeMeta,
    pub preferred_name: Option<&'static str>,
    pub aliases: &'static [&'static str],
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Copy, Clone)]
pub enum ResourceExtensionScopeMeta {
    AnyResource,
    ResourceContext {
        authority: &'static str,
        context: &'static str,
        version: Option<&'static str>,
    },
    ResourceType {
        schema: &'static str,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
#[error("{message}")]
pub struct ResourceExtensionValueError {
    message: String,
}

impl ResourceExtensionValueError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn from_error(error: impl std::error::Error) -> Self {
        Self::new(error.to_string())
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

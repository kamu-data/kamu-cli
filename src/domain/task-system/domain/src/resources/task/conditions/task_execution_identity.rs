// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use odf::metadata::resources::{ResourceConditionType, ResourceExtensionType};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_URI: &str =
    "https://kamu.dev/schemas/tasks/v1alpha1/TaskExecutionIdentity";
pub const TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_DOC: &str =
    include_str!("../../../../../schemas/tasks/v1alpha1/TaskExecutionIdentity.json");

/// The principal a task executes as, resolved by the task controller at
/// admission. Never writable through apply, and never changed once set.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TaskExecutionIdentity {
    #[serde_as(as = "odf::metadata::serde::yaml::auth::PrincipalHandle")]
    pub principal: odf::metadata::auth::PrincipalHandle,
}

impl ResourceExtensionType for TaskExecutionIdentity {
    fn type_uri_str() -> &'static str {
        TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_URI
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        serde_json::to_value(self)
    }

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }
}

impl ResourceConditionType for TaskExecutionIdentity {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use crate::TaskSpecCanonicalizationError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Fields every task kind accepts, in the stored form
#[serde_as]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TaskSpecCommon {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde_as(as = "Option<odf::metadata::serde::yaml::auth::PrincipalHandle>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account: Option<odf::metadata::auth::PrincipalHandle>,
    #[serde_as(as = "Option<odf::metadata::serde::yaml::tasks::NoOpBehavior>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_no_op: Option<odf::metadata::tasks::NoOpBehavior>,
    #[serde_as(as = "Option<odf::metadata::serde::yaml::tasks::FailureBehavior>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<odf::metadata::tasks::FailureBehavior>,
}

impl TaskSpecCommon {
    /// The names of the common fields, as a spec writes them
    pub(crate) const FIELDS: [&'static str; 4] = ["name", "serviceAccount", "onNoOp", "onFailure"];

    /// Refuses a service account, which cannot be resolved yet, and fills the
    /// defaults
    pub fn canonicalized(mut self) -> Result<Self, TaskSpecCanonicalizationError> {
        if self.service_account.is_some() {
            return Err(TaskSpecCanonicalizationError::ServiceAccountNotSupported);
        }
        self.on_no_op
            .get_or_insert(odf::metadata::tasks::NoOpBehavior::Continue);
        self.on_failure
            .get_or_insert(odf::metadata::tasks::FailureBehavior::Fail);
        Ok(self)
    }

    /// Whether [`Self::canonicalized`] would change nothing
    pub(crate) fn is_canonical(&self) -> bool {
        self.clone().canonicalized().as_ref() == Ok(self)
    }

    /// Takes the common fields out of the fields of a spec and reads them
    pub(crate) fn take_from(
        fields: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, serde_json::Error> {
        serde_json::from_value(serde_json::Value::Object(Self::take_fields(fields)))
    }

    /// Takes the common fields out of the fields of a spec, in either form
    pub(crate) fn take_fields(
        fields: &mut serde_json::Map<String, serde_json::Value>,
    ) -> serde_json::Map<String, serde_json::Value> {
        Self::FIELDS
            .into_iter()
            .filter_map(|key| fields.remove(key).map(|value| (key.to_string(), value)))
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Fields every task kind accepts, as a manifest gives them
#[serde_as]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TaskSpecCommonInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde_as(
        as = "Option<odf::metadata::serde::yaml::StructOrString<odf::metadata::serde::yaml::auth::PrincipalRef>>"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account: Option<odf::metadata::auth::PrincipalRef>,
    #[serde_as(as = "Option<odf::metadata::serde::yaml::tasks::NoOpBehavior>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_no_op: Option<odf::metadata::tasks::NoOpBehavior>,
    #[serde_as(as = "Option<odf::metadata::serde::yaml::tasks::FailureBehavior>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_failure: Option<odf::metadata::tasks::FailureBehavior>,
}

impl TaskSpecCommonInput {
    /// The stored form, before its defaults are filled
    pub fn into_unresolved(self) -> Result<TaskSpecCommon, TaskSpecCanonicalizationError> {
        let Self {
            name,
            service_account,
            on_no_op,
            on_failure,
        } = self;
        if service_account.is_some() {
            return Err(TaskSpecCanonicalizationError::ServiceAccountNotSupported);
        }
        Ok(TaskSpecCommon {
            name,
            service_account: None,
            on_no_op,
            on_failure,
        })
    }

    /// Takes the common fields out of the fields of a manifest and reads them
    pub(crate) fn take_from(
        fields: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, serde_json::Error> {
        serde_json::from_value(serde_json::Value::Object(TaskSpecCommon::take_fields(
            fields,
        )))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

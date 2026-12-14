// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::de::DeserializeOwned;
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
    pub(crate) fn into_unresolved(self) -> Result<TaskSpecCommon, TaskSpecCanonicalizationError> {
        let Self {
            name,
            service_account,
            on_no_op,
            on_failure,
        } = self;
        Ok(TaskSpecCommon {
            name,
            service_account: TaskSpecCanonicalizationError::check_no_service_account(
                service_account.is_some(),
            )?,
            on_no_op,
            on_failure,
        })
    }
}

impl TaskSpecCommon {
    pub(crate) fn canonicalized(mut self) -> Result<Self, TaskSpecCanonicalizationError> {
        TaskSpecCanonicalizationError::check_no_service_account(self.service_account.is_some())?;
        fill_common_defaults(&mut self.on_no_op, &mut self.on_failure);
        Ok(self)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Fills the defaults of the fields every task kind has
pub(crate) fn fill_common_defaults(
    on_no_op: &mut Option<odf::metadata::tasks::NoOpBehavior>,
    on_failure: &mut Option<odf::metadata::tasks::FailureBehavior>,
) {
    on_no_op.get_or_insert(odf::metadata::tasks::NoOpBehavior::Continue);
    on_failure.get_or_insert(odf::metadata::tasks::FailureBehavior::Fail);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A Kamu task kind: the common fields and the kind's own parameters, written
/// side by side with `kind`, without a nesting level
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KamuTaskSpec<C, P> {
    pub common: C,
    pub params: P,
}

impl<C, P> KamuTaskSpec<C, P>
where
    C: Serialize + DeserializeOwned,
    P: Serialize + DeserializeOwned,
{
    const COMMON_FIELDS: [&'static str; 4] = ["name", "serviceAccount", "onNoOp", "onFailure"];

    /// Reads the fields of a spec whose `kind` was already taken out
    pub(crate) fn from_fields(
        mut fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, serde_json::Error> {
        let mut common = serde_json::Map::new();
        for key in Self::COMMON_FIELDS {
            if let Some(value) = fields.remove(key) {
                common.insert(key.to_string(), value);
            }
        }
        Ok(Self {
            common: serde_json::from_value(serde_json::Value::Object(common))?,
            params: serde_json::from_value(serde_json::Value::Object(fields))?,
        })
    }

    pub(crate) fn to_fields(
        &self,
        kind: &str,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        use serde::ser::Error as _;

        let mut fields = serde_json::Map::new();
        fields.insert("kind".to_string(), kind.into());
        for part in [
            serde_json::to_value(&self.common)?,
            serde_json::to_value(&self.params)?,
        ] {
            let serde_json::Value::Object(part) = part else {
                return Err(serde_json::Error::custom(
                    "task spec fields must form an object",
                ));
            };
            fields.extend(part);
        }
        Ok(fields)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

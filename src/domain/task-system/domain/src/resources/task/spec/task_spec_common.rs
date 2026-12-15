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
    pub(crate) fn canonicalized(mut self) -> Result<Self, TaskSpecCanonicalizationError> {
        Self::check_no_service_account(self.service_account.is_some())?;
        Self::fill_defaults(&mut self.on_no_op, &mut self.on_failure);
        Ok(self)
    }

    /// The stored service account: none, as none can be resolved yet
    pub(crate) fn check_no_service_account(
        given: bool,
    ) -> Result<Option<odf::metadata::auth::PrincipalHandle>, TaskSpecCanonicalizationError> {
        if given {
            Err(TaskSpecCanonicalizationError::ServiceAccountNotSupported)
        } else {
            Ok(None)
        }
    }

    /// Fills the defaults of the fields every task kind has
    pub(crate) fn fill_defaults(
        on_no_op: &mut Option<odf::metadata::tasks::NoOpBehavior>,
        on_failure: &mut Option<odf::metadata::tasks::FailureBehavior>,
    ) {
        on_no_op.get_or_insert(odf::metadata::tasks::NoOpBehavior::Continue);
        on_failure.get_or_insert(odf::metadata::tasks::FailureBehavior::Fail);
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
    pub(crate) fn into_unresolved(self) -> Result<TaskSpecCommon, TaskSpecCanonicalizationError> {
        let Self {
            name,
            service_account,
            on_no_op,
            on_failure,
        } = self;
        Ok(TaskSpecCommon {
            name,
            service_account: TaskSpecCommon::check_no_service_account(service_account.is_some())?,
            on_no_op,
            on_failure,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use serde::Serialize;
use serde::de::DeserializeOwned;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Conversions of typed payloads, JSON objects naming their schema in `kind`,
/// to and from the open conditions they are stored in
pub struct TaskPayload;

impl TaskPayload {
    const RESULT_FIELD: &'static str = "result";

    pub fn to_plan(
        payload: &impl Serialize,
    ) -> Result<odf::metadata::tasks::TaskPlan, serde_json::Error> {
        let entries = Self::to_entries(payload)?;
        Ok(odf::metadata::tasks::TaskPlan { entries })
    }

    pub fn from_plan<P: DeserializeOwned>(
        plan: odf::metadata::tasks::TaskPlan,
    ) -> Result<P, serde_json::Error> {
        serde_json::from_value(serde_json::Value::Object(
            plan.entries.into_iter().collect(),
        ))
    }

    /// The outcome of a task that succeeded with `payload`
    pub fn to_success(
        payload: &impl Serialize,
    ) -> Result<odf::metadata::tasks::TaskOutcome, serde_json::Error> {
        let entries = [(
            Self::RESULT_FIELD.to_string(),
            serde_json::to_value(payload)?,
        )]
        .into();
        Ok(odf::metadata::tasks::TaskOutcome::Success(
            odf::metadata::tasks::TaskOutcomeSuccess { entries },
        ))
    }

    /// The payload a task succeeded with
    pub fn from_success<P: DeserializeOwned>(
        mut success: odf::metadata::tasks::TaskOutcomeSuccess,
    ) -> Result<P, serde_json::Error> {
        let result = success.entries.remove(Self::RESULT_FIELD);
        serde_json::from_value(result.unwrap_or_default())
    }

    /// The `kind` of the payload a task succeeded with
    pub fn success_kind(success: &odf::metadata::tasks::TaskOutcomeSuccess) -> Option<&str> {
        success
            .entries
            .get(Self::RESULT_FIELD)?
            .get("kind")?
            .as_str()
    }

    pub(super) fn to_entries(
        payload: &impl Serialize,
    ) -> Result<BTreeMap<String, serde_json::Value>, serde_json::Error> {
        serde_json::from_value(serde_json::to_value(payload)?)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

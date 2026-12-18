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
        let entries = [("result".to_string(), serde_json::to_value(payload)?)].into();
        Ok(odf::metadata::tasks::TaskOutcome::Success(
            odf::metadata::tasks::TaskOutcomeSuccess { entries },
        ))
    }

    pub(super) fn to_entries(
        payload: &impl Serialize,
    ) -> Result<BTreeMap<String, serde_json::Value>, serde_json::Error> {
        serde_json::from_value(serde_json::to_value(payload)?)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

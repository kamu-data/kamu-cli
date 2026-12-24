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

/// Type-specific details of a failed `TaskOutcome`: the fields of the error
/// beside a `kind` with the payload's short name
pub trait TaskErrorPayload: Serialize + DeserializeOwned {
    const KIND: &'static str;

    fn to_task_error(&self) -> Result<odf::metadata::tasks::TaskError, serde_json::Error> {
        use serde::ser::Error as _;

        let serde_json::Value::Object(fields) = serde_json::to_value(self)? else {
            return Err(serde_json::Error::custom(
                "a task error payload must be an object",
            ));
        };
        let mut entries: BTreeMap<_, _> = fields.into_iter().collect();
        entries.insert("kind".to_string(), Self::KIND.into());
        Ok(odf::metadata::tasks::TaskError { entries })
    }

    /// `None` when the error is of another kind
    fn from_task_error(
        error: &odf::metadata::tasks::TaskError,
    ) -> Option<Result<Self, serde_json::Error>> {
        if error
            .entries
            .get("kind")
            .and_then(serde_json::Value::as_str)
            != Some(Self::KIND)
        {
            return None;
        }
        let fields = error
            .entries
            .iter()
            .filter(|(key, _)| key.as_str() != "kind")
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        Some(serde_json::from_value(serde_json::Value::Object(fields)))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

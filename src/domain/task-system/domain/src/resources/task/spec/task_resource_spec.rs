// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{TaskKind, TaskKindError, TaskSpecCommon};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The stored spec of a task: references resolved to handles and defaults
/// filled. It holds what every task has, and the fields of its kind as JSON,
/// which the kind's [`TypedTaskKind`](crate::TypedTaskKind) reads. Serializes
/// with `kind` beside the other fields, the same for ODF and Kamu kinds
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskResourceSpec {
    kind: String,
    common: TaskSpecCommon,
    target: Option<odf::DatasetHandle>,
    params: serde_json::Map<String, serde_json::Value>,
}

impl TaskResourceSpec {
    /// The field of the target, which the task system resolves for every kind
    pub(crate) const TARGET_FIELD: &'static str = "target";

    pub fn new(
        kind: impl Into<String>,
        common: TaskSpecCommon,
        target: Option<odf::DatasetHandle>,
        params: serde_json::Map<String, serde_json::Value>,
    ) -> Self {
        Self {
            kind: kind.into(),
            common,
            target,
            params,
        }
    }

    /// `kind` as written: an ODF kind's short name or a Kamu kind's URI
    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// The kind's name in the task queue: an ODF kind's short name, or a Kamu
    /// kind's name without its URI
    pub fn task_kind(&self) -> TaskKind {
        Self::queue_kind(&self.kind).expect("A spec's kind is checked when the spec is read")
    }

    pub fn common(&self) -> &TaskSpecCommon {
        &self.common
    }

    /// The dataset the task works on, for kinds that have one
    pub fn target(&self) -> Option<&odf::DatasetHandle> {
        self.target.as_ref()
    }

    /// The fields of the kind
    pub fn params(&self) -> &serde_json::Map<String, serde_json::Value> {
        &self.params
    }

    /// Every field but `kind`, as the kind's typed form reads them
    pub fn to_fields(
        &self,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        use serde::ser::Error as _;

        let serde_json::Value::Object(mut fields) = serde_json::to_value(&self.common)? else {
            return Err(serde_json::Error::custom(
                "the common fields of a task spec must form an object",
            ));
        };
        if let Some(target) = &self.target {
            fields.insert(
                Self::TARGET_FIELD.to_string(),
                serde_json::to_value(odf::metadata::serde::yaml::datasets::DatasetHandle::from(
                    target.clone(),
                ))?,
            );
        }
        fields.extend(self.params.clone());
        Ok(fields)
    }

    /// Splits the fields of a spec of `kind`, as [`Self::to_fields`] writes
    /// them
    pub fn from_fields(
        kind: impl Into<String>,
        mut fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self, serde_json::Error> {
        use serde::de::Error as _;

        let kind = kind.into();
        Self::queue_kind(&kind)
            .map_err(|_| serde_json::Error::custom(format!("invalid task kind '{kind}'")))?;
        let common = TaskSpecCommon::take_from(&mut fields)?;
        let target = match fields.remove(Self::TARGET_FIELD) {
            Some(target) => Some(
                serde_json::from_value::<odf::metadata::serde::yaml::datasets::DatasetHandle>(
                    target,
                )?
                .try_into()
                .map_err(serde_json::Error::custom)?,
            ),
            None => None,
        };
        Ok(Self {
            kind,
            common,
            target,
            params: fields,
        })
    }

    /// The kind's name in the queue, which is the last segment of a URI
    pub(crate) fn queue_kind(kind: &str) -> Result<TaskKind, TaskKindError> {
        let name = kind.rsplit('/').next().unwrap_or(kind);
        TaskKind::try_new(name)
    }

    pub(crate) fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        let mut fields = serde_json::Map::new();
        fields.insert("kind".to_string(), self.kind.clone().into());
        fields.extend(self.to_fields()?);
        Ok(serde_json::Value::Object(fields))
    }

    pub(crate) fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        let (kind, fields) = Self::split_kind(value)?;
        Self::from_fields(kind, fields)
    }

    /// The `kind` of a spec's JSON, and its other fields
    pub(crate) fn split_kind(
        value: serde_json::Value,
    ) -> Result<(String, serde_json::Map<String, serde_json::Value>), serde_json::Error> {
        use serde::de::Error as _;

        let serde_json::Value::Object(mut fields) = value else {
            return Err(serde_json::Error::custom("a task spec must be an object"));
        };
        let Some(serde_json::Value::String(kind)) = fields.remove("kind") else {
            return Err(serde_json::Error::custom(
                "a task spec needs a string 'kind'",
            ));
        };
        Ok((kind, fields))
    }
}

impl Serialize for TaskResourceSpec {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        use serde::ser::Error as _;

        self.to_json()
            .map_err(S::Error::custom)?
            .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TaskResourceSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error as _;

        Self::from_json(serde_json::Value::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

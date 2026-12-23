// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{TaskResourceSpec, TaskSpecCommonInput};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A task spec as a manifest gives it: the target by reference, and the fields
/// of its kind as JSON, which may name more references for the kind to resolve
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskManifestSpec {
    pub kind: String,
    pub common: TaskSpecCommonInput,
    pub target: Option<odf::metadata::datasets::DatasetRef>,
    pub params: serde_json::Map<String, serde_json::Value>,
}

impl TaskManifestSpec {
    /// Every field but `kind`, as the kind's typed manifest form reads them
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
                TaskResourceSpec::TARGET_FIELD.to_string(),
                serde_json::to_value(odf::metadata::serde::yaml::StructOrString::<
                    odf::metadata::serde::yaml::datasets::DatasetRef,
                >::from(target.clone()))?,
            );
        }
        fields.extend(self.params.clone());
        Ok(fields)
    }

    pub(crate) fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        let mut fields = serde_json::Map::new();
        fields.insert("kind".to_string(), self.kind.clone().into());
        fields.extend(self.to_fields()?);
        Ok(serde_json::Value::Object(fields))
    }

    pub(crate) fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        use serde::de::Error as _;

        let (kind, mut fields) = TaskResourceSpec::split_kind(value)?;
        TaskResourceSpec::queue_kind(&kind)
            .map_err(|_| serde_json::Error::custom(format!("invalid task kind '{kind}'")))?;
        let common = TaskSpecCommonInput::take_from(&mut fields)?;
        let target = match fields.remove(TaskResourceSpec::TARGET_FIELD) {
            Some(target) => Some(
                serde_json::from_value::<
                    odf::metadata::serde::yaml::StructOrString<
                        odf::metadata::serde::yaml::datasets::DatasetRef,
                    >,
                >(target)?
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
}

impl Serialize for TaskManifestSpec {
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

impl<'de> Deserialize<'de> for TaskManifestSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error as _;

        Self::from_json(serde_json::Value::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

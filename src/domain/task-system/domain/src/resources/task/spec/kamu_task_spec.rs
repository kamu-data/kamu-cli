// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::Serialize;
use serde::de::DeserializeOwned;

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

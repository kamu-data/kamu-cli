// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn json_to_yaml_value(value: &serde_json::Value) -> serde_yaml::Value {
    match value {
        serde_json::Value::Null => serde_yaml::Value::Null,
        serde_json::Value::Bool(value) => serde_yaml::Value::Bool(*value),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_u64() {
                serde_yaml::to_value(value).unwrap()
            } else if let Some(value) = value.as_i64() {
                serde_yaml::to_value(value).unwrap()
            } else {
                serde_yaml::to_value(value.as_f64().unwrap()).unwrap()
            }
        }
        serde_json::Value::String(value) => serde_yaml::Value::String(value.clone()),
        serde_json::Value::Array(values) => {
            serde_yaml::Value::Sequence(values.iter().map(json_to_yaml_value).collect())
        }
        serde_json::Value::Object(entries) => serde_yaml::Value::Mapping(
            entries
                .iter()
                .map(|(key, value)| {
                    (
                        serde_yaml::Value::String(key.clone()),
                        json_to_yaml_value(value),
                    )
                })
                .collect(),
        ),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

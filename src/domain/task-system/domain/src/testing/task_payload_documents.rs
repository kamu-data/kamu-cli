// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use crate::TaskErrorPayload;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checks a published schema document against a payload that gives every
/// field, of which `optional` may be left out; with none, every field is
/// required
pub fn assert_payload_document_matches(
    name: &str,
    document: &str,
    payload: &Value,
    optional: &[&str],
) {
    let document: Value = serde_json::from_str(document).unwrap();
    assert_eq!(
        document["$id"],
        json!(format!("https://kamu.dev/schemas/tasks/v1alpha1/{name}"))
    );
    assert_eq!(document["properties"]["kind"]["const"], json!(name));
    assert_eq!(payload["kind"], json!(name));

    let fields = keys(payload);
    assert_eq!(keys(&document["properties"]), fields, "{name}");

    let required: BTreeSet<String> = document["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| field.as_str().unwrap().to_string())
        .collect();
    assert!(required.is_subset(&fields), "{name}");
    let optional = optional.iter().map(ToString::to_string).collect();
    assert_eq!(&fields - &required, optional, "{name}");
}

/// [`assert_payload_document_matches`] for the error of a failed task
pub fn assert_error_document_matches<P: TaskErrorPayload>(
    payload: &P,
    document: &str,
    optional: &[&str],
) {
    let error = payload.to_task_error().unwrap();
    assert_payload_document_matches(P::KIND, document, &json!(error.entries), optional);
    assert!(P::from_task_error(&error).unwrap().is_ok());
}

fn keys(object: &Value) -> BTreeSet<String> {
    object.as_object().unwrap().keys().cloned().collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Keeps the published schema documents in step with the types that read and
//! write the same JSON

use std::collections::BTreeSet;

use chrono::DateTime;
use kamu_core::{PollingIngestPlanPayload, TransformPlanPayload};
use kamu_task_system::TaskErrorPayload;
use pretty_assertions::assert_eq;
use serde_json::{Value, json};

use super::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checks the document against a payload that gives every field, of which
/// `optional` may be left out
fn check(name: &str, document: &str, payload: &Value, optional: &[&str]) {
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
    let optional = optional.iter().map(ToString::to_string).collect();
    assert_eq!(&fields - &required, optional, "{name}");
}

fn keys(object: &Value) -> BTreeSet<String> {
    object.as_object().unwrap().keys().cloned().collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_transform_plan_document_matches() {
    let plan = TransformPlanPayload {
        dataset_id: odf::DatasetID::new_seeded_ed25519(b"bar"),
        old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
        system_time: DateTime::UNIX_EPOCH,
        query_inputs: vec![],
    };

    check(
        "TransformPlan",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/TransformPlan.json"),
        &serde_json::to_value(plan).unwrap(),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_transform_result_document_matches() {
    let result = TransformResultPayload {
        old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
        new_block_hash: odf::Multihash::from_digest_sha3_256(b"new"),
        num_blocks: 1,
        num_records: 10,
        new_offset_interval: Some(odf::metadata::OffsetInterval { start: 0, end: 9 }),
        new_watermark: Some(DateTime::UNIX_EPOCH),
    };

    check(
        "TransformResult",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/TransformResult.json"),
        &serde_json::to_value(result).unwrap(),
        &["newOffsetInterval", "newWatermark"],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_polling_ingest_plan_document_matches() {
    let plan = PollingIngestPlanPayload {
        dataset_id: odf::DatasetID::new_seeded_ed25519(b"foo"),
        old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
        prev_offset: Some(9),
        prev_source_state: Some(odf::metadata::SourceState {
            source_name: "default".to_string(),
            kind: odf::metadata::SourceState::KIND_ETAG.to_string(),
            value: "abc".to_string(),
        }),
    };

    check(
        "PollingIngestPlan",
        include_str!(
            "../../../../domain/task-system/schemas/tasks/v1alpha1/PollingIngestPlan.json"
        ),
        &serde_json::to_value(plan).unwrap(),
        &["prevOffset", "prevSourceState"],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_polling_ingest_result_document_matches() {
    let result = PollingIngestResultPayload {
        old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
        new_block_hash: odf::Multihash::from_digest_sha3_256(b"new"),
        num_blocks: 1,
        num_records: 10,
        new_watermark: Some(DateTime::UNIX_EPOCH),
        has_more: true,
    };

    check(
        "PollingIngestResult",
        include_str!(
            "../../../../domain/task-system/schemas/tasks/v1alpha1/PollingIngestResult.json"
        ),
        &serde_json::to_value(result).unwrap(),
        &["newWatermark"],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_error_payload_documents_match() {
    fn check_error<P: TaskErrorPayload>(payload: &P, document: &str) {
        let error = payload.to_task_error().unwrap();
        check(P::KIND, document, &json!(error.entries), &[]);
        assert!(P::from_task_error(&error).unwrap().is_ok());
    }

    check_error(
        &HeadMoved {
            expected_head: Some(odf::Multihash::from_digest_sha3_256(b"expected")),
            actual_head: None,
        },
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/HeadMoved.json"),
    );
    check_error(
        &InputDatasetCompacted::new(odf::DatasetID::new_seeded_ed25519(b"foo")),
        include_str!(
            "../../../../domain/task-system/schemas/tasks/v1alpha1/InputDatasetCompacted.json"
        ),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

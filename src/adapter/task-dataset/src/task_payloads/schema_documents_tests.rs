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

use chrono::DateTime;
use kamu_core::{
    CompactionPlanPayload,
    PollingIngestPlanPayload,
    SyncFromPlanPayload,
    SyncToPlanPayload,
    TransformPlanPayload,
};
use kamu_task_system_services::testing::{
    assert_error_document_matches,
    assert_payload_document_matches,
};
use serde_json::{Value, json};
use strum::IntoEnumIterator;

use super::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_transform_plan_document_matches() {
    let plan = TransformPlanPayload {
        dataset_id: odf::DatasetID::new_seeded_ed25519(b"bar"),
        old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
        system_time: DateTime::UNIX_EPOCH,
        query_inputs: vec![],
    };

    assert_payload_document_matches(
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

    assert_payload_document_matches(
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

    assert_payload_document_matches(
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

    assert_payload_document_matches(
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
fn test_compaction_plan_document_matches() {
    let plan = CompactionPlanPayload {
        dataset_id: odf::DatasetID::new_seeded_ed25519(b"foo"),
        old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
        old_num_blocks: 7,
        new_num_blocks: 5,
    };

    assert_payload_document_matches(
        "CompactionPlan",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/CompactionPlan.json"),
        &serde_json::to_value(plan).unwrap(),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_rewritten_chain_documents_match() {
    let chain = RewrittenChain {
        old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
        new_block_hash: odf::Multihash::from_digest_sha3_256(b"new"),
        old_num_blocks: 7,
        new_num_blocks: 5,
    };

    assert_payload_document_matches(
        "CompactionResult",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/CompactionResult.json"),
        &serde_json::to_value(CompactionResultPayload {
            chain: chain.clone(),
        })
        .unwrap(),
        &[],
    );
    assert_payload_document_matches(
        "ResetToMetadataResult",
        include_str!(
            "../../../../domain/task-system/schemas/tasks/v1alpha1/ResetToMetadataResult.json"
        ),
        &serde_json::to_value(ResetToMetadataResultPayload { chain }).unwrap(),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_reset_result_document_matches() {
    let result = ResetResultPayload {
        old_block_hash: odf::Multihash::from_digest_sha3_256(b"old"),
        new_block_hash: odf::Multihash::from_digest_sha3_256(b"new"),
    };

    assert_payload_document_matches(
        "ResetResult",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/ResetResult.json"),
        &serde_json::to_value(result).unwrap(),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_verify_result_document_matches() {
    let result = VerifyResultPayload {
        verified_head: odf::Multihash::from_digest_sha3_256(b"head"),
        replayed_transform: true,
    };

    assert_payload_document_matches(
        "VerifyResult",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/VerifyResult.json"),
        &serde_json::to_value(result).unwrap(),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_sync_from_plan_document_matches() {
    let plan = SyncFromPlanPayload {
        expected_head: Some(odf::Multihash::from_digest_sha3_256(b"head")),
    };

    assert_payload_document_matches(
        "SyncFromPlan",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/SyncFromPlan.json"),
        &serde_json::to_value(plan).unwrap(),
        &["expectedHead"],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_sync_to_plan_document_matches() {
    let plan = SyncToPlanPayload {
        source_head: odf::Multihash::from_digest_sha3_256(b"source"),
        expected_remote_head: Some(odf::Multihash::from_digest_sha3_256(b"remote")),
    };

    assert_payload_document_matches(
        "SyncToPlan",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/SyncToPlan.json"),
        &serde_json::to_value(plan).unwrap(),
        &["expectedRemoteHead"],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_sync_result_document_matches() {
    let result = SyncResultPayload {
        old_block_hash: Some(odf::Multihash::from_digest_sha3_256(b"old")),
        new_block_hash: odf::Multihash::from_digest_sha3_256(b"new"),
        num_blocks: 2,
        num_records: 10,
        new_watermark: Some(DateTime::UNIX_EPOCH),
    };

    let result = serde_json::to_value(result).unwrap();
    assert_eq!(result["kind"], SyncResultPayload::KIND);
    assert_payload_document_matches(
        "SyncResult",
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/SyncResult.json"),
        &result,
        &["oldBlockHash", "newWatermark"],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_verification_failed_document_matches() {
    let document = include_str!(
        "../../../../domain/task-system/schemas/tasks/v1alpha1/VerificationFailed.json"
    );
    assert_error_document_matches(
        &VerificationFailed {
            problem: VerificationProblem::BlockMalformed,
            block_hash: odf::Multihash::from_digest_sha3_256(b"block"),
        },
        document,
        &[],
    );

    let document: Value = serde_json::from_str(document).unwrap();
    let problems: Vec<VerificationProblem> = VerificationProblem::iter().collect();
    assert_eq!(document["properties"]["problem"]["enum"], json!(problems));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_error_payload_documents_match() {
    assert_error_document_matches(
        &ExecutionDenied::new(odf::DatasetID::new_seeded_ed25519(b"foo")),
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/ExecutionDenied.json"),
        &[],
    );
    assert_error_document_matches(
        &HeadMoved {
            expected_head: Some(odf::Multihash::from_digest_sha3_256(b"expected")),
            actual_head: None,
        },
        include_str!("../../../../domain/task-system/schemas/tasks/v1alpha1/HeadMoved.json"),
        &[],
    );
    assert_error_document_matches(
        &InputDatasetCompacted::new(odf::DatasetID::new_seeded_ed25519(b"foo")),
        include_str!(
            "../../../../domain/task-system/schemas/tasks/v1alpha1/InputDatasetCompacted.json"
        ),
        &[],
    );
    assert_error_document_matches(
        &ResetHeadNotFound {
            new_block_hash: odf::Multihash::from_digest_sha3_256(b"new"),
        },
        include_str!(
            "../../../../domain/task-system/schemas/tasks/v1alpha1/ResetHeadNotFound.json"
        ),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

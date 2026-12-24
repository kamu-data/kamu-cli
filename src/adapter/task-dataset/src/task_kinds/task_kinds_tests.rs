// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::TypedTaskKind;
use kamu_task_system_services::testing::{
    TypedTaskKindApply as Apply,
    assert_kind_documents_match,
};
use pretty_assertions::assert_eq;
use serde_json::{Value, json};

use crate::{
    CompactionTaskKind,
    GarbageCollectionTaskKind,
    PollingIngestTaskKind,
    ResetTaskKind,
    ResetToMetadataTaskKind,
    SyncFromTaskKind,
    SyncToTaskKind,
    TransformTaskKind,
    VerifyTaskKind,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `expected` with the common fields every stored spec has, the target included
fn stored(mut expected: Value) -> Value {
    expected.as_object_mut().unwrap().extend(
        json!({
            "target": Apply::stored_target(),
            "onNoOp": "Continue",
            "onFailure": "Fail",
        })
        .as_object()
        .unwrap()
        .clone(),
    );
    expected
}

fn target_key() -> String {
    Apply::target().id.to_string()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_every_kind_round_trips_into_its_stored_form() {
    let cases = [
        (
            Apply::canonical_json::<TransformTaskKind>(
                json!({"kind": "Transform", "target": "Dataset:alice/foo"}),
            ),
            stored(json!({"kind": "Transform"})),
        ),
        (
            Apply::canonical_json::<CompactionTaskKind>(
                json!({"kind": "Compaction", "target": {"name": "foo"}, "maxSliceRecords": 10}),
            ),
            stored(json!({"kind": "Compaction", "maxSliceRecords": 10})),
        ),
        // Shown in a larger unit only if that does not round it
        (
            Apply::canonical_json::<CompactionTaskKind>(
                json!({"kind": "Compaction", "target": "Dataset:foo", "maxSliceSize": "100MiB"}),
            ),
            stored(json!({"kind": "Compaction", "maxSliceSize": "100.0 MiB"})),
        ),
        (
            Apply::canonical_json::<CompactionTaskKind>(
                json!({"kind": "Compaction", "target": "Dataset:foo", "maxSliceSize": "300MB"}),
            ),
            stored(json!({"kind": "Compaction", "maxSliceSize": "300000000 B"})),
        ),
        (
            Apply::canonical_json::<ResetTaskKind>(
                json!({"kind": "Reset", "target": "Dataset:foo"}),
            ),
            stored(json!({"kind": "Reset", "ref": "head"})),
        ),
        (
            Apply::canonical_json::<GarbageCollectionTaskKind>(
                json!({"kind": "GarbageCollection", "target": "Dataset:foo", "name": "gc"}),
            ),
            stored(json!({"kind": "GarbageCollection", "name": "gc"})),
        ),
        (
            Apply::canonical_json::<VerifyTaskKind>(
                json!({"kind": "Verify", "target": "Dataset:foo", "replayTransform": true}),
            ),
            stored(json!({"kind": "Verify", "replayTransform": true})),
        ),
        (
            Apply::canonical_json::<PollingIngestTaskKind>(
                json!({"kind": PollingIngestTaskKind::KIND, "target": "Dataset:foo"}),
            ),
            stored(json!({"kind": PollingIngestTaskKind::KIND, "fetchUncacheable": false})),
        ),
        (
            Apply::canonical_json::<ResetToMetadataTaskKind>(
                json!({"kind": ResetToMetadataTaskKind::KIND, "target": "Dataset:foo"}),
            ),
            stored(json!({"kind": ResetToMetadataTaskKind::KIND})),
        ),
        (
            Apply::canonical_json::<SyncFromTaskKind>(json!({
                "kind": "SyncFrom",
                "target": "Dataset:foo",
                "source": {"url": "odf+https://a/b"},
                "force": true,
            })),
            stored(
                json!({"kind": "SyncFrom", "source": {"url": "odf+https://a/b"}, "force": true}),
            ),
        ),
        (
            Apply::canonical_json::<SyncToTaskKind>(json!({
                "kind": "SyncTo",
                "target": "Dataset:foo",
                "destination": {"url": "s3://bucket/foo/"},
                "createIfNotExists": false,
            })),
            stored(json!({
                "kind": "SyncTo",
                "destination": {"url": "s3://bucket/foo/"},
                "createIfNotExists": false,
            })),
        ),
    ];

    for (actual, expected) in cases {
        assert_eq!(actual, expected);
    }
}

#[test]
fn test_a_full_target_handle_is_accepted_on_input() {
    let target = Apply::stored_target();
    let cases = [
        Apply::canonical_json::<ResetTaskKind>(json!({"kind": "Reset", "target": target})),
        Apply::canonical_json::<PollingIngestTaskKind>(
            json!({"kind": PollingIngestTaskKind::KIND, "target": target}),
        ),
        Apply::canonical_json::<ResetToMetadataTaskKind>(
            json!({"kind": ResetToMetadataTaskKind::KIND, "target": target}),
        ),
    ];

    for stored in cases {
        assert_eq!(stored["target"], target);
    }
}

#[test]
fn test_each_kind_queues_under_its_concurrency_key() {
    let cases = [
        (
            Apply::concurrency_key::<TransformTaskKind>(
                json!({"kind": "Transform", "target": "Dataset:foo"}),
            ),
            Some(target_key()),
        ),
        // A verification only reads, so it never waits
        (
            Apply::concurrency_key::<VerifyTaskKind>(
                json!({"kind": "Verify", "target": "Dataset:foo"}),
            ),
            None,
        ),
        (
            Apply::concurrency_key::<SyncFromTaskKind>(json!({
                "kind": "SyncFrom",
                "target": "Dataset:foo",
                "source": {"url": "odf+https://a/b"},
            })),
            Some(target_key()),
        ),
        (
            Apply::concurrency_key::<CompactionTaskKind>(
                json!({"kind": "Compaction", "target": "Dataset:foo", "maxSliceRecords": 10}),
            ),
            Some(target_key()),
        ),
        (
            Apply::concurrency_key::<ResetTaskKind>(
                json!({"kind": "Reset", "target": "Dataset:foo"}),
            ),
            Some(target_key()),
        ),
        (
            Apply::concurrency_key::<ResetToMetadataTaskKind>(
                json!({"kind": ResetToMetadataTaskKind::KIND, "target": "Dataset:foo"}),
            ),
            Some(target_key()),
        ),
        (
            Apply::concurrency_key::<GarbageCollectionTaskKind>(
                json!({"kind": "GarbageCollection", "target": "Dataset:foo", "name": "gc"}),
            ),
            Some(target_key()),
        ),
        (
            Apply::concurrency_key::<PollingIngestTaskKind>(
                json!({"kind": PollingIngestTaskKind::KIND, "target": "Dataset:foo"}),
            ),
            Some(target_key()),
        ),
        // Each address of a destination has one key
        (
            Apply::concurrency_key::<SyncToTaskKind>(json!({
                "kind": "SyncTo",
                "target": "Dataset:foo",
                "destination": {"url": "odf+https://Node.Example.com/acme/foo"},
            })),
            Some("odf+https://node.example.com/acme/foo/".to_string()),
        ),
    ];

    for (actual, expected) in cases {
        assert_eq!(actual, expected);
    }
}

#[test]
fn test_a_push_destination_over_the_limit_is_refused() {
    let push = |path_bytes: usize| {
        json!({
            "kind": "SyncTo",
            "target": "Dataset:foo",
            "destination": {"url": format!("https://e.com/{}", "a".repeat(path_bytes))},
        })
    };
    // The scheme, the host and the slashes around the path
    let longest = 1024 - "https://e.com//".len();

    assert_eq!(
        Apply::refusal::<SyncToTaskKind>(push(longest + 1)),
        "the destination URL of a push must be at most 1024 bytes"
    );
    Apply::canonical_json::<SyncToTaskKind>(push(longest));
}

#[test]
fn test_a_reset_of_another_reference_than_the_head_is_refused() {
    Apply::canonical_json::<ResetTaskKind>(
        json!({"kind": "Reset", "target": "Dataset:foo", "ref": "head"}),
    );
    assert_eq!(
        Apply::refusal::<ResetTaskKind>(
            json!({"kind": "Reset", "target": "Dataset:foo", "ref": "main"})
        ),
        "a reset of the reference 'main' is not supported, only of 'head'"
    );
}

#[test]
fn test_an_ingest_of_no_records_per_slice_is_refused() {
    assert_eq!(
        Apply::refusal::<PollingIngestTaskKind>(json!({
            "kind": PollingIngestTaskKind::KIND,
            "target": "Dataset:foo",
            "targetRecordsPerSlice": 0,
        })),
        "targetRecordsPerSlice must be at least 1"
    );
}

#[test]
fn test_unknown_fields_and_a_service_account_are_refused() {
    Apply::refusal::<TransformTaskKind>(
        json!({"kind": "Transform", "target": "Dataset:foo", "speed": 1}),
    );
    Apply::refusal::<TransformTaskKind>(
        json!({"kind": "Transform", "target": "Dataset:foo", "serviceAccount": "User:bot"}),
    );
    // A value reference is an object, with no string shorthand
    Apply::refusal::<SyncFromTaskKind>(json!({
        "kind": "SyncFrom",
        "target": "Dataset:foo",
        "source": {"url": "odf+https://a/b", "auth": {"kind": "Bearer", "token": "remotes/TOKEN"}},
    }));
}

#[test]
fn test_the_documents_of_the_kamu_kinds_match_their_specs() {
    assert_kind_documents_match::<PollingIngestTaskKind>(
        &json!({
            "kind": PollingIngestTaskKind::KIND,
            "name": "n",
            "serviceAccount": "User:bot",
            "target": "Dataset:alice/foo",
            "fetchUncacheable": true,
            "targetRecordsPerSlice": 10,
            "onNoOp": "Break",
            "onFailure": "Continue",
        }),
        &[],
    );
    assert_kind_documents_match::<ResetToMetadataTaskKind>(
        &json!({
            "kind": ResetToMetadataTaskKind::KIND,
            "name": "n",
            "serviceAccount": "User:bot",
            "target": "Dataset:alice/foo",
            "onNoOp": "Break",
            "onFailure": "Continue",
        }),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_odf_kinds_accept_the_spellings_odf_accepts() {
    // The kind ODF reads a manifest as
    let odf_kind = |manifest: Value| {
        let text = manifest.to_string();
        let parsed: odf::metadata::serde::yaml::tasks::TaskSpecInput =
            serde_json::from_value(manifest).unwrap_or_else(|err| panic!("{text}: {err}"));
        serde_json::to_value(parsed).unwrap()["kind"].clone()
    };
    let endpoint = json!({"url": "odf+https://a/b"});

    for (kind, aliases, fields) in [
        (
            TransformTaskKind::KIND,
            TransformTaskKind::ALIASES,
            json!({}),
        ),
        (
            CompactionTaskKind::KIND,
            CompactionTaskKind::ALIASES,
            json!({}),
        ),
        (ResetTaskKind::KIND, ResetTaskKind::ALIASES, json!({})),
        (
            GarbageCollectionTaskKind::KIND,
            GarbageCollectionTaskKind::ALIASES,
            json!({}),
        ),
        (VerifyTaskKind::KIND, VerifyTaskKind::ALIASES, json!({})),
        (
            SyncFromTaskKind::KIND,
            SyncFromTaskKind::ALIASES,
            json!({"source": endpoint}),
        ),
        (
            SyncToTaskKind::KIND,
            SyncToTaskKind::ALIASES,
            json!({"destination": endpoint}),
        ),
    ] {
        assert!(!aliases.is_empty(), "{kind}");
        for spelling in aliases {
            let mut manifest = fields.clone();
            manifest["kind"] = json!(spelling);
            assert_eq!(odf_kind(manifest), json!(kind), "{spelling}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_specs_that_differ_only_in_written_defaults_are_the_same() {
    let push = |extra: Value| {
        let mut manifest = json!({"kind": "SyncTo", "destination": {"url": "odf+https://a/b"}});
        manifest
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        Apply::canonical::<SyncToTaskKind>(manifest).unwrap()
    };
    let implicit = push(json!({}));

    assert!(SyncToTaskKind::same_spec(
        &implicit,
        &push(json!({"force": false, "createIfNotExists": true}))
    ));
    assert!(!SyncToTaskKind::same_spec(
        &implicit,
        &push(json!({"force": true}))
    ));

    // Fields alike do not make tasks of two kinds the same
    let transform = Apply::canonical::<TransformTaskKind>(json!({"kind": "Transform"})).unwrap();
    let verify = Apply::canonical::<VerifyTaskKind>(json!({"kind": "Verify"})).unwrap();
    assert!(!VerifyTaskKind::same_spec(&transform, &verify));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

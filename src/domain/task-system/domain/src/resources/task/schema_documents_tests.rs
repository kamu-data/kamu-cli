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
use std::iter;

use chrono::DateTime;
use pretty_assertions::assert_eq;
use serde_json::{Value, json};
use strum::IntoEnumIterator;
use uuid::Uuid;

use crate::{
    ExecutionAttemptsExhausted,
    KamuTaskKind,
    ProbeOutcome,
    TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_DOC,
    TASK_CONDITION_TIMING_SCHEMA_DOC,
    TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC,
    TaskErrorPayload,
    TaskResourceSpecInput,
    TaskTiming,
    UnsupportedTaskKind,
    WebhookDeliveryProgress,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const KAMU: &str = "https://kamu.dev/schemas/tasks/v1alpha1/";
const ODF: &str = "https://opendatafabric.org/schemas/tasks/v1alpha1/";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A published schema document
struct SchemaDocument(Value);

impl SchemaDocument {
    /// Fields of ODF's `Transform`, which every Kamu kind document inherits
    const INHERITED_FIELDS: [&str; 5] = ["name", "target", "serviceAccount", "onNoOp", "onFailure"];

    fn load(name: &str) -> Self {
        let text = match name {
            "Task" => include_str!("../../../../schemas/tasks/v1alpha1/Task.json"),
            "TaskSpec" => include_str!("../../../../schemas/tasks/v1alpha1/TaskSpec.json"),
            "TaskSpecInput" => {
                include_str!("../../../../schemas/tasks/v1alpha1/TaskSpecInput.json")
            }
            "PollingIngest" => {
                include_str!("../../../../schemas/tasks/v1alpha1/PollingIngest.json")
            }
            "PollingIngestInput" => {
                include_str!("../../../../schemas/tasks/v1alpha1/PollingIngestInput.json")
            }
            "ResetToMetadata" => {
                include_str!("../../../../schemas/tasks/v1alpha1/ResetToMetadata.json")
            }
            "ResetToMetadataInput" => {
                include_str!("../../../../schemas/tasks/v1alpha1/ResetToMetadataInput.json")
            }
            "WebhookDelivery" => {
                include_str!("../../../../schemas/tasks/v1alpha1/WebhookDelivery.json")
            }
            "WebhookDeliveryInput" => {
                include_str!("../../../../schemas/tasks/v1alpha1/WebhookDeliveryInput.json")
            }
            "Probe" => include_str!("../../../../schemas/tasks/v1alpha1/Probe.json"),
            "ProbeInput" => include_str!("../../../../schemas/tasks/v1alpha1/ProbeInput.json"),
            "TaskTiming" => TASK_CONDITION_TIMING_SCHEMA_DOC,
            "TaskExecutionIdentity" => TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_DOC,
            "WebhookDeliveryProgress" => TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC,
            "UnsupportedTaskKind" => {
                include_str!("../../../../schemas/tasks/v1alpha1/UnsupportedTaskKind.json")
            }
            "ExecutionAttemptsExhausted" => {
                include_str!("../../../../schemas/tasks/v1alpha1/ExecutionAttemptsExhausted.json")
            }
            _ => panic!("no schema document '{name}'"),
        };
        let document: Value = serde_json::from_str(text).unwrap();
        assert_eq!(document["$id"], json!(format!("{KAMU}{name}")), "{name}");
        Self(document)
    }

    /// The document of a kind and that of its input
    fn load_of_kind(kind: KamuTaskKind) -> [Self; 2] {
        let name = kind_name(kind);
        [Self::load(name), Self::load(&format!("{name}Input"))]
    }

    fn property(&self, name: &str) -> &Value {
        &self.0["properties"][name]
    }

    fn properties(&self) -> BTreeSet<String> {
        keys(&self.0["properties"])
    }

    /// The fields a kind document allows: its own, plus those it inherits and
    /// does not forbid
    fn allowed_fields(&self) -> BTreeSet<String> {
        Self::INHERITED_FIELDS
            .iter()
            .map(ToString::to_string)
            .chain(self.properties())
            .filter(|field| self.property(field) != &json!(false))
            .collect()
    }

    fn required_fields(&self) -> BTreeSet<String> {
        self.0["required"]
            .as_array()
            .unwrap()
            .iter()
            .map(|field| field.as_str().unwrap().to_string())
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn kind_name(kind: KamuTaskKind) -> &'static str {
    kind.uri().strip_prefix(KAMU).unwrap()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A manifest of the kind that gives every field it accepts
fn full_manifest(kind: KamuTaskKind) -> Value {
    let mut manifest = json!({
        "kind": kind.uri(),
        "name": "n",
        "serviceAccount": "User:bot",
        "onNoOp": "Break",
        "onFailure": "Continue",
    });
    let fields = match kind {
        KamuTaskKind::PollingIngest => json!({
            "target": "Dataset:alice/foo",
            "fetchUncacheable": true,
            "targetRecordsPerSlice": 10,
        }),
        KamuTaskKind::ResetToMetadata => json!({"target": "Dataset:alice/foo"}),
        KamuTaskKind::WebhookDelivery => json!({
            "target": "Dataset:alice/foo",
            "subscription": Uuid::from_u128(1),
            "eventType": "DATASET.REF.UPDATED",
            "payload": {},
            "retryPolicy": {"maxAttempts": 3},
        }),
        KamuTaskKind::Probe => json!({
            "duration": "1s",
            "outcome": "Failed",
            "recoverable": true,
            "concurrencyKey": "k",
        }),
    };
    manifest
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    manifest
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Fields that only the node sets, in the stored form, so that no manifest has
/// them
fn stored_only_fields(kind: KamuTaskKind) -> &'static [&'static str] {
    match kind {
        KamuTaskKind::WebhookDelivery => &["watermark"],
        KamuTaskKind::PollingIngest | KamuTaskKind::ResetToMetadata | KamuTaskKind::Probe => &[],
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn keys(object: &Value) -> BTreeSet<String> {
    object.as_object().unwrap().keys().cloned().collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_kind_documents_allow_what_the_specs_read() {
    for kind in KamuTaskKind::iter() {
        let name = kind_name(kind);
        let manifest = full_manifest(kind);
        let input = serde_json::from_value::<TaskResourceSpecInput>(manifest.clone()).unwrap();

        let [stored_document, input_document] = SchemaDocument::load_of_kind(kind);
        for document in [&stored_document, &input_document] {
            assert_eq!(document.property("kind")["const"], json!(kind.uri()));
        }
        assert_eq!(input_document.allowed_fields(), keys(&manifest), "{name}");
        let stored_fields = keys(&manifest)
            .into_iter()
            .chain(stored_only_fields(kind).iter().map(ToString::to_string))
            .collect::<BTreeSet<_>>();
        assert_eq!(stored_document.allowed_fields(), stored_fields, "{name}");
        assert_eq!(
            SchemaDocument::load(&format!("{name}Input")).0["canonicalType"],
            json!(kind.uri())
        );
        assert_eq!(
            keys(&serde_json::to_value(&input).unwrap()),
            keys(&manifest),
            "{name}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_kind_documents_require_what_the_specs_require() {
    for kind in KamuTaskKind::iter() {
        let name = kind_name(kind);
        let manifest = full_manifest(kind);
        let required_by_code: BTreeSet<String> = keys(&manifest)
            .into_iter()
            .filter(|field| {
                let mut without = manifest.clone();
                without.as_object_mut().unwrap().remove(field);
                serde_json::from_value::<TaskResourceSpecInput>(without).is_err()
            })
            .collect();

        for document in SchemaDocument::load_of_kind(kind) {
            assert_eq!(document.required_fields(), required_by_code, "{name}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_spec_documents_add_every_kamu_kind_to_odfs() {
    for (name, suffix) in [("TaskSpec", ""), ("TaskSpecInput", "Input")] {
        let refs: Vec<Value> = iter::once(json!({"$ref": format!("{ODF}{name}")}))
            .chain(
                KamuTaskKind::iter()
                    .map(|kind| json!({"$ref": format!("{KAMU}{}{suffix}", kind_name(kind))})),
            )
            .collect();
        assert_eq!(SchemaDocument::load(name).0["oneOf"], json!(refs));
    }
    assert_eq!(
        SchemaDocument::load("Task").property("spec")["$ref"],
        json!(format!("{KAMU}TaskSpecInput"))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_probe_outcomes_match() {
    let outcomes: Vec<Value> = ProbeOutcome::iter()
        .map(|outcome| serde_json::to_value(outcome).unwrap())
        .collect();
    for name in ["Probe", "ProbeInput"] {
        assert_eq!(
            SchemaDocument::load(name).property("outcome")["enum"],
            json!(outcomes)
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_condition_documents_match() {
    let at = Some(DateTime::UNIX_EPOCH);
    let timing = TaskTiming {
        queued_at: at,
        started_at: at,
        finished_at: at,
        cancellation_requested_at: at,
    };
    let document = SchemaDocument::load("TaskTiming");
    assert_eq!(
        document.properties(),
        keys(&serde_json::to_value(timing).unwrap())
    );
    assert_eq!(document.required_fields(), BTreeSet::new());

    assert_eq!(
        SchemaDocument::load("TaskExecutionIdentity").required_fields(),
        BTreeSet::from(["principal".to_string()])
    );

    let progress = serde_json::to_value(WebhookDeliveryProgress {
        attempt: 2,
        attempt_id: Uuid::from_u128(1),
        failed_attempts: 1,
    })
    .unwrap();
    let document = SchemaDocument::load("WebhookDeliveryProgress");
    assert_eq!(document.properties(), keys(&progress));
    assert_eq!(document.required_fields(), keys(&progress));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_error_payload_documents_match() {
    fn check<P: TaskErrorPayload>(payload: &P) {
        let document = SchemaDocument::load(P::KIND);
        let error = payload.to_task_error().unwrap();
        let fields: BTreeSet<String> = error.entries.keys().cloned().collect();

        assert_eq!(document.property("kind")["const"], json!(P::KIND));
        assert_eq!(document.properties(), fields);
        assert_eq!(document.required_fields(), fields);
        assert!(P::from_task_error(&error).unwrap().is_ok());
    }

    check(&UnsupportedTaskKind {
        task_kind: "Ingest".to_string(),
    });
    check(&ExecutionAttemptsExhausted {
        attempts: 3,
        last_error: "panicked".to_string(),
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

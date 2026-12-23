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

use crate::testing::{assert_error_document_matches, assert_kind_documents_match};
use crate::{
    ExecutionAttemptsExhausted,
    ExecutionDenied,
    ProbeOutcome,
    ProbeTaskKind,
    TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_DOC,
    TASK_CONDITION_TIMING_SCHEMA_DOC,
    TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC,
    TaskTiming,
    TypedTaskKind,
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
    fn load(name: &str) -> Self {
        let text = match name {
            "Task" => include_str!("../../../../schemas/tasks/v1alpha1/Task.json"),
            "TaskSpec" => include_str!("../../../../schemas/tasks/v1alpha1/TaskSpec.json"),
            "TaskSpecInput" => {
                include_str!("../../../../schemas/tasks/v1alpha1/TaskSpecInput.json")
            }
            "Probe" => include_str!("../../../../schemas/tasks/v1alpha1/Probe.json"),
            "ProbeInput" => include_str!("../../../../schemas/tasks/v1alpha1/ProbeInput.json"),
            "TaskTiming" => TASK_CONDITION_TIMING_SCHEMA_DOC,
            "TaskExecutionIdentity" => TASK_CONDITION_EXECUTION_IDENTITY_SCHEMA_DOC,
            "WebhookDeliveryProgress" => TASK_CONDITION_WEBHOOK_DELIVERY_PROGRESS_SCHEMA_DOC,
            _ => panic!("no schema document '{name}'"),
        };
        let document: Value = serde_json::from_str(text).unwrap();
        assert_eq!(document["$id"], json!(format!("{KAMU}{name}")), "{name}");
        Self(document)
    }

    fn property(&self, name: &str) -> &Value {
        &self.0["properties"][name]
    }

    fn properties(&self) -> BTreeSet<String> {
        keys(&self.0["properties"])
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

fn keys(object: &Value) -> BTreeSet<String> {
    object.as_object().unwrap().keys().cloned().collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_probe_documents_match_its_spec() {
    assert_kind_documents_match::<ProbeTaskKind>(
        include_str!("../../../../schemas/tasks/v1alpha1/Probe.json"),
        include_str!("../../../../schemas/tasks/v1alpha1/ProbeInput.json"),
        &json!({
            "kind": ProbeTaskKind::KIND,
            "name": "n",
            "serviceAccount": "User:bot",
            "onNoOp": "Break",
            "onFailure": "Continue",
            "duration": "1s",
            "outcome": "Failed",
            "recoverable": true,
            "concurrencyKey": "k",
        }),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_spec_documents_add_every_kamu_kind_to_odfs() {
    for (name, suffix) in [("TaskSpec", ""), ("TaskSpecInput", "Input")] {
        let refs: Vec<Value> = iter::once(json!({"$ref": format!("{ODF}{name}")}))
            .chain(
                [
                    "PollingIngest",
                    "ResetToMetadata",
                    "WebhookDelivery",
                    "Probe",
                ]
                .map(|kind| json!({"$ref": format!("{KAMU}{kind}{suffix}")})),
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
    assert_error_document_matches(
        &UnsupportedTaskKind {
            task_kind: "Ingest".to_string(),
        },
        include_str!("../../../../schemas/tasks/v1alpha1/UnsupportedTaskKind.json"),
        &[],
    );
    assert_error_document_matches(
        &ExecutionAttemptsExhausted {
            attempts: 3,
            last_error: "panicked".to_string(),
        },
        include_str!("../../../../schemas/tasks/v1alpha1/ExecutionAttemptsExhausted.json"),
        &[],
    );
    assert_error_document_matches(
        &ExecutionDenied::new(odf::DatasetID::new_seeded_ed25519(b"foo")),
        include_str!("../../../../schemas/tasks/v1alpha1/ExecutionDenied.json"),
        &[],
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

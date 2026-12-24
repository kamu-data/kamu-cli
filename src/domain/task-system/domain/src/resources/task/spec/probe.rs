// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use setty::types::DurationString;

use crate::{
    ConcurrencyKey,
    KamuTaskSpec,
    TaskKindDocuments,
    TaskResourceSpec,
    TaskSpecCanonicalizationError,
    TaskSpecCommon,
    TaskSpecCommonInput,
    TypedTaskKind,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Test kind: waits and finishes with the requested outcome
pub type TaskSpecProbe = KamuTaskSpec<TaskSpecCommon, ProbeParams>;

pub type TaskSpecInputProbe = KamuTaskSpec<TaskSpecCommonInput, ProbeParams>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task system's own kind, which exercises the path every task takes
pub struct ProbeTaskKind;

impl TypedTaskKind for ProbeTaskKind {
    const KIND: &'static str = "https://kamu.dev/schemas/tasks/v1alpha1/Probe";
    const HAS_TARGET: bool = false;

    const DOCUMENTS: Option<TaskKindDocuments> = Some(TaskKindDocuments {
        stored: include_str!("../../../../../schemas/tasks/v1alpha1/Probe.json"),
        input: include_str!("../../../../../schemas/tasks/v1alpha1/ProbeInput.json"),
    });
    type Spec = TaskSpecProbe;

    fn read_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self::Spec, serde_json::Error> {
        TaskSpecProbe::from_fields(fields)
    }

    fn write_fields(
        spec: &Self::Spec,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        spec.to_fields()
    }

    fn check_manifest_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), serde_json::Error> {
        TaskSpecInputProbe::from_fields(fields).map(|_| ())
    }

    fn canonicalized(spec: Self::Spec) -> Result<Self::Spec, TaskSpecCanonicalizationError> {
        Ok(KamuTaskSpec {
            common: spec.common,
            params: spec.params.canonicalized()?,
        })
    }

    fn concurrency_key(spec: &TaskResourceSpec) -> Option<ConcurrencyKey> {
        Self::read(spec)
            .ok()?
            .params
            .concurrency_key
            .map(ConcurrencyKey::new)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ProbeParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<DurationString>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<ProbeOutcome>,
    /// For `Failed`: whether the failure is marked recoverable
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recoverable: Option<bool>,
    /// Concurrency key, for tests of one running task per key
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency_key: Option<String>,
}

impl ProbeParams {
    /// The longest `duration` a probe may wait. Longer values gain nothing in
    /// tests, and values near the limit of the duration format do not read
    /// back after they are written.
    pub const MAX_DURATION: Duration = Duration::from_hours(24);

    /// The longest `concurrencyKey`, in characters. The queue indexes the key,
    /// and an index entry has a size limit.
    pub const MAX_CONCURRENCY_KEY_CHARS: usize = 256;

    fn canonicalized(mut self) -> Result<Self, TaskSpecCanonicalizationError> {
        if self
            .duration
            .is_some_and(|duration| *duration > Self::MAX_DURATION)
        {
            return Err(TaskSpecCanonicalizationError::refused(format!(
                "a probe's duration must be at most {}",
                DurationString::new(Self::MAX_DURATION)
            )));
        }
        if self
            .concurrency_key
            .as_ref()
            .is_some_and(|key| key.chars().count() > Self::MAX_CONCURRENCY_KEY_CHARS)
        {
            return Err(TaskSpecCanonicalizationError::refused(format!(
                "a probe's concurrencyKey must be at most {} characters",
                Self::MAX_CONCURRENCY_KEY_CHARS
            )));
        }
        self.outcome.get_or_insert(ProbeOutcome::Success);
        self.recoverable.get_or_insert(false);
        Ok(self)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, strum::EnumIter)]
pub enum ProbeOutcome {
    Success,
    Failed,
    NoOp,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::testing::TypedTaskKindApply as Apply;

    #[test]
    fn test_a_probe_gets_its_defaults_and_keeps_them_when_applied_again() {
        assert_eq!(
            Apply::canonical_json::<ProbeTaskKind>(
                json!({"kind": ProbeTaskKind::KIND, "duration": "20s"})
            ),
            json!({
                "kind": ProbeTaskKind::KIND,
                "duration": "20s",
                "outcome": "Success",
                "recoverable": false,
                "onNoOp": "Continue",
                "onFailure": "Fail",
            })
        );
    }

    #[test]
    fn test_a_probe_queues_under_its_own_key_only() {
        assert_eq!(
            Apply::concurrency_key::<ProbeTaskKind>(
                json!({"kind": ProbeTaskKind::KIND, "concurrencyKey": "k"})
            ),
            Some("k".to_string())
        );
        assert_eq!(
            Apply::concurrency_key::<ProbeTaskKind>(json!({"kind": ProbeTaskKind::KIND})),
            None
        );
    }

    #[test]
    fn test_a_probe_duration_over_the_limit_is_refused() {
        for duration in ["20000000000s1ns", "24h1ns"] {
            assert_eq!(
                Apply::refusal::<ProbeTaskKind>(
                    json!({"kind": ProbeTaskKind::KIND, "duration": duration})
                ),
                "a probe's duration must be at most 1d"
            );
        }

        let longest = Apply::canonical_json::<ProbeTaskKind>(
            json!({"kind": ProbeTaskKind::KIND, "duration": "24h"}),
        );
        assert_eq!(longest["duration"], json!("1d"));
    }

    #[test]
    fn test_a_probe_concurrency_key_over_the_limit_is_refused() {
        let probe = |chars: usize| {
            json!({
                "kind": ProbeTaskKind::KIND,
                "concurrencyKey": "k".repeat(chars),
            })
        };

        assert_eq!(
            Apply::refusal::<ProbeTaskKind>(probe(ProbeParams::MAX_CONCURRENCY_KEY_CHARS + 1)),
            "a probe's concurrencyKey must be at most 256 characters"
        );
        Apply::canonical_json::<ProbeTaskKind>(probe(ProbeParams::MAX_CONCURRENCY_KEY_CHARS));
    }

    #[test]
    fn test_a_probe_refuses_a_target_unknown_fields_and_a_service_account() {
        let cases = [
            json!({"kind": ProbeTaskKind::KIND, "target": "Dataset:foo"}),
            json!({"kind": ProbeTaskKind::KIND, "speed": 1}),
            json!({"kind": ProbeTaskKind::KIND, "serviceAccount": "User:bot"}),
        ];
        for manifest in cases {
            Apply::refusal::<ProbeTaskKind>(manifest);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

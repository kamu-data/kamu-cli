// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use crate::PollingIngestPlan;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Stored form of a polling ingest plan, which shows what an iteration started
/// from.
///
/// Planning again at the same head gives the same plan, so it is never turned
/// back into one. It holds no environment variable values and no local paths.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "PollingIngestPlan", rename_all = "camelCase")]
pub struct PollingIngestPlanPayload {
    /// The root dataset
    pub dataset_id: odf::DatasetID,
    /// Head of the dataset the plan is based on
    pub old_block_hash: odf::Multihash,
    /// Offset of the last record
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_offset: Option<u64>,
    /// Source state recorded by the last ingest, unless it is
    /// [too large to show](Self::MAX_SOURCE_STATE_LEN)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[serde_as(as = "Option<odf::metadata::serde::yaml::sources::SourceState>")]
    pub prev_source_state: Option<odf::metadata::SourceState>,
}

impl PollingIngestPlanPayload {
    /// A container can record a state of any size, and the stored plan is
    /// limited. In bytes of its value; JSON escapes take up to 6 times as many
    const MAX_SOURCE_STATE_LEN: usize = 8 * 1024;

    pub fn from_plan(dataset_id: odf::DatasetID, plan: &PollingIngestPlan) -> Self {
        let state = plan.metadata_state();
        Self {
            dataset_id,
            old_block_hash: plan.expected_head().clone(),
            prev_offset: state.prev_offset,
            prev_source_state: state
                .prev_source_state
                .clone()
                .filter(|source_state| source_state.value.len() <= Self::MAX_SOURCE_STATE_LEN),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_plan_payload_json() {
        let dataset_id = odf::DatasetID::new_seeded_ed25519(b"foo");
        let head = odf::Multihash::from_digest_sha3_256(b"head");
        let first_ingest = PollingIngestPlanPayload {
            dataset_id: dataset_id.clone(),
            old_block_hash: head.clone(),
            prev_offset: None,
            prev_source_state: None,
        };
        let next_ingest = PollingIngestPlanPayload {
            prev_offset: Some(9),
            prev_source_state: Some(odf::metadata::SourceState {
                source_name: "default".to_string(),
                kind: odf::metadata::SourceState::KIND_ETAG.to_string(),
                value: "abc".to_string(),
            }),
            ..first_ingest.clone()
        };

        for (payload, expected) in [
            (
                first_ingest,
                json!({
                    "kind": "PollingIngestPlan",
                    "datasetId": dataset_id.to_string(),
                    "oldBlockHash": head.to_string(),
                }),
            ),
            (
                next_ingest,
                json!({
                    "kind": "PollingIngestPlan",
                    "datasetId": dataset_id.to_string(),
                    "oldBlockHash": head.to_string(),
                    "prevOffset": 9,
                    "prevSourceState": {
                        "sourceName": "default",
                        "kind": "odf/etag",
                        "value": "abc",
                    },
                }),
            ),
        ] {
            let value = serde_json::to_value(&payload).unwrap();
            assert_eq!(value, expected);
            assert_eq!(
                serde_json::from_value::<PollingIngestPlanPayload>(value).unwrap(),
                payload
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

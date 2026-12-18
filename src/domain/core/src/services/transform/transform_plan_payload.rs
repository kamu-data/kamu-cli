// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use crate::engine::TransformRequestExt;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Logical form of an elaborated transform, stored to rebuild the same request
/// later.
///
/// It names the blocks and the system time the request was elaborated at:
/// metadata at a fixed head is immutable, so elaborating at these pins
/// reproduces the request. It holds no data, checkpoint or staging paths.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename = "TransformPlan", rename_all = "camelCase")]
pub struct TransformPlanPayload {
    /// The derivative dataset
    pub dataset_id: odf::DatasetID,
    /// Head of the dataset the plan is based on
    pub old_block_hash: odf::Multihash,
    /// System time of the new records
    pub system_time: DateTime<Utc>,
    /// The transform in effect at `old_block_hash`
    #[serde_as(as = "odf::metadata::serde::yaml::datasets::Transform")]
    pub transform: odf::metadata::Transform,
    /// Slice of each input, in `SetTransform` order, as `ExecuteTransform` will
    /// record it
    #[serde_as(as = "Vec<odf::metadata::serde::yaml::datasets::ExecuteTransformInput>")]
    pub query_inputs: Vec<odf::metadata::ExecuteTransformInput>,
}

impl TransformPlanPayload {
    pub fn from_request(request: &TransformRequestExt) -> Self {
        Self {
            dataset_id: request.dataset_handle.did.clone(),
            old_block_hash: request.head.clone(),
            system_time: request.system_time,
            transform: request.transform.clone(),
            query_inputs: request
                .inputs
                .iter()
                .map(|input| input.clone().into())
                .collect(),
        }
    }

    /// Input heads the plan was elaborated at, keyed by input. An input without
    /// new blocks stays at the block consumed last
    pub fn input_heads(&self) -> HashMap<odf::DatasetID, odf::Multihash> {
        self.query_inputs
            .iter()
            .filter_map(|input| {
                let head = input
                    .new_block_hash
                    .as_ref()
                    .or(input.prev_block_hash.as_ref())?;
                Some((input.dataset_id.clone(), head.clone()))
            })
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use odf::metadata::testing::MetadataFactory;

    use super::*;

    #[test]
    fn test_transform_plan_payload_json_shape() {
        let input_id = odf::DatasetID::new_seeded_ed25519(b"foo");
        let payload = TransformPlanPayload {
            dataset_id: odf::DatasetID::new_seeded_ed25519(b"bar"),
            old_block_hash: odf::Multihash::from_digest_sha3_256(b"head"),
            system_time: Utc.with_ymd_and_hms(2050, 1, 1, 12, 0, 0).unwrap(),
            transform: MetadataFactory::transform()
                .engine("datafusion")
                .query("SELECT * FROM foo")
                .build(),
            query_inputs: vec![odf::metadata::ExecuteTransformInput {
                dataset_id: input_id.clone(),
                prev_block_hash: None,
                new_block_hash: Some(odf::Multihash::from_digest_sha3_256(b"foo-head")),
                prev_offset: None,
                new_offset: Some(19),
            }],
        };

        let json = serde_json::to_value(&payload).unwrap();

        assert_eq!(
            json,
            serde_json::json!({
                "kind": "TransformPlan",
                "datasetId": payload.dataset_id.to_string(),
                "oldBlockHash": payload.old_block_hash.to_string(),
                "systemTime": "2050-01-01T12:00:00Z",
                "transform": {
                    "kind": "Sql",
                    "engine": "datafusion",
                    "queries": [{ "query": "SELECT * FROM foo" }],
                },
                "queryInputs": [{
                    "datasetId": input_id.to_string(),
                    "newBlockHash": odf::Multihash::from_digest_sha3_256(b"foo-head").to_string(),
                    "newOffset": 19,
                }],
            })
        );
        assert_eq!(
            serde_json::from_value::<TransformPlanPayload>(json).unwrap(),
            payload
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::TaskErrorPayload;
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The history of an input was rewritten, so the derivative cannot continue
/// from the block it consumed last, or replay what it consumed
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct InputDatasetCompacted {
    #[serde_as(as = "odf::metadata::serde::yaml::datasets::DatasetRef")]
    pub input_dataset: odf::metadata::datasets::DatasetRef,
}

impl InputDatasetCompacted {
    /// Names the input by its DID only: a reader of the task may not be allowed
    /// to see its name
    pub fn new(input_dataset_did: odf::DatasetID) -> Self {
        Self {
            input_dataset: odf::metadata::datasets::DatasetRef {
                did: Some(input_dataset_did),
                ..odf::metadata::datasets::DatasetRef::default()
            },
        }
    }
}

impl TaskErrorPayload for InputDatasetCompacted {
    const KIND: &'static str = "InputDatasetCompacted";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

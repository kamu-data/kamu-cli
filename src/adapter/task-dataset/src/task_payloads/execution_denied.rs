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

/// The dataset, the target of the task or an input of it, does not exist, or
/// the task may not use it. Which of the two is not told
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ExecutionDenied {
    #[serde_as(as = "odf::metadata::serde::yaml::datasets::DatasetRef")]
    pub dataset: odf::metadata::datasets::DatasetRef,
}

impl ExecutionDenied {
    /// Names the dataset by its DID only: a reader of the task may not be allowed
    /// to see its name
    pub fn new(dataset_did: odf::DatasetID) -> Self {
        Self {
            dataset: odf::metadata::datasets::DatasetRef {
                did: Some(dataset_did),
                ..odf::metadata::datasets::DatasetRef::default()
            },
        }
    }
}

impl TaskErrorPayload for ExecutionDenied {
    const KIND: &'static str = "ExecutionDenied";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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

use crate::{KamuTaskSpec, TaskSpecCommon, TaskSpecCommonInput};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Fetches data from the polling source defined in the dataset's metadata and
/// appends it; one task is one iteration.
///
/// The same operation as ODF's `Ingest`, which names the source as a `Source`
/// resource instead. It stands in for `Ingest` until datasets and their
/// sources become resources.
pub type TaskSpecPollingIngest = KamuTaskSpec<TaskSpecCommon, PollingIngestParams>;

pub type TaskSpecInputPollingIngest = KamuTaskSpec<TaskSpecCommonInput, PollingIngestInputParams>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PollingIngestParams {
    #[serde_as(as = "Option<odf::metadata::serde::yaml::datasets::DatasetHandle>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<odf::metadata::datasets::DatasetHandle>,
    /// Fetch even when the source gives no caching information
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fetch_uncacheable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_records_per_slice: Option<u64>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PollingIngestInputParams {
    #[serde_as(
        as = "Option<odf::metadata::serde::yaml::StructOrString<odf::metadata::serde::yaml::datasets::DatasetRef>>"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<odf::metadata::datasets::DatasetRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fetch_uncacheable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_records_per_slice: Option<u64>,
}

impl PollingIngestInputParams {
    /// The stored form, before the target is resolved
    pub(crate) fn into_unresolved(self) -> PollingIngestParams {
        PollingIngestParams {
            target: None,
            fetch_uncacheable: self.fetch_uncacheable,
            target_records_per_slice: self.target_records_per_slice,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

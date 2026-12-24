// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::{
    KamuTaskSpec,
    TaskKindDocuments,
    TaskSpecCanonicalizationError,
    TaskSpecCommon,
    TaskSpecCommonInput,
    TypedTaskKind,
};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Fetches data from the dataset's polling source and appends it; one task is
/// one iteration.
///
/// The same operation as ODF's `Ingest`, which names the source as a `Source`
/// resource instead. Kamu has no such resource: a source is defined in the
/// dataset's metadata.
pub type TaskSpecPollingIngest = KamuTaskSpec<TaskSpecCommon, PollingIngestParams>;

pub type TaskSpecInputPollingIngest = KamuTaskSpec<TaskSpecCommonInput, PollingIngestInputParams>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct PollingIngestParams {
    #[serde_as(as = "Option<odf::metadata::serde::yaml::datasets::DatasetHandle>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<odf::DatasetHandle>,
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

/// Kamu's `PollingIngest`
pub struct PollingIngestTaskKind;

impl TypedTaskKind for PollingIngestTaskKind {
    const KIND: &'static str = "https://kamu.dev/schemas/tasks/v1alpha1/PollingIngest";
    const HAS_TARGET: bool = true;

    const DOCUMENTS: Option<TaskKindDocuments> = Some(TaskKindDocuments {
        stored: include_str!("../../schemas/tasks/v1alpha1/PollingIngest.json"),
        input: include_str!("../../schemas/tasks/v1alpha1/PollingIngestInput.json"),
    });
    type Spec = TaskSpecPollingIngest;

    fn read_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self::Spec, serde_json::Error> {
        TaskSpecPollingIngest::from_fields(fields)
    }

    fn write_fields(
        spec: &Self::Spec,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        spec.to_fields()
    }

    fn check_manifest_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), serde_json::Error> {
        TaskSpecInputPollingIngest::from_fields(fields).map(|_| ())
    }

    fn canonicalized(mut spec: Self::Spec) -> Result<Self::Spec, TaskSpecCanonicalizationError> {
        if spec.params.target_records_per_slice == Some(0) {
            return Err(TaskSpecCanonicalizationError::refused(
                "targetRecordsPerSlice must be at least 1",
            ));
        }
        spec.params.fetch_uncacheable.get_or_insert(false);
        Ok(spec)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

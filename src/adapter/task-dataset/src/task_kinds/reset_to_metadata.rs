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
    TaskSpecCommon,
    TaskSpecCommonInput,
    TypedTaskKind,
};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Drops all data of a dataset and keeps its metadata, so a derivative can be
/// recomputed from scratch.
///
/// Not ODF's `Reset`: that moves a reference back to an earlier block and
/// drops the metadata after it too, while this rewrites the chain without its
/// data blocks.
pub type TaskSpecResetToMetadata = KamuTaskSpec<TaskSpecCommon, ResetToMetadataParams>;

pub type TaskSpecInputResetToMetadata =
    KamuTaskSpec<TaskSpecCommonInput, ResetToMetadataInputParams>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ResetToMetadataParams {
    #[serde_as(as = "Option<odf::metadata::serde::yaml::datasets::DatasetHandle>")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<odf::DatasetHandle>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ResetToMetadataInputParams {
    #[serde_as(
        as = "Option<odf::metadata::serde::yaml::StructOrString<odf::metadata::serde::yaml::datasets::DatasetRef>>"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<odf::metadata::datasets::DatasetRef>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Kamu's `ResetToMetadata`
pub struct ResetToMetadataTaskKind;

impl TypedTaskKind for ResetToMetadataTaskKind {
    const KIND: &'static str = "https://kamu.dev/schemas/tasks/v1alpha1/ResetToMetadata";
    const HAS_TARGET: bool = true;

    const DOCUMENTS: Option<TaskKindDocuments> = Some(TaskKindDocuments {
        stored: include_str!("../../schemas/tasks/v1alpha1/ResetToMetadata.json"),
        input: include_str!("../../schemas/tasks/v1alpha1/ResetToMetadataInput.json"),
    });
    type Spec = TaskSpecResetToMetadata;

    fn read_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self::Spec, serde_json::Error> {
        TaskSpecResetToMetadata::from_fields(fields)
    }

    fn write_fields(
        spec: &Self::Spec,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        spec.to_fields()
    }

    fn check_manifest_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), serde_json::Error> {
        TaskSpecInputResetToMetadata::from_fields(fields).map(|_| ())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

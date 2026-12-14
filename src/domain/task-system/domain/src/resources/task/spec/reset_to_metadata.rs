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
    pub target: Option<odf::metadata::datasets::DatasetHandle>,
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

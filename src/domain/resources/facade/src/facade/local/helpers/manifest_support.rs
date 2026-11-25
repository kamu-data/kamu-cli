// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{
    Description,
    ResourceHeadersInput,
    ResourceHeadersInputExt,
    ResourceManifest,
    ResourceRef,
    ResourceWarning,
    description_annotation_type_ref,
    resource_label_not_indexed_warning,
    resource_missing_description_warning,
};
use odf::metadata::resources::ResourceExtensionValue;

use crate::{ApplyManifestError, ParseResourceManifestError, ResourceManifestFormat};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn parse_manifest(
    format: ResourceManifestFormat,
    manifest: &str,
) -> Result<ResourceManifest, ParseResourceManifestError> {
    match format {
        ResourceManifestFormat::Json => {
            serde_json::from_str(manifest).map_err(|e| ParseResourceManifestError {
                message: format!("input is not valid JSON: {e}"),
            })
        }
        ResourceManifestFormat::Yaml => {
            serde_yaml::from_str(manifest).map_err(|e| ParseResourceManifestError {
                message: format!("input is not valid YAML: {e}"),
            })
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn make_apply_headers(
    name: Option<&str>,
    target_account: &odf::ResourceOwnerHandle,
    labels: Vec<(kamu_resources::TypeRef, ResourceExtensionValue)>,
    annotations: Vec<(kamu_resources::TypeRef, ResourceExtensionValue)>,
    owner_references: Vec<ResourceRef>,
) -> Result<ResourceHeadersInput, ApplyManifestError> {
    ResourceHeadersInputExt::try_new(
        Some(target_account.clone().into()),
        name,
        labels,
        annotations,
    )
    .and_then(|headers| headers.try_with_owner_references(owner_references))
    .map_err(Into::into)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn collect_manifest_header_warnings(
    annotations: &[(kamu_resources::TypeRef, ResourceExtensionValue)],
) -> Vec<ResourceWarning> {
    let mut warnings = Vec::new();

    let description = annotations
        .iter()
        .find(|(key, _)| *key == description_annotation_type_ref())
        .and_then(|(_, value)| value.decode::<Description>().ok());

    if description.is_none_or(|description| description.as_str().trim().is_empty()) {
        warnings.push(resource_missing_description_warning());
    }

    warnings
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn collect_non_indexable_label_warnings(
    labels: &[(kamu_resources::TypeRef, ResourceExtensionValue)],
) -> Vec<ResourceWarning> {
    labels
        .iter()
        .filter(|(_, value)| value.as_string().is_none())
        .map(|(key, _)| resource_label_not_indexed_warning(key))
        .collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn serialize_manifest(
    manifest: &ResourceManifest,
    format: ResourceManifestFormat,
) -> Result<String, InternalError> {
    match format {
        ResourceManifestFormat::Json => serde_json::to_string_pretty(manifest).int_err(),
        ResourceManifestFormat::Yaml => serde_yaml::to_string(manifest).int_err(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

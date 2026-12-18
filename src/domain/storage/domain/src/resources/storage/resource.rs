// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use event_sourcing::*;
use kamu_resources::{
    DeclarativeResource,
    DeclarativeResourceState,
    ResourceEventStore,
    ResourceListColumnDataType,
    ResourceListColumnDefinition,
    ResourceListColumnValue,
    ResourceListColumnValueView,
    ResourceListColumnVisibility,
    ResourcePresentation,
    ResourcePresentationDefinition,
    ResourceSchemaProvider,
    ResourceSelectorName,
    ResourceStatusRules,
    TypeUri,
};

use crate::{StorageProviderSpec, StorageSpec, StorageState};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Aggregate, Debug)]
pub struct StorageResource(pub(crate) Aggregate<StorageState, ResourceEventStore<StorageState>>);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl StorageResource {
    fn provider_detail(spec: &StorageSpec) -> String {
        match &spec.provider {
            StorageProviderSpec::LocalFs(local_fs) => local_fs.workspace_path.clone(),
            StorageProviderSpec::S3(s3) => s3.bucket.to_string(),
            StorageProviderSpec::Ipfs(ipfs) => ipfs
                .gateway
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_else(|| "-".to_string()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceSchemaProvider for StorageResource {
    // There is no ODF-generated `Storage` type yet, so the literal lives here
    const SCHEMA_STR: &'static str = "https://opendatafabric.org/schemas/storage/v1alpha1/Storage";

    fn type_uri() -> &'static TypeUri {
        static STORAGE_SCHEMA: std::sync::LazyLock<TypeUri> =
            std::sync::LazyLock::new(|| TypeUri::new_unchecked(StorageResource::SCHEMA_STR));
        &STORAGE_SCHEMA
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl DeclarativeResource for StorageResource {
    type Spec = StorageSpec;
    type SpecInput = StorageSpec; // first candidate for a real split once reference resolution lands
    type ResourceState = StorageState;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceStatusRules for StorageResource {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const SELECTOR_ALIASES: &[ResourceSelectorName] = &[
    ResourceSelectorName::new_unchecked_static("storages"),
    ResourceSelectorName::new_unchecked_static("st"),
];

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourcePresentation for StorageResource {
    const PRESENTATION: ResourcePresentationDefinition = ResourcePresentationDefinition::new(
        ResourceSelectorName::new_unchecked_static("Storage"),
        SELECTOR_ALIASES,
        &[
            ResourceListColumnDefinition {
                key: "provider",
                header: "Provider",
                data_type: ResourceListColumnDataType::String,
                visibility: ResourceListColumnVisibility::Default,
            },
            ResourceListColumnDefinition {
                key: "detail",
                header: "Detail",
                data_type: ResourceListColumnDataType::String,
                visibility: ResourceListColumnVisibility::WideOnly,
            },
        ],
    );

    fn list_column_values(state: &Self::ResourceState) -> Vec<ResourceListColumnValueView> {
        vec![
            ResourceListColumnValueView {
                key: "provider".to_string(),
                value: ResourceListColumnValue::String(state.spec().provider.kind().to_string()),
            },
            ResourceListColumnValueView {
                key: "detail".to_string(),
                value: ResourceListColumnValue::String(Self::provider_detail(state.spec())),
            },
        ]
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

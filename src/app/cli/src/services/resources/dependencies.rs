// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;

use super::r#impl::{
    ResourceFacadeFactoryImpl,
    ResourceManifestDiscoveryServiceImpl,
    ResourceManifestExecutionServiceImpl,
    ResourceSelectionResolutionServiceImpl,
    ResourceSelectionSyntaxServiceImpl,
    ResourceSelectorResolutionServiceImpl,
    ResourceSummaryServiceImpl,
    ResourceTypeLookupServiceImpl,
};
use crate::resources::ResourceTargetLookupService;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<ResourceFacadeFactoryImpl>();
    catalog_builder.add::<ResourceTypeLookupServiceImpl>();
    catalog_builder.add::<ResourceManifestDiscoveryServiceImpl>();
    catalog_builder.add::<ResourceManifestExecutionServiceImpl>();
    catalog_builder.add::<ResourceSelectionResolutionServiceImpl>();
    catalog_builder.add::<ResourceSelectionSyntaxServiceImpl>();
    catalog_builder.add::<ResourceSelectorResolutionServiceImpl>();
    catalog_builder.add::<ResourceSummaryServiceImpl>();
    catalog_builder.add::<ResourceTargetLookupService>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

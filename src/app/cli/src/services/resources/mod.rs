// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod current_targets;
mod delete_request_resolver;
mod r#impl;
mod list_resources_scope;
mod resource_changes;
mod resource_facade_factory;
mod resource_list_renderer;
mod resource_listing;
mod resource_manifest_discovery_service;
mod resource_manifest_execution_service;
mod resource_selection_resolution_service;
mod resource_selection_syntax_service;
mod resource_selector_resolution_service;
mod resource_summary_service;
mod resource_target_lookup_service;
mod resource_type_lookup_service;
mod resource_update_times;
#[cfg(test)]
mod test_resource_views;

pub use current_targets::*;
pub(crate) use delete_request_resolver::*;
use dill::CatalogBuilder;
pub use r#impl::{
    ANY_SELECTOR,
    DATASET_TARGET,
    DATASETS_TARGET,
    ResourceLabelSelectorParser,
    ResourceSelectionScanner,
    is_dataset_target,
    is_resource_id,
    usage_error_at,
};
pub use list_resources_scope::*;
pub use resource_changes::*;
pub use resource_facade_factory::*;
pub use resource_list_renderer::*;
pub use resource_listing::*;
pub use resource_manifest_discovery_service::*;
pub use resource_manifest_execution_service::*;
pub use resource_selection_resolution_service::*;
pub use resource_selection_syntax_service::*;
pub use resource_selector_resolution_service::*;
pub use resource_summary_service::*;
pub use resource_target_lookup_service::*;
pub use resource_type_lookup_service::*;
pub(crate) use resource_update_times::*;
#[cfg(test)]
pub(crate) use test_resource_views::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<r#impl::ResourceFacadeFactoryImpl>();
    catalog_builder.add::<r#impl::ResourceTypeLookupServiceImpl>();
    catalog_builder.add::<r#impl::ResourceManifestDiscoveryServiceImpl>();
    catalog_builder.add::<r#impl::ResourceManifestExecutionServiceImpl>();
    catalog_builder.add::<r#impl::ResourceSelectionResolutionServiceImpl>();
    catalog_builder.add::<r#impl::ResourceSelectionSyntaxServiceImpl>();
    catalog_builder.add::<r#impl::ResourceSelectorResolutionServiceImpl>();
    catalog_builder.add::<r#impl::ResourceSummaryServiceImpl>();
    catalog_builder.add::<ResourceTargetLookupService>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

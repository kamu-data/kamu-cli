// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;
use kamu_resources_services::{
    ResourceCrudDispatcherImpl,
    ResourcePresentationDispatcherImpl,
    register_resource_service_layer,
};
use kamu_storage::StorageResource;

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    register_resource_service_layer::<StorageControllerSpec>(catalog_builder);
    catalog_builder.add::<ResourceCrudDispatcherImpl<StorageResource>>();
    catalog_builder.add::<ResourcePresentationDispatcherImpl<StorageResource>>();
    catalog_builder.add::<StorageReconcilerImpl>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

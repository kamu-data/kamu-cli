// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;
use kamu_configuration::{SecretSetResource, VariableSetResource};
use kamu_resources_services::{
    ResourceCrudDispatcherImpl,
    ResourcePresentationDispatcherImpl,
    register_resource_service_layer,
};

use crate::message_handlers::{
    ConfigurationDatasetLifecycleMessageConsumer,
    ConfigurationResourceLifecycleMessageConsumer,
};
use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<ConfigurationResourceLifecycleMessageConsumer>();
    catalog_builder.add::<ConfigurationDatasetLifecycleMessageConsumer>();

    register_resource_service_layer::<VariableSetControllerSpec>(catalog_builder);
    catalog_builder.add::<ResourceCrudDispatcherImpl<VariableSetResource>>();
    catalog_builder.add::<ResourcePresentationDispatcherImpl<VariableSetResource>>();
    catalog_builder.add::<VariableSetReconcilerImpl>();

    register_resource_service_layer::<SecretSetControllerSpec>(catalog_builder);
    catalog_builder.add::<ResourceCrudDispatcherImpl<SecretSetResource>>();
    catalog_builder.add::<ResourcePresentationDispatcherImpl<SecretSetResource>>();
    catalog_builder.add::<SecretSetReconcilerImpl>();
    catalog_builder.add::<SecretSetSpecSanitizer>();
    catalog_builder.add::<SecretSetSpecViewDispatcher>();

    register_configuration_label_schema_dispatchers(catalog_builder);

    // Two resolvers on purpose: ingest reads the reconciled projection, the
    // UI-facing GraphQL path reads the accepted spec so it is read-your-writes
    // consistent. See `docs/internal/resources-framework.md` (Read path).
    catalog_builder.add::<DatasetEnvVarResolverImpl>();
    catalog_builder.add::<DatasetEnvVarSpecResolverImpl>();
    catalog_builder.add::<DatasetEnvVarMutationAdapterImpl>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;
use event_sourcing::EventStore;

use crate::domain::{
    ApplyResourceUseCase,
    DeclarativeResource,
    EventSourcedResource,
    RequestResourcesDeletionUseCase,
    ResourceLifecyclePrimitives,
    ResourcePersistenceService,
    ResourceSchemaProvider,
};
use crate::{
    ApplyResourceUseCaseImpl,
    RequestResourcesDeletionUseCaseImpl,
    ResourceAggregateLoaderImpl,
    ResourceEventStoreBridge,
    ResourceLifecyclePrimitivesImpl,
    ResourcePersistenceServiceImpl,
    SimpleResourceController,
    SimpleResourceControllerSpec,
    TypedResourceCrudDispatcherImpl,
    TypedResourceQueryServiceImpl,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Registers the service layer of a resource type whose
/// `SimpleResourceReconciler` the controller runtime drives, through the
/// [`SimpleResourceController`] that `S` names
pub fn register_resource_service_layer<S>(catalog_builder: &mut CatalogBuilder)
where
    S: SimpleResourceControllerSpec,
    ResourceEventStoreBridge<S::Resource>:
        EventStore<<S::Resource as DeclarativeResource>::ResourceState>,
    ResourcePersistenceServiceImpl<S::Resource>: ResourcePersistenceService<S::Resource>,
    ResourceLifecyclePrimitivesImpl<S::Resource>: ResourceLifecyclePrimitives<S::Resource>,
    ApplyResourceUseCaseImpl<S::Resource>: ApplyResourceUseCase<S::Resource>,
    RequestResourcesDeletionUseCaseImpl<S::Resource>: RequestResourcesDeletionUseCase<S::Resource>,
{
    register_resource_service_layer_without_controller::<S::Resource>(catalog_builder);
    catalog_builder.add::<SimpleResourceController<S>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Registers the service layer of a resource type that brings its own
/// `ResourceController` instead of a `SimpleResourceReconciler`
pub fn register_resource_service_layer_without_controller<R>(catalog_builder: &mut CatalogBuilder)
where
    R: EventSourcedResource + ResourceSchemaProvider + 'static,
    ResourceEventStoreBridge<R>: EventStore<R::ResourceState>,
    ResourcePersistenceServiceImpl<R>: ResourcePersistenceService<R>,
    ResourceLifecyclePrimitivesImpl<R>: ResourceLifecyclePrimitives<R>,
    ApplyResourceUseCaseImpl<R>: ApplyResourceUseCase<R>,
    RequestResourcesDeletionUseCaseImpl<R>: RequestResourcesDeletionUseCase<R>,
{
    catalog_builder.add::<ApplyResourceUseCaseImpl<R>>();
    catalog_builder.add::<RequestResourcesDeletionUseCaseImpl<R>>();
    catalog_builder.add::<ResourceEventStoreBridge<R>>();
    catalog_builder.add::<ResourceAggregateLoaderImpl<R>>();
    catalog_builder.add::<ResourceLifecyclePrimitivesImpl<R>>();
    catalog_builder.add::<ResourcePersistenceServiceImpl<R>>();
    catalog_builder.add::<TypedResourceQueryServiceImpl<R>>();
    catalog_builder.add::<TypedResourceCrudDispatcherImpl<R>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

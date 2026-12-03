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
use serde::Serialize;

use crate::domain::{
    ApplyResourceUseCase,
    DeclarativeResource,
    EventSourcedResource,
    InvariantViolationOf,
    ManagedResource,
    RequestResourcesDeletionUseCase,
    ResourceCrudDispatcher,
    ResourceLifecycleService,
    ResourcePresentation,
    ResourcePresentationDispatcher,
};
use crate::{
    ApplyResourceUseCaseImpl,
    RequestResourcesDeletionUseCaseImpl,
    ResourceCrudDispatcherImpl,
    ResourceEventStoreBridge,
    ResourceLifecycleServiceImpl,
    ResourcePersistenceServiceImpl,
    ResourcePresentationDispatcherImpl,
    SimpleResourceController,
    SimpleResourceControllerSpec,
    TypedResourceQueryServiceImpl,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Registers the service layer of a resource type whose
/// `SimpleResourceReconciler` the controller runtime drives, through the
/// [`SimpleResourceController`] that `S` names
pub fn register_resource_service_layer<S>(catalog_builder: &mut CatalogBuilder)
where
    S: SimpleResourceControllerSpec,
    S::Resource: ResourcePresentation,
    ResourceEventStoreBridge<S::Resource>:
        EventStore<<S::Resource as DeclarativeResource>::ResourceState>,
    <S::Resource as ManagedResource>::LifecycleError:
        InvariantViolationOf<<S::Resource as DeclarativeResource>::ResourceState>,
    <S::Resource as DeclarativeResource>::Spec: Serialize,
    ResourceLifecycleServiceImpl<S::Resource>: ResourceLifecycleService<S::Resource>,
    ApplyResourceUseCaseImpl<S::Resource>: ApplyResourceUseCase<S::Resource>,
    RequestResourcesDeletionUseCaseImpl<S::Resource>: RequestResourcesDeletionUseCase<S::Resource>,
    ResourceCrudDispatcherImpl<S::Resource>: ResourceCrudDispatcher,
    ResourcePresentationDispatcherImpl<S::Resource>: ResourcePresentationDispatcher,
{
    register_resource_service_layer_without_controller::<S::Resource>(catalog_builder);
    catalog_builder.add::<SimpleResourceController<S>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Registers the service layer of a resource type that brings its own
/// `ResourceController` instead of a `SimpleResourceReconciler`
pub fn register_resource_service_layer_without_controller<R>(catalog_builder: &mut CatalogBuilder)
where
    R: EventSourcedResource + ResourcePresentation + 'static,
    ResourceEventStoreBridge<R>: EventStore<R::ResourceState>,
    R::LifecycleError: InvariantViolationOf<R::ResourceState>,
    R::Spec: Serialize,
    ResourceLifecycleServiceImpl<R>: ResourceLifecycleService<R>,
    ApplyResourceUseCaseImpl<R>: ApplyResourceUseCase<R>,
    RequestResourcesDeletionUseCaseImpl<R>: RequestResourcesDeletionUseCase<R>,
    ResourceCrudDispatcherImpl<R>: ResourceCrudDispatcher,
    ResourcePresentationDispatcherImpl<R>: ResourcePresentationDispatcher,
{
    catalog_builder.add::<ApplyResourceUseCaseImpl<R>>();
    catalog_builder.add::<ResourceCrudDispatcherImpl<R>>();
    catalog_builder.add::<ResourcePresentationDispatcherImpl<R>>();
    catalog_builder.add::<RequestResourcesDeletionUseCaseImpl<R>>();
    catalog_builder.add::<ResourceEventStoreBridge<R>>();
    catalog_builder.add::<ResourceLifecycleServiceImpl<R>>();
    catalog_builder.add::<ResourcePersistenceServiceImpl<R>>();
    catalog_builder.add::<TypedResourceQueryServiceImpl<R>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

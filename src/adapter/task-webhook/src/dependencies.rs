// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;
use kamu_resources_services::ResourceExtensionSchemaDispatcherImpl;
use kamu_task_system_services::{TaskWorkerAgent, TypedTaskKindSpec};

use super::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<DeliverWebhookTaskPlanner>();
    catalog_builder.add::<DeliverWebhookTaskRunner>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The `WebhookDelivery` kind of `Task` resources and its worker. Every
/// process registers them, since apply accepts the kinds that have a plug-in
/// and admission those that have a worker; only the API server runs the
/// worker's agent
pub fn register_worker_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<TypedTaskKindSpec<WebhookDeliveryTaskKind>>();
    catalog_builder
        .add::<ResourceExtensionSchemaDispatcherImpl<WebhookDeliveryProgressConditionSchema>>();
    catalog_builder.add::<WebhookDeliveryTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<WebhookDeliveryTaskWorker>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

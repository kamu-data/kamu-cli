// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;
use kamu_task_system_services::TaskWorkerAgent;

use super::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<DeliverWebhookTaskPlanner>();
    catalog_builder.add::<DeliverWebhookTaskRunner>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The worker of `Task` resources. Every process registers it, since admission
/// accepts the kinds that have one; only the API server runs its agent
pub fn register_worker_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<WebhookDeliveryTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<WebhookDeliveryTaskWorker>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

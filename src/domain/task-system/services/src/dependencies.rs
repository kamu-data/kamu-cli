// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;
use kamu_resources_services::register_resource_service_layer_without_controller;
use kamu_task_system::{ProbeTaskKind, TaskResource};

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Everything a process needs for `Task` resources. A CLI command needs it too:
/// it applies tasks and admits them, which asks for the kinds that have a
/// worker. Only the API server runs the workers' agents
pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    register_task_resource_dependencies(catalog_builder);
    register_worker_runtime_dependencies(catalog_builder);
    register_worker_dependencies(catalog_builder);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task worker runtime, without any worker
pub(crate) fn register_worker_runtime_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<TaskWorkerMetrics>();
    catalog_builder.add::<TaskWorkerRegistry>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task workers and their agents, one worker per task kind
pub fn register_worker_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<ProbeTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<ProbeTaskWorker>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The `Task` resource type and its lifecycle controller
pub fn register_task_resource_dependencies(catalog_builder: &mut CatalogBuilder) {
    register_resource_service_layer_without_controller::<TaskResource>(catalog_builder);
    register_task_condition_schema_dispatchers(catalog_builder);
    catalog_builder.add::<SyncEndpointResolverImpl>();
    catalog_builder.add::<TaskKindRegistry>();
    catalog_builder.add::<TypedTaskKindSpec<ProbeTaskKind>>();
    catalog_builder.add::<TaskSpecPreApply>();
    catalog_builder.add::<TaskResourcePlacement>();
    catalog_builder.add::<TaskResourceOperationGuard>();
    catalog_builder.add::<TaskController>();
    catalog_builder.add::<TaskQueueService>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The agent and scheduler of the tasks that are not resources, which only the
/// API server has
pub fn register_server_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<TaskAgentImpl>();
    catalog_builder.add::<TaskAgentMetrics>();
    catalog_builder.add::<TaskSchedulerImpl>();

    catalog_builder.add::<ProbeTaskPlanner>();
    catalog_builder.add::<ProbeTaskRunner>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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
use kamu_task_system::TaskResource;

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task worker runtime, for every process: admission asks the registry
/// in a CLI command too. Only the API server runs the workers' agents
pub fn register_worker_runtime_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<TaskWorkerMetrics>();
    catalog_builder.add::<TaskWorkerRegistry>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The `Task` resource type, for every process: CLI commands apply tasks too.
/// The task controller comes separately.
pub fn register_task_resource_dependencies(catalog_builder: &mut CatalogBuilder) {
    register_resource_service_layer_without_controller::<TaskResource>(catalog_builder);
    register_task_condition_schema_dispatchers(catalog_builder);
    catalog_builder.add::<TaskSpecPreApply>();
    catalog_builder.add::<TaskResourcePlacement>();
    catalog_builder.add::<TaskResourceOperationGuard>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<TaskAgentImpl>();
    catalog_builder.add::<TaskAgentMetrics>();
    catalog_builder.add::<TaskSchedulerImpl>();

    catalog_builder.add::<ProbeTaskPlanner>();
    catalog_builder.add::<ProbeTaskRunner>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

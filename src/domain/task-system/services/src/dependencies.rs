// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::CatalogBuilder;

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task worker runtime, for every process: admission asks the registry
/// in a CLI command too. Only the API server runs the workers' agents
pub fn register_worker_runtime_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<TaskWorkerMetrics>();
    catalog_builder.add::<TaskWorkerRegistry>();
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

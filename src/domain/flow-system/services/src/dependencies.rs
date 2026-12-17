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

pub fn register_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<FlowConfigurationServiceImpl>();
    catalog_builder.add::<FlowTriggerServiceImpl>();
    catalog_builder.add::<FlowQueryServiceImpl>();
    catalog_builder.add::<FlowRunServiceImpl>();
    catalog_builder.add::<FlowSensorDispatcherImpl>();

    catalog_builder.add::<FlowAbortHelper>();
    catalog_builder.add::<FlowSchedulingServiceImpl>();
    catalog_builder.add::<FlowTaskService>();
    catalog_builder.add::<FlowTaskProgressService>();
    catalog_builder.add::<FlowTaskMessageConsumer>();

    catalog_builder.add::<FlowProcessStateProjector>();
    catalog_builder.add::<FlowActivationLinkProjector>();

    catalog_builder.add::<FlowControllerSystemGC>();

    catalog_builder.add::<FlowAgentImpl>();
    catalog_builder.add::<FlowAgentMetrics>();
    catalog_builder.add::<FlowCompletionMetrics>();
    catalog_builder.add::<FlowSystemEventAgentImpl>();
    catalog_builder.add::<FlowSystemEventAgentMetrics>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

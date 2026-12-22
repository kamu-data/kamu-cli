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
    catalog_builder.add::<UpdateDatasetTaskPlanner>();
    catalog_builder.add::<CompactionDatasetTaskPlanner>();
    catalog_builder.add::<ResetDatasetTaskPlanner>();
    catalog_builder.add::<VerifyDatasetTaskPlanner>();
    catalog_builder.add::<PushDatasetTaskPlanner>();

    catalog_builder.add::<UpdateDatasetTaskRunner>();
    catalog_builder.add::<CompactionDatasetTaskRunner>();
    catalog_builder.add::<ResetDatasetTaskRunner>();
    catalog_builder.add::<VerifyDatasetTaskRunner>();
    catalog_builder.add::<PushDatasetTaskRunner>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The workers of `Task` resources. Every process registers them, since
/// admission accepts the kinds that have one; only the API server runs their
/// agents
pub fn register_worker_dependencies(catalog_builder: &mut CatalogBuilder) {
    catalog_builder.add::<TransformTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<TransformTaskWorker>>();

    catalog_builder.add::<PollingIngestTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<PollingIngestTaskWorker>>();

    catalog_builder.add::<CompactionTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<CompactionTaskWorker>>();

    catalog_builder.add::<ResetToMetadataTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<ResetToMetadataTaskWorker>>();

    catalog_builder.add::<ResetTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<ResetTaskWorker>>();

    catalog_builder.add::<VerifyTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<VerifyTaskWorker>>();

    catalog_builder.add::<SyncFromTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<SyncFromTaskWorker>>();

    catalog_builder.add::<SyncToTaskWorker>();
    catalog_builder.add::<TaskWorkerAgent<SyncToTaskWorker>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

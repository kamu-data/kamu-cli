// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_task_system::task_definition_struct! {
    pub struct TaskDefinitionDatasetPush {
        pub target: odf::DatasetHandle,
        pub destination: odf::metadata::tasks::SyncEndpoint,
        pub force: bool,
        pub create_if_not_exists: bool,
        pub started_by_administrator: bool,
    }
    => "dev.kamu.tasks.dataset.push"
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

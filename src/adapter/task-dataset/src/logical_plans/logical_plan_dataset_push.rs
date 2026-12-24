// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_task_system::logical_plan_struct! {
    /// A task to push a dataset to a remote one. References in the
    /// destination's `auth` are resolved to handles before the plan is made
    #[serde_with::serde_as]
    pub struct LogicalPlanDatasetPush {
        pub dataset_id: odf::DatasetID,
        #[serde_as(as = "odf::metadata::serde::yaml::tasks::SyncEndpoint")]
        pub destination: odf::metadata::tasks::SyncEndpoint,
        pub force: bool,
        pub create_if_not_exists: bool,
        /// Whether an administrator started the push, so that it may reach any
        /// network address
        #[serde(default)]
        pub started_by_administrator: bool,
    }
    => "PushDataset"
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

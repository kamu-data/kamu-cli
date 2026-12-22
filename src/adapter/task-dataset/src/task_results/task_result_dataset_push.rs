// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::SyncResultPayload;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_task_system::task_result_struct! {
    pub struct TaskResultDatasetPush {
        /// What the push committed. None when the remote was at the head
        /// already
        pub sync_result: Option<SyncResultPayload>,
    }
    => "PushDatasetResult"
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use dill::Catalog;
use internal_error::InternalError;
use kamu_task_system::TaskID;

use crate::FlowID;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait FlowAgentTestDriver: Sync + Send {
    /// Pretends it is time to schedule the given flow that was in Queued state.
    /// `None` if the flow failed instead, as its task was refused
    async fn mimic_flow_scheduled(
        &self,
        target_catalog: &Catalog,
        flow_id: FlowID,
        schedule_time: DateTime<Utc>,
    ) -> Result<Option<TaskID>, InternalError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

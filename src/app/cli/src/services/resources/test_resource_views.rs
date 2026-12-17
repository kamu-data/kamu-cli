// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::DateTime;
use kamu_resources::{ResourceID, ResourcePhase, ResourceStatusSummaryView, ResourceSummaryView};
use uuid::Uuid;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A task as a search returns it; `updated_at` is in seconds
pub(crate) fn task_summary_view(
    name: &str,
    updated_at: i64,
    phase: ResourcePhase,
) -> ResourceSummaryView {
    let updated_at = DateTime::from_timestamp(updated_at, 0).unwrap();
    ResourceSummaryView {
        schema: odf::metadata::tasks::Task::type_uri().clone(),
        id: ResourceID::new(Uuid::new_v4()),
        name: name.parse().unwrap(),
        description: None,
        generation: 1,
        created_at: updated_at,
        updated_at,
        status: Some(ResourceStatusSummaryView {
            phase: Some(phase),
            observed_generation: None,
            observed_at: None,
            reconciled_generation: None,
            reconciled_at: None,
        }),
        list_values: Vec::new(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

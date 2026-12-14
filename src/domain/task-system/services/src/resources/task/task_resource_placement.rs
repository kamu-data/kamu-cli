// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_resources::{ResourcePlacement, ResourcePlacementOutcome};
use kamu_task_system::{TaskResource, TaskResourceSpecInput};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Places a task in the account that owns its target, whoever applies it.
/// Kinds without a dataset target keep the default placement.
#[dill::component]
#[dill::interface(dyn ResourcePlacement<TaskResource>)]
pub struct TaskResourcePlacement {}

#[async_trait::async_trait]
impl ResourcePlacement<TaskResource> for TaskResourcePlacement {
    async fn place(
        &self,
        _principal: &odf::metadata::auth::PrincipalHandle,
        spec: &TaskResourceSpecInput,
    ) -> Result<ResourcePlacementOutcome, InternalError> {
        // Placement sees the spec pre-apply prepared, which is canonical
        let target = match spec {
            TaskResourceSpecInput::Canonical(spec) => spec.target(),
            TaskResourceSpecInput::Manifest(_) => None,
        };
        Ok(match target {
            Some(target) => ResourcePlacementOutcome::Account(target.account.clone()),
            None => ResourcePlacementOutcome::Default,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

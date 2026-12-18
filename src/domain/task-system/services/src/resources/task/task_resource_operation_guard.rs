// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use kamu_auth_rebac::RebacService;
use kamu_datasets::{DatasetPermission, DatasetPermissionChecker};
use kamu_resources::{
    DeclarativeResourceState,
    ResourceAccountAccess,
    ResourceAccountOperation,
    ResourceIDNotFoundError,
    ResourceOperation,
    ResourceOperationError,
    ResourceOperationGuard,
    ResourceOperationRequest,
};
use kamu_resources_services::DefaultResourceOperationGuard;
use kamu_task_system::{KamuTaskKind, TaskResource, TaskResourceState};

use crate::{TaskTargetAccessHelper, TaskTargetCheck};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TaskResourceOperationGuard {
    default_guard: Arc<DefaultResourceOperationGuard>,
    target_access_helper: TaskTargetAccessHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn ResourceOperationGuard<TaskResource>)]
impl TaskResourceOperationGuard {
    pub fn new(
        default_guard: Arc<DefaultResourceOperationGuard>,
        dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
        rebac_service: Arc<dyn RebacService>,
    ) -> Self {
        Self {
            default_guard,
            target_access_helper: TaskTargetAccessHelper::new(
                dataset_permission_checker,
                rebac_service,
            ),
        }
    }

    /// Whether the principal acts in the account itself, or as an administrator
    async fn uses_account(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        account: &odf::ResourceOwnerHandle,
    ) -> Result<Result<(), ResourceOperationError>, InternalError> {
        match self
            .default_guard
            .check_account_rule(principal, account)
            .await
        {
            Ok(()) => Ok(Ok(())),
            Err(ResourceOperationError::Internal(err)) => Err(err),
            Err(
                err @ (ResourceOperationError::Access(_) | ResourceOperationError::NotFound(_)),
            ) => Ok(Err(err)),
        }
    }

    /// Checks `permission` on the task's target. A principal who cannot read
    /// the target does not see the task at all.
    async fn check_target(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        resource: &TaskResourceState,
        permission: DatasetPermission,
    ) -> Result<(), ResourceOperationError> {
        let hidden =
            || ResourceOperationError::NotFound(ResourceIDNotFoundError(resource.headers().id));

        let Some(target) = resource.spec().target() else {
            return Err(hidden());
        };
        match self
            .target_access_helper
            .check(principal, target, permission)
            .await?
        {
            TaskTargetCheck::Allowed => Ok(()),
            TaskTargetCheck::Hidden => Err(hidden()),
            TaskTargetCheck::MissingPermission => Err(odf::AccessError::Unauthorized(
                format!(
                    "{permission} permission on dataset '{}' is required",
                    target.name
                )
                .into(),
            )
            .into()),
        }
    }

    fn creation_denied() -> ResourceOperationError {
        odf::AccessError::Unauthorized("Only administrators can create tasks directly".into())
            .into()
    }

    fn webhook_delivery_denied() -> ResourceOperationError {
        odf::AccessError::Unauthorized("Only the node can create webhook delivery tasks".into())
            .into()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ResourceOperationGuard<TaskResource> for TaskResourceOperationGuard {
    async fn check_account(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        account: &odf::ResourceOwnerHandle,
        _operation: ResourceAccountOperation,
    ) -> Result<ResourceAccountAccess, ResourceOperationError> {
        Ok(match self.uses_account(principal, account).await? {
            Ok(()) => ResourceAccountAccess::Allowed,
            Err(_) => ResourceAccountAccess::PerResource,
        })
    }

    async fn check_operation(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        request: &ResourceOperationRequest<'_, TaskResource>,
    ) -> Result<(), ResourceOperationError> {
        // The worker signs whatever payload the spec gives with the secret of
        // the subscription, so whoever creates one can forge an event
        if let ResourceOperation::Create { spec } = &request.operation
            && spec.kind() == KamuTaskKind::WebhookDelivery.uri()
            && !principal.is_node()
        {
            return Err(Self::webhook_delivery_denied());
        }

        if self
            .target_access_helper
            .is_administrator(principal)
            .await?
        {
            return Ok(());
        }

        match &request.operation {
            ResourceOperation::Create { .. } | ResourceOperation::Update { .. } => {
                Err(Self::creation_denied())
            }
            ResourceOperation::Read { resource } => {
                match self.uses_account(principal, request.account).await? {
                    Ok(()) => Ok(()),
                    Err(_) => {
                        self.check_target(principal, resource, DatasetPermission::Read)
                            .await
                    }
                }
            }
            ResourceOperation::Delete { resource } => {
                match self.uses_account(principal, request.account).await? {
                    Ok(()) => Ok(()),
                    Err(_) => {
                        self.check_target(principal, resource, DatasetPermission::Maintain)
                            .await
                    }
                }
            }
            ResourceOperation::List { targets } => {
                // Every task listed has one of the targets, so a principal who
                // reads the targets may read the tasks
                if targets.is_some_and(|targets| targets.all_readable) {
                    Ok(())
                } else {
                    self.uses_account(principal, request.account).await?
                }
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

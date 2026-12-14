// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_auth_rebac::{RebacService, RebacServiceExt};
use kamu_datasets::{DatasetPermission, DatasetPermissionChecker, DatasetPermissionError};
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
use kamu_task_system::{TaskResource, TaskResourceState};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Access to a task follows access to its target dataset:
///
/// | Operation | Allowed to |
/// | --- | --- |
/// | Create, update | Administrators, until execution identity is enforced |
/// | Read | Anyone who reads the target, and the account's own principal |
/// | Delete (cancel) | Anyone who maintains the target, and the account's own principal |
/// | List another account | Administrators |
///
/// A task without a dataset target is visible to its account and to
/// administrators only. Administrators and the node pass every check.
#[dill::component]
#[dill::interface(dyn ResourceOperationGuard<TaskResource>)]
pub struct TaskResourceOperationGuard {
    default_guard: Arc<DefaultResourceOperationGuard>,
    dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
    rebac_service: Arc<dyn RebacService>,
}

impl TaskResourceOperationGuard {
    async fn is_administrator(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
    ) -> Result<bool, InternalError> {
        if principal.is_node() {
            return Ok(true);
        }
        let Some(did) = principal.user_account_did() else {
            return Ok(false);
        };
        self.rebac_service.is_account_admin(&did).await.int_err()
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
        let Ok(principal) = Principal::try_from(principal) else {
            return Err(hidden());
        };

        let check = |permission| {
            self.dataset_permission_checker
                .check_permission(&principal, &target.did, permission)
        };
        match check(permission).await {
            Ok(()) => Ok(()),
            Err(DatasetPermissionError::Internal(err)) => {
                Err(ResourceOperationError::Internal(err))
            }
            Err(DatasetPermissionError::NotFound(_)) => Err(hidden()),
            Err(DatasetPermissionError::Access(_)) if permission == DatasetPermission::Read => {
                Err(hidden())
            }
            Err(DatasetPermissionError::Access(_)) => match check(DatasetPermission::Read).await {
                Ok(()) => Err(odf::AccessError::Unauthorized(
                    format!(
                        "{permission} permission on dataset '{}' is required",
                        target.name
                    )
                    .into(),
                )
                .into()),
                Err(DatasetPermissionError::Internal(err)) => {
                    Err(ResourceOperationError::Internal(err))
                }
                Err(DatasetPermissionError::NotFound(_) | DatasetPermissionError::Access(_)) => {
                    Err(hidden())
                }
            },
        }
    }

    fn creation_denied() -> ResourceOperationError {
        odf::AccessError::Unauthorized("Only administrators can create tasks directly".into())
            .into()
    }
}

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
        if self.is_administrator(principal).await? {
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
            ResourceOperation::List { .. } => self.uses_account(principal, request.account).await?,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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
use kamu_accounts::Principal;
use kamu_auth_rebac::RebacService;
use kamu_datasets::{DatasetPermission, DatasetPermissionChecker, DatasetPermissionError};
use kamu_resources::{
    DeclarativeResourceState,
    ResourceAccountAccess,
    ResourceAccountOperation,
    ResourceIDNotFoundError,
    ResourceListTargets,
    ResourceOperation,
    ResourceOperationError,
    ResourceOperationGuard,
    ResourceOperationRequest,
};
use kamu_resources_services::DefaultResourceOperationGuard;
use kamu_task_system::{TaskKindSpec, TaskResource, TaskResourceState};

use crate::{TaskKindRegistry, TaskTargetAccessHelper, TaskTargetCheck};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TaskResourceOperationGuard {
    default_guard: Arc<DefaultResourceOperationGuard>,
    dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
    task_kind_registry: Arc<TaskKindRegistry>,
    target_access_helper: TaskTargetAccessHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn ResourceOperationGuard<TaskResource>)]
impl TaskResourceOperationGuard {
    pub fn new(
        default_guard: Arc<DefaultResourceOperationGuard>,
        dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
        task_kind_registry: Arc<TaskKindRegistry>,
        rebac_service: Arc<dyn RebacService>,
    ) -> Self {
        Self {
            default_guard,
            task_kind_registry,
            target_access_helper: TaskTargetAccessHelper::new(
                dataset_permission_checker.clone(),
                rebac_service,
            ),
            dataset_permission_checker,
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
    /// the target does not see the task at all, nor a sync whose target they
    /// do not maintain.
    async fn check_target(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        resource: &TaskResourceState,
        permission: DatasetPermission,
    ) -> Result<(), ResourceOperationError> {
        let Some(target) = resource.spec().target() else {
            return Err(Self::hidden(resource));
        };
        match self
            .target_access_helper
            .check(principal, target, permission)
            .await?
        {
            TaskTargetCheck::Allowed => Ok(()),
            TaskTargetCheck::Hidden => Err(Self::hidden(resource)),
            TaskTargetCheck::MissingPermission => {
                if self.permission_to_read(resource) == DatasetPermission::Read {
                    Err(Self::permission_missing(target, permission))
                } else {
                    Err(Self::hidden(resource))
                }
            }
        }
    }

    /// What reading the task takes on its target: `Maintain` for a kind whose
    /// spec names what only maintainers may see, or whose plug-in this node
    /// lacks, else `Read`
    fn permission_to_read(&self, resource: &TaskResourceState) -> DatasetPermission {
        if self
            .task_kind_registry
            .get(resource.spec().kind())
            .is_none_or(TaskKindSpec::read_needs_maintain)
        {
            DatasetPermission::Maintain
        } else {
            DatasetPermission::Read
        }
    }

    /// Whether the principal maintains every target of a search. The search
    /// may return syncs, which only maintainers read
    async fn maintains_all_targets(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        targets: &ResourceListTargets,
    ) -> Result<bool, InternalError> {
        if !targets.all_readable {
            return Ok(false);
        }
        let Ok(principal) = Principal::try_from(principal) else {
            return Ok(false);
        };
        for dataset_id in &targets.dataset_ids {
            match self
                .dataset_permission_checker
                .check_permission(&principal, dataset_id, DatasetPermission::Maintain)
                .await
            {
                Ok(()) => {}
                Err(DatasetPermissionError::Internal(err)) => return Err(err),
                Err(DatasetPermissionError::NotFound(_) | DatasetPermissionError::Access(_)) => {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn hidden(resource: &TaskResourceState) -> ResourceOperationError {
        ResourceOperationError::NotFound(ResourceIDNotFoundError(resource.headers().id))
    }

    /// The target whose maintainers may apply the task. Only administrators
    /// apply one without a target
    fn target_to_maintain(
        maybe_target: Option<&odf::metadata::datasets::DatasetHandle>,
    ) -> Result<&odf::metadata::datasets::DatasetHandle, ResourceOperationError> {
        maybe_target.ok_or_else(|| {
            Self::unauthorized("Only administrators can apply tasks without a target dataset")
        })
    }

    fn permission_missing(
        target: &odf::metadata::datasets::DatasetHandle,
        permission: DatasetPermission,
    ) -> ResourceOperationError {
        Self::unauthorized(format!(
            "{permission} permission on dataset '{}' is required",
            target.name
        ))
    }

    fn unauthorized(message: impl Into<String>) -> ResourceOperationError {
        odf::AccessError::Unauthorized(message.into().into()).into()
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
        if self
            .target_access_helper
            .is_administrator(principal)
            .await?
        {
            return Ok(());
        }

        match &request.operation {
            ResourceOperation::Create { spec } => {
                let target = Self::target_to_maintain(spec.resolved_target())?;
                let permission = DatasetPermission::Maintain;
                match self
                    .target_access_helper
                    .check(principal, target, permission)
                    .await?
                {
                    TaskTargetCheck::Allowed => Ok(()),
                    // Pre-apply already refused a target the principal cannot read
                    TaskTargetCheck::Hidden | TaskTargetCheck::MissingPermission => {
                        Err(Self::permission_missing(target, permission))
                    }
                }
            }
            // The spec cannot change, so the task keeps its target
            ResourceOperation::Update { current, .. } => {
                Self::target_to_maintain(current.spec().target())?;
                self.check_target(principal, current, DatasetPermission::Maintain)
                    .await
            }
            ResourceOperation::Read { resource } => {
                match self.uses_account(principal, request.account).await? {
                    Ok(()) => Ok(()),
                    Err(_) => {
                        let permission = self.permission_to_read(resource);
                        self.check_target(principal, resource, permission).await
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
                // maintains the targets may read the tasks
                if let Some(targets) = targets
                    && self.maintains_all_targets(principal, targets).await?
                {
                    Ok(())
                } else {
                    self.uses_account(principal, request.account).await?
                }
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

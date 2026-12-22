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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a principal may do with a task's target dataset. Shared by the
/// operation guard and the pre-apply step, so that applying a task reveals no
/// more about a dataset than reading a task does.
pub(crate) struct TaskTargetAccessHelper {
    dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
    rebac_service: Arc<dyn RebacService>,
}

impl TaskTargetAccessHelper {
    pub(crate) fn new(
        dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
        rebac_service: Arc<dyn RebacService>,
    ) -> Self {
        Self {
            dataset_permission_checker,
            rebac_service,
        }
    }

    /// The node, or an administrator account
    pub(crate) async fn is_administrator(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
    ) -> Result<bool, InternalError> {
        // A principal of a type this node has no accounts for is no administrator
        let Ok(principal) = Principal::try_from(principal) else {
            return Ok(false);
        };
        self.rebac_service
            .is_principal_admin(&principal)
            .await
            .int_err()
    }

    /// Whether an administrator, or a principal with `Read` on the dataset
    pub(crate) async fn may_read(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        target: &odf::DatasetHandle,
    ) -> Result<bool, InternalError> {
        if self.is_administrator(principal).await? {
            return Ok(true);
        }
        Ok(self
            .check(principal, target, DatasetPermission::Read)
            .await?
            == TaskTargetCheck::Allowed)
    }

    /// Checks `permission` on the dataset by the principal's own grants. A
    /// principal who cannot read the dataset does not see it.
    pub(crate) async fn check(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        target: &odf::DatasetHandle,
        permission: DatasetPermission,
    ) -> Result<TaskTargetCheck, InternalError> {
        let Ok(principal) = Principal::try_from(principal) else {
            return Ok(TaskTargetCheck::Hidden);
        };

        let check = |permission| {
            self.dataset_permission_checker
                .check_permission(&principal, &target.did, permission)
        };
        match check(permission).await {
            Ok(()) => Ok(TaskTargetCheck::Allowed),
            Err(DatasetPermissionError::Internal(err)) => Err(err),
            Err(DatasetPermissionError::NotFound(_)) => Ok(TaskTargetCheck::Hidden),
            Err(DatasetPermissionError::Access(_)) if permission == DatasetPermission::Read => {
                Ok(TaskTargetCheck::Hidden)
            }
            Err(DatasetPermissionError::Access(_)) => match check(DatasetPermission::Read).await {
                Ok(()) => Ok(TaskTargetCheck::MissingPermission),
                Err(DatasetPermissionError::Internal(err)) => Err(err),
                Err(DatasetPermissionError::NotFound(_) | DatasetPermissionError::Access(_)) => {
                    Ok(TaskTargetCheck::Hidden)
                }
            },
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskTargetCheck {
    Allowed,
    /// The principal cannot read the dataset
    Hidden,
    /// The principal reads the dataset but lacks the permission checked
    MissingPermission,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

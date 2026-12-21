// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_accounts::Principal;

use crate::{DatasetOperationRequest, DatasetPermission, DatasetPermissionError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Told by [`crate::DatasetOperationGuard`] of the operations it denies. Work
/// whose denials are to be reported registers one in its catalog
pub trait DatasetOperationAuditor: Send + Sync {
    /// The principal whose denials are reported, when it is not the one the
    /// operation is checked for. The guard then checks the operation for it too,
    /// which changes nothing for the operation itself
    fn audited_principal(&self) -> Option<&Principal>;

    fn on_denied(&self, request: &DatasetOperationRequest, denial: &DatasetOperationDenial);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The first check that an operation failed
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetOperationDenial {
    /// The target or an input of the operation
    pub dataset: odf::DatasetHandle,
    pub permission: DatasetPermission,
    pub reason: DatasetOperationDenialReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum DatasetOperationDenialReason {
    /// The dataset does not exist
    Missing,
    /// The principal may not even read the dataset
    Hidden,
    /// The principal may read the dataset, but lacks the permission
    PermissionMissing,
}

/// A dataset the principal may not read is not found for it
impl From<DatasetOperationDenial> for DatasetPermissionError {
    fn from(denial: DatasetOperationDenial) -> Self {
        use DatasetOperationDenialReason as R;

        let dataset_ref = denial.dataset.as_local_ref();
        match denial.reason {
            R::Missing | R::Hidden => odf::DatasetNotFoundError::new(dataset_ref).into(),
            R::PermissionMissing => Self::not_enough_permissions(dataset_ref, denial.permission),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::iter::once;
use std::slice;
use std::sync::Arc;

use dill::*;
use internal_error::{ErrorIntoInternal, InternalError};
use kamu_accounts::Principal;
use kamu_datasets::{
    ClassifyByAllowanceDatasetPermissionError,
    DatasetOperationAuditor,
    DatasetOperationDenial,
    DatasetOperationDenialReason,
    DatasetOperationGuard,
    DatasetOperationRequest,
    DatasetPermission,
    DatasetPermissionChecker,
    DatasetPermissionError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct DatasetOperationGuardImpl {
    dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
    maybe_auditor: Option<Arc<dyn DatasetOperationAuditor>>,
}

#[component(pub)]
#[interface(dyn DatasetOperationGuard)]
impl DatasetOperationGuardImpl {
    pub fn new(
        dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
        maybe_auditor: Option<Arc<dyn DatasetOperationAuditor>>,
    ) -> Self {
        Self {
            dataset_permission_checker,
            maybe_auditor,
        }
    }

    fn required_permissions(
        request: &DatasetOperationRequest,
    ) -> impl Iterator<Item = (DatasetPermission, &odf::DatasetHandle)> {
        once((request.operation.target_permission(), &request.target)).chain(
            request
                .operation
                .read_inputs()
                .iter()
                .map(|input| (DatasetPermission::Read, input)),
        )
    }

    /// Classifies every distinct (permission, dataset) pair of the requests, one
    /// call per permission, then `Read` of every denied dataset not classified
    /// for it yet, so a denial can tell an unreadable dataset apart
    async fn classify(
        &self,
        principal: &Principal,
        requests: &[DatasetOperationRequest],
    ) -> Result<HashMap<(DatasetPermission, odf::DatasetID), Verdict>, InternalError> {
        let mut handles_by_permission: HashMap<
            DatasetPermission,
            HashMap<odf::DatasetID, odf::DatasetHandle>,
        > = HashMap::new();
        for request in requests {
            for (permission, handle) in Self::required_permissions(request) {
                handles_by_permission
                    .entry(permission)
                    .or_default()
                    .entry(handle.did.clone())
                    .or_insert_with(|| handle.clone());
            }
        }

        let mut verdicts = HashMap::new();
        let mut denied_handles = HashMap::new();
        for (permission, handles) in handles_by_permission {
            self.classify_permission(
                principal,
                permission,
                handles.into_values().collect(),
                &mut verdicts,
                &mut denied_handles,
            )
            .await?;
        }

        let unclassified_for_read = denied_handles
            .into_values()
            .filter(|handle: &odf::DatasetHandle| {
                !verdicts.contains_key(&(DatasetPermission::Read, handle.did.clone()))
            })
            .collect::<Vec<_>>();
        if !unclassified_for_read.is_empty() {
            self.classify_permission(
                principal,
                DatasetPermission::Read,
                unclassified_for_read,
                &mut verdicts,
                &mut HashMap::new(),
            )
            .await?;
        }

        Ok(verdicts)
    }

    async fn classify_permission(
        &self,
        principal: &Principal,
        permission: DatasetPermission,
        handles: Vec<odf::DatasetHandle>,
        verdicts: &mut HashMap<(DatasetPermission, odf::DatasetID), Verdict>,
        denied_handles: &mut HashMap<odf::DatasetID, odf::DatasetHandle>,
    ) -> Result<(), InternalError> {
        let response = self
            .dataset_permission_checker
            .classify_dataset_handles_by_allowance(principal, handles, permission)
            .await?;

        for handle in response.authorized_handles {
            verdicts.insert((permission, handle.did), Verdict::Allowed);
        }
        for (handle, error) in response.unauthorized_handles_with_errors {
            use ClassifyByAllowanceDatasetPermissionError as E;
            let verdict = match error {
                E::NotFound(_) => Verdict::NotFound,
                E::Access(_) => {
                    denied_handles.insert(handle.did.clone(), handle.clone());
                    Verdict::Denied
                }
                E::Internal(e) => return Err(e),
            };
            verdicts.insert((permission, handle.did), verdict);
        }

        Ok(())
    }

    /// The denial of each request, if any, in request order
    async fn find_denials(
        &self,
        principal: &Principal,
        requests: &[DatasetOperationRequest],
    ) -> Result<Vec<Option<DatasetOperationDenial>>, InternalError> {
        let verdicts = self.classify(principal, requests).await?;
        requests
            .iter()
            .map(|request| Self::denial_of(&verdicts, request))
            .collect()
    }

    /// [`Self::find_denials`], reported to the auditor of the catalog, if any
    async fn check(
        &self,
        principal: &Principal,
        requests: &[DatasetOperationRequest],
    ) -> Result<Vec<Option<DatasetOperationDenial>>, InternalError> {
        let denials = self.find_denials(principal, requests).await?;

        if let Some(auditor) = &self.maybe_auditor {
            match auditor.audited_principal() {
                None => Self::report(auditor.as_ref(), requests, &denials),
                Some(audited_principal) => {
                    match self.find_denials(audited_principal, requests).await {
                        Ok(denials) => Self::report(auditor.as_ref(), requests, &denials),
                        // The operation does not depend on it
                        Err(e) => {
                            tracing::error!(error = ?e, error_msg = %e, "Dataset operations could not be audited");
                        }
                    }
                }
            }
        }
        Ok(denials)
    }

    fn report(
        auditor: &dyn DatasetOperationAuditor,
        requests: &[DatasetOperationRequest],
        denials: &[Option<DatasetOperationDenial>],
    ) {
        for (request, denial) in requests.iter().zip(denials) {
            if let Some(denial) = denial {
                auditor.on_denied(request, denial);
            }
        }
    }

    /// The target's denial comes first, then those of the inputs in order
    fn denial_of(
        verdicts: &HashMap<(DatasetPermission, odf::DatasetID), Verdict>,
        request: &DatasetOperationRequest,
    ) -> Result<Option<DatasetOperationDenial>, InternalError> {
        for (permission, handle) in Self::required_permissions(request) {
            if let Some(reason) = Self::denial_reason(verdicts, permission, handle)? {
                return Ok(Some(DatasetOperationDenial {
                    dataset: handle.clone(),
                    permission,
                    reason,
                }));
            }
        }
        Ok(None)
    }

    fn denial_reason(
        verdicts: &HashMap<(DatasetPermission, odf::DatasetID), Verdict>,
        permission: DatasetPermission,
        handle: &odf::DatasetHandle,
    ) -> Result<Option<DatasetOperationDenialReason>, InternalError> {
        use DatasetOperationDenialReason as R;

        Ok(match Self::verdict(verdicts, permission, handle)? {
            Verdict::Allowed => None,
            Verdict::NotFound => Some(R::Missing),
            Verdict::Denied => match Self::verdict(verdicts, DatasetPermission::Read, handle)? {
                Verdict::Allowed => Some(R::PermissionMissing),
                Verdict::NotFound | Verdict::Denied => Some(R::Hidden),
            },
        })
    }

    fn verdict<'a>(
        verdicts: &'a HashMap<(DatasetPermission, odf::DatasetID), Verdict>,
        permission: DatasetPermission,
        handle: &odf::DatasetHandle,
    ) -> Result<&'a Verdict, InternalError> {
        verdicts
            .get(&(permission, handle.did.clone()))
            .ok_or_else(|| {
                format!(
                    "Dataset '{}' was not classified for '{permission}'",
                    handle.alias()
                )
                .int_err()
            })
    }
}

#[async_trait::async_trait]
impl DatasetOperationGuard for DatasetOperationGuardImpl {
    async fn check_operation(
        &self,
        principal: &Principal,
        request: &DatasetOperationRequest,
    ) -> Result<(), DatasetPermissionError> {
        let denials = self.check(principal, slice::from_ref(request)).await?;
        match denials.into_iter().flatten().next() {
            None => Ok(()),
            Some(denial) => Err(denial.into()),
        }
    }

    async fn check_operations(
        &self,
        principal: &Principal,
        requests: &[DatasetOperationRequest],
    ) -> Result<Vec<Result<(), DatasetPermissionError>>, InternalError> {
        let denials = self.check(principal, requests).await?;
        Ok(denials
            .into_iter()
            .map(|maybe_denial| maybe_denial.map_or(Ok(()), |denial| Err(denial.into())))
            .collect())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Outcome of one (permission, dataset) check
enum Verdict {
    Allowed,
    NotFound,
    Denied,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

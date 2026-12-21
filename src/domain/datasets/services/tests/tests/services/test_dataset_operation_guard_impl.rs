// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::mem::take;
use std::sync::{Arc, Mutex};

use internal_error::ErrorIntoInternal;
use kamu_accounts::Principal;
use kamu_datasets::{
    ClassifyByAllowanceDatasetPermissionError,
    ClassifyByAllowanceResponse,
    DatasetOperation,
    DatasetOperationAuditor,
    DatasetOperationDenial,
    DatasetOperationDenialReason,
    DatasetOperationGuard,
    DatasetOperationRequest,
    DatasetPermission,
    DatasetPermissionChecker,
    DatasetPermissionError,
    MockDatasetPermissionChecker,
};
use kamu_datasets_services::DatasetOperationGuardImpl;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_handle_left_out_of_classification_is_internal_error() {
    let harness = DatasetOperationGuardHarness::leaving_handles_unclassified();

    assert_matches!(
        harness.check(DatasetOperation::Compaction).await,
        Err(DatasetPermissionError::Internal(e)) if format!("{e:?}").contains("was not classified")
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_handle_classified_as_internal_is_internal_error() {
    let harness = DatasetOperationGuardHarness::classifying_as_internal();

    assert_matches!(
        harness.check(DatasetOperation::Compaction).await,
        Err(DatasetPermissionError::Internal(e)) if format!("{e:?}").contains("Classification failed")
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_auditor_is_told_why_an_operation_is_denied() {
    let harness = DatasetOperationGuardHarness::denying(None);

    for (input, reason) in [
        ("missing", DatasetOperationDenialReason::Missing),
        ("hidden", DatasetOperationDenialReason::Hidden),
    ] {
        let inputs = ["readable", input, "hidden"].map(DatasetOperationGuardHarness::dataset);
        assert_matches!(
            harness
                .check(DatasetOperation::Transform {
                    inputs: inputs.to_vec()
                })
                .await,
            Err(DatasetPermissionError::NotFound(_))
        );
        assert_eq!(
            harness.take_denials(),
            vec![(input.to_string(), DatasetPermission::Read, reason)]
        );
    }

    assert_matches!(
        harness.check(DatasetOperation::Compaction).await,
        Err(DatasetPermissionError::Access(_))
    );
    assert_eq!(
        harness.take_denials(),
        vec![(
            "foo".to_string(),
            DatasetPermission::Maintain,
            DatasetOperationDenialReason::PermissionMissing
        )]
    );

    harness
        .check(DatasetOperation::PollingIngest)
        .await
        .unwrap();
    assert_eq!(harness.take_denials(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_denials_of_an_audited_principal_leave_the_operation_alone() {
    let harness = DatasetOperationGuardHarness::denying(Some(Principal::new_test()));

    harness
        .check_as(&Principal::Node, DatasetOperation::Compaction)
        .await
        .unwrap();
    assert_eq!(
        harness.take_denials(),
        vec![(
            "foo".to_string(),
            DatasetPermission::Maintain,
            DatasetOperationDenialReason::PermissionMissing
        )]
    );

    // Neither does an audit that fails
    let inputs = vec![DatasetOperationGuardHarness::dataset("broken")];
    harness
        .check_as(&Principal::Node, DatasetOperation::Transform { inputs })
        .await
        .unwrap();
    assert_eq!(harness.take_denials(), vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct DatasetOperationGuardHarness {
    operation_guard: Arc<dyn DatasetOperationGuard>,
    auditor: Arc<RecordingAuditor>,
}

impl DatasetOperationGuardHarness {
    /// The checker answers without mentioning any of the handles it was given
    fn leaving_handles_unclassified() -> Self {
        Self::new(None, |_, _, _| ClassifyByAllowanceResponse {
            authorized_handles: Vec::new(),
            unauthorized_handles_with_errors: Vec::new(),
        })
    }

    fn classifying_as_internal() -> Self {
        Self::new(None, |_, handles, _| {
            MockDatasetPermissionChecker::classify_handles(handles, |_| Some(Self::internal()))
        })
    }

    /// The node may do everything. Another principal may write to a dataset and
    /// not maintain it, but for those whose name says otherwise
    fn denying(audited_principal: Option<Principal>) -> Self {
        Self::new(audited_principal, |principal, handles, permission| {
            MockDatasetPermissionChecker::classify_handles(handles, |handle| {
                let denied = || {
                    ClassifyByAllowanceDatasetPermissionError::not_enough_permissions(
                        handle.as_local_ref(),
                        permission,
                    )
                };
                match (handle.alias.dataset_name.as_str(), permission) {
                    _ if *principal == Principal::Node => None,
                    ("missing", _) => {
                        Some(odf::DatasetNotFoundError::new(handle.as_local_ref()).into())
                    }
                    ("broken", _) => Some(Self::internal()),
                    ("hidden", _) | (_, DatasetPermission::Maintain | DatasetPermission::Own) => {
                        Some(denied())
                    }
                    (_, DatasetPermission::Read | DatasetPermission::Write) => None,
                }
            })
        })
    }

    fn internal() -> ClassifyByAllowanceDatasetPermissionError {
        ClassifyByAllowanceDatasetPermissionError::Internal("Classification failed".int_err())
    }

    fn new(
        audited_principal: Option<Principal>,
        classify: impl Fn(
            &Principal,
            Vec<odf::DatasetHandle>,
            DatasetPermission,
        ) -> ClassifyByAllowanceResponse
        + Send
        + 'static,
    ) -> Self {
        let mut mock_dataset_permission_checker = MockDatasetPermissionChecker::new();
        mock_dataset_permission_checker
            .expect_classify_dataset_handles_by_allowance()
            .returning(move |principal, handles, permission| {
                Ok(classify(principal, handles, permission))
            });

        let catalog = dill::CatalogBuilder::new()
            .add_value(mock_dataset_permission_checker)
            .bind::<dyn DatasetPermissionChecker, MockDatasetPermissionChecker>()
            .add::<DatasetOperationGuardImpl>()
            .add_value(RecordingAuditor {
                audited_principal,
                denials: Mutex::default(),
            })
            .bind::<dyn DatasetOperationAuditor, RecordingAuditor>()
            .build();

        Self {
            operation_guard: catalog.get_one().unwrap(),
            auditor: catalog.get_one().unwrap(),
        }
    }

    fn dataset(name: &str) -> odf::DatasetHandle {
        odf::metadata::testing::handle(&"owner", &name, odf::DatasetKind::Root)
    }

    fn take_denials(&self) -> Vec<Denial> {
        take(&mut *self.auditor.denials.lock().unwrap())
    }

    async fn check(&self, operation: DatasetOperation) -> Result<(), DatasetPermissionError> {
        self.check_as(&Principal::new_test(), operation).await
    }

    async fn check_as(
        &self,
        principal: &Principal,
        operation: DatasetOperation,
    ) -> Result<(), DatasetPermissionError> {
        self.operation_guard
            .check_operation(
                principal,
                &DatasetOperationRequest::new(Self::dataset("foo"), operation),
            )
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type Denial = (String, DatasetPermission, DatasetOperationDenialReason);

struct RecordingAuditor {
    audited_principal: Option<Principal>,
    denials: Mutex<Vec<Denial>>,
}

impl DatasetOperationAuditor for RecordingAuditor {
    fn audited_principal(&self) -> Option<&Principal> {
        self.audited_principal.as_ref()
    }

    fn on_denied(&self, _request: &DatasetOperationRequest, denial: &DatasetOperationDenial) {
        self.denials.lock().unwrap().push((
            denial.dataset.alias.dataset_name.to_string(),
            denial.permission,
            denial.reason,
        ));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

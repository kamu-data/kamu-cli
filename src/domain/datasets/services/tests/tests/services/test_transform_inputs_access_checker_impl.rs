// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use std::assert_matches;
use std::collections::HashSet;
use std::sync::Arc;

use kamu_accounts::Principal;
use kamu_datasets::{
    CheckTransformInputsError,
    ClassifyByAllowanceDatasetPermissionError,
    DatasetPermission,
    DatasetPermissionError,
    InaccessibleTransformInputsError,
    MockDatasetPermissionChecker,
    TransformInputsAccessChecker,
};
use kamu_datasets_services::{DatasetOperationGuardImpl, TransformInputsAccessCheckerImpl};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;

use crate::tests::use_cases::datasets::dataset_base_use_case_harness::{
    DatasetBaseUseCaseHarness,
    DatasetBaseUseCaseHarnessOpts,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_readable_inputs_pass() {
    let harness = TransformInputsHarness::new(&[]).await;

    harness
        .check(&[("foo", Some("foo-input")), ("bar", None)])
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_every_inaccessible_input_is_listed_once_in_input_order() {
    let harness = TransformInputsHarness::new(&[(DatasetPermission::Read, "bar")]).await;

    let result = harness
        .check(&[
            ("missing", Some("missing-input")),
            ("foo", None),
            ("bar", Some("bar-input")),
            ("bar", Some("bar-again")),
        ])
        .await;

    assert_matches!(
        result,
        Err(CheckTransformInputsError::InaccessibleInputs(InaccessibleTransformInputsError { inputs }))
            if inputs == ["missing-input", "bar-input"]
    );
    assert_eq!(
        InaccessibleTransformInputsError {
            inputs: vec!["missing-input".to_string(), "bar-input".to_string()],
        }
        .to_string(),
        "Some input dataset(s) are inaccessible: 'missing-input', 'bar-input'"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_target_without_write_fails_before_its_inputs() {
    let harness = TransformInputsHarness::new(&[
        (DatasetPermission::Write, "baz"),
        (DatasetPermission::Read, "bar"),
    ])
    .await;

    let result = harness.check(&[("bar", None)]).await;

    assert_matches!(
        result,
        Err(CheckTransformInputsError::Target(
            DatasetPermissionError::Access(_)
        ))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Root datasets `foo` and `bar`, and `baz` derived from `foo`, the target
struct TransformInputsHarness {
    _base: DatasetBaseUseCaseHarness,
    checker: Arc<dyn TransformInputsAccessChecker>,
    datasets: Vec<odf::DatasetHandle>,
}

impl TransformInputsHarness {
    /// The principal has every permission but the given ones
    async fn new(denied: &[(DatasetPermission, &str)]) -> Self {
        let denied: HashSet<(DatasetPermission, String)> = denied
            .iter()
            .map(|(permission, name)| (*permission, (*name).to_string()))
            .collect();
        let mut mock_dataset_permission_checker = MockDatasetPermissionChecker::new();
        mock_dataset_permission_checker
            .expect_classify_dataset_handles_by_allowance()
            .returning(move |_, handles, permission| {
                Ok(MockDatasetPermissionChecker::classify_handles(
                    handles,
                    |handle| {
                        denied
                            .contains(&(permission, handle.alias.dataset_name.to_string()))
                            .then(|| {
                                ClassifyByAllowanceDatasetPermissionError::not_enough_permissions(
                                    handle.as_local_ref(),
                                    permission,
                                )
                            })
                    },
                ))
            });

        let base = DatasetBaseUseCaseHarness::new(DatasetBaseUseCaseHarnessOpts {
            maybe_mock_dataset_permission_checker: Some(mock_dataset_permission_checker),
            ..DatasetBaseUseCaseHarnessOpts::default()
        })
        .await;
        let catalog = dill::CatalogBuilder::new_chained(base.intermediate_catalog())
            .add::<DatasetOperationGuardImpl>()
            .add::<TransformInputsAccessCheckerImpl>()
            .build();

        let mut datasets = Vec::new();
        for name in ["foo", "bar"] {
            let created = base.create_root_dataset(&catalog, &Self::alias(name)).await;
            datasets.push(created.dataset_handle);
        }
        let target = base
            .create_derived_dataset(
                &catalog,
                &Self::alias("baz"),
                vec![Self::alias("foo").as_local_ref()],
            )
            .await;
        datasets.push(target.dataset_handle);

        Self {
            checker: catalog.get_one().unwrap(),
            _base: base,
            datasets,
        }
    }

    fn alias(name: &str) -> odf::DatasetAlias {
        odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked(name))
    }

    /// Checks a transform of `baz` with the given inputs, by name and alias. A
    /// name without a dataset stands for a missing input
    async fn check(
        &self,
        inputs: &[(&str, Option<&str>)],
    ) -> Result<(), CheckTransformInputsError> {
        let mut set_transform = MetadataFactory::set_transform().build();
        set_transform.inputs = inputs
            .iter()
            .map(|(name, alias)| odf::metadata::TransformInput {
                dataset_ref: self.find(name).map_or_else(
                    || odf::DatasetID::new_seeded_ed25519(name.as_bytes()).as_local_ref(),
                    |handle| handle.id.as_local_ref(),
                ),
                alias: alias.map(ToString::to_string),
            })
            .collect();

        self.checker
            .check(
                &Principal::new_test(),
                self.find("baz").unwrap(),
                &set_transform,
            )
            .await
    }

    fn find(&self, name: &str) -> Option<&odf::DatasetHandle> {
        self.datasets
            .iter()
            .find(|handle| handle.alias.dataset_name.as_str() == name)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

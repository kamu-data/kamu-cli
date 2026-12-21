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

use kamu::testing::BaseRepoHarness;
use kamu_accounts::Principal;
use kamu_datasets::{
    CheckTransformInputsError,
    ClassifyByAllowanceDatasetPermissionError,
    CreateDatasetResult,
    DatasetPermission,
    DatasetPermissionError,
    InaccessibleTransformInputsError,
    MockDatasetPermissionChecker,
    ResolvedDataset,
    TransformInputsAccessChecker,
};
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

#[tokio::test]
async fn test_transform_activated_by_new_blocks_needs_readable_inputs() {
    let harness = TransformInputsHarness::new(&[(DatasetPermission::Read, "bar")]).await;
    let old_head = harness.head("baz");

    // The transform is not the last block, and `HEAD` is still at the old head
    let transform = harness.append_transform(old_head, &["foo", "bar"]).await;
    let new_head = harness.append_info(&transform).await;

    assert_matches!(
        harness.check_activated("baz", Some(old_head), &new_head).await,
        Err(CheckTransformInputsError::InaccessibleInputs(InaccessibleTransformInputsError { inputs }))
            if inputs == ["bar"]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_activated_by_new_blocks_may_name_inputs_missing_on_the_node() {
    let harness = TransformInputsHarness::new(&[]).await;
    let old_head = harness.head("baz");

    let new_head = harness
        .append_transform(old_head, &["foo", "missing"])
        .await;

    harness
        .check_activated("baz", Some(old_head), &new_head)
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_that_stays_active_is_not_checked() {
    let harness = TransformInputsHarness::new(&[(DatasetPermission::Read, "foo")]).await;
    let old_head = harness.head("baz");

    let without_transform = harness.append_info(old_head).await;
    let same_transform = harness.append_transform(&without_transform, &["foo"]).await;
    let same_transform_again = harness.append_transform(&same_transform, &["foo"]).await;

    for (old_head, new_head) in [
        (old_head, &without_transform),
        (old_head, old_head),
        // Back to an earlier block, as a reset does
        (&without_transform, old_head),
        (&same_transform, &same_transform_again),
    ] {
        harness
            .check_activated("baz", Some(old_head), new_head)
            .await
            .unwrap();
    }

    // A dataset that did not exist before had none
    assert_matches!(
        harness.check_activated("baz", None, old_head).await,
        Err(CheckTransformInputsError::InaccessibleInputs(_))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_transform_activated_again_by_leaving_newer_blocks_is_checked() {
    let harness = TransformInputsHarness::new(&[(DatasetPermission::Read, "foo")]).await;
    let first_head = harness.head("baz");

    let old_head = harness.append_transform(first_head, &["bar"]).await;
    let diverged_head = harness.append_info(first_head).await;

    for new_head in [first_head, &diverged_head] {
        assert_matches!(
            harness.check_activated("baz", Some(&old_head), new_head).await,
            Err(CheckTransformInputsError::InaccessibleInputs(InaccessibleTransformInputsError { inputs }))
                if inputs == [harness.find("foo").unwrap().id.to_string()]
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_root_dataset_activates_no_transform() {
    let harness = TransformInputsHarness::new(&[]).await;

    harness
        .check_activated("foo", None, harness.head("foo"))
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Root datasets `foo` and `bar`, and `baz` derived from `foo`, the target
struct TransformInputsHarness {
    _base: DatasetBaseUseCaseHarness,
    checker: Arc<dyn TransformInputsAccessChecker>,
    datasets: Vec<CreateDatasetResult>,
}

impl TransformInputsHarness {
    /// The principal has every permission but the given ones
    async fn new(denied: &[(DatasetPermission, &str)]) -> Self {
        let denied: HashSet<(DatasetPermission, String)> = denied
            .iter()
            .map(|(permission, name)| (*permission, (*name).to_string()))
            .collect();
        let mut mock_dataset_permission_checker = MockDatasetPermissionChecker::new();
        // Asked only when `baz` is created from a snapshot
        mock_dataset_permission_checker
            .expect_check_permission()
            .returning(|_, _, _| Ok(()));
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
        let catalog = base.intermediate_catalog();

        let mut datasets = Vec::new();
        for name in ["foo", "bar"] {
            datasets.push(base.create_root_dataset(catalog, &Self::alias(name)).await);
        }
        let foo_ref = datasets[0].dataset_handle.id.as_local_ref();
        datasets.push(
            base.create_derived_dataset(catalog, &Self::alias("baz"), vec![foo_ref])
                .await,
        );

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
                dataset_ref: self.input_ref(name),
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

    async fn check_activated(
        &self,
        name: &str,
        old_head: Option<&odf::Multihash>,
        new_head: &odf::Multihash,
    ) -> Result<(), CheckTransformInputsError> {
        let dataset = ResolvedDataset::from_created(self.created(name).unwrap());
        self.checker
            .check_activated_transform(&Principal::new_test(), &dataset, old_head, new_head)
            .await
    }

    /// Appends a transform of `baz` with the given inputs, leaving `HEAD`
    async fn append_transform(&self, prev: &odf::Multihash, inputs: &[&str]) -> odf::Multihash {
        let inputs = inputs.iter().map(|name| (self.input_ref(name), *name));
        let chain = self.created("baz").unwrap().dataset.as_metadata_chain();
        let prev_block = chain.get_block(prev).await.unwrap();
        let block = MetadataFactory::metadata_block(
            MetadataFactory::set_transform()
                .inputs_from_refs_and_aliases(inputs)
                .build(),
        )
        .prev(prev, prev_block.sequence_number)
        .system_time(prev_block.system_time)
        .build();
        chain
            .append(
                block,
                odf::dataset::AppendOpts {
                    update_ref: None,
                    ..odf::dataset::AppendOpts::default()
                },
            )
            .await
            .unwrap()
    }

    /// Appends another block to `baz`, leaving `HEAD`
    async fn append_info(&self, prev: &odf::Multihash) -> odf::Multihash {
        BaseRepoHarness::append_unreferenced_set_info(
            self.created("baz").unwrap().dataset.as_metadata_chain(),
            prev,
            "info",
            None,
        )
        .await
    }

    /// The head the dataset was created with
    fn head(&self, name: &str) -> &odf::Multihash {
        &self.created(name).unwrap().head
    }

    fn input_ref(&self, name: &str) -> odf::DatasetRef {
        self.find(name).map_or_else(
            || odf::DatasetID::new_seeded_ed25519(name.as_bytes()).into_local_ref(),
            |handle| handle.id.as_local_ref(),
        )
    }

    fn find(&self, name: &str) -> Option<&odf::DatasetHandle> {
        self.created(name).map(|created| &created.dataset_handle)
    }

    fn created(&self, name: &str) -> Option<&CreateDatasetResult> {
        self.datasets
            .iter()
            .find(|created| created.dataset_handle.alias.dataset_name.as_str() == name)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

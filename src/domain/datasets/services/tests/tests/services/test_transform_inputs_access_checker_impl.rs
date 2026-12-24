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

use chrono::Utc;
use kamu::testing::BaseRepoHarness;
use kamu_accounts::{DEFAULT_ACCOUNT_NAME, Principal};
use kamu_datasets::{
    CheckTransformInputsError,
    ClassifyByAllowanceDatasetPermissionError,
    CreateDatasetResult,
    DatasetPermission,
    InaccessibleTransformInputsError,
    MockDatasetPermissionChecker,
    ResolvedDataset,
    TransformInputsAccessChecker,
};
use odf::dataset::MetadataChainExt as _;
use odf::metadata::testing::MetadataFactory;

use crate::tests::use_cases::datasets::{DatasetBaseUseCaseHarness, DatasetBaseUseCaseHarnessOpts};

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
        Err(CheckTransformInputsError::InaccessibleInputs(e))
            if TransformInputsHarness::names(&e) == ["missing-input", "bar-input"]
                && e.to_string() == "Some input dataset(s) are inaccessible: 'missing-input', 'bar-input'"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_target_without_write_is_an_internal_error() {
    let harness = TransformInputsHarness::new(&[
        (DatasetPermission::Write, "baz"),
        (DatasetPermission::Read, "bar"),
    ])
    .await;

    let result = harness.check(&[("bar", None)]).await;

    assert_matches!(result, Err(CheckTransformInputsError::Internal(_)));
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
        Err(CheckTransformInputsError::InaccessibleInputs(e))
            if TransformInputsHarness::names(&e) == ["bar"]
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
            Err(CheckTransformInputsError::InaccessibleInputs(e))
                if TransformInputsHarness::names(&e) == [harness.find("foo").unwrap().did.to_string()]
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_moving_back_over_no_transform_reads_nothing_under_the_new_head() {
    let harness = TransformInputsHarness::new(&[(DatasetPermission::Read, "foo")]).await;

    // Reading under `new_head` fails, and the transform of `baz` names an
    // unreadable input
    let missing = odf::Multihash::from_digest_sha3_256(b"missing");
    let new_head = harness.append_unvalidated_info(&missing, 100).await;
    let old_head = harness.append_unvalidated_info(&new_head, 101).await;

    harness
        .check_activated("baz", Some(&old_head), &new_head)
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_moving_back_to_the_same_transform_or_to_none_is_not_checked() {
    let harness = TransformInputsHarness::new(&[(DatasetPermission::Read, "foo")]).await;
    let first_head = harness.head("baz");

    let same_transform = harness.append_transform(first_head, &["foo"]).await;
    let same_transform_again = harness.append_transform(&same_transform, &["foo"]).await;
    let old_head = harness.append_info(&same_transform_again).await;

    for new_head in [same_transform, harness.seed("baz").await] {
        harness
            .check_activated("baz", Some(&old_head), &new_head)
            .await
            .unwrap();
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
                            .contains(&(permission, handle.name.to_string()))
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
        let foo_ref = datasets[0].handle.did.as_local_ref();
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

    fn names(error: &InaccessibleTransformInputsError) -> Vec<&str> {
        error
            .inputs
            .iter()
            .map(|input| input.name.as_str())
            .collect()
    }

    fn alias(name: &str) -> odf::DatasetAliasResolved {
        odf::DatasetAliasResolved::new(
            DEFAULT_ACCOUNT_NAME.clone(),
            odf::DatasetName::new_unchecked(name),
        )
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

    /// Appends a block to `baz` without checking what precedes it, which may
    /// be a block `baz` does not have, leaving `HEAD`
    async fn append_unvalidated_info(
        &self,
        prev: &odf::Multihash,
        prev_sequence_number: u64,
    ) -> odf::Multihash {
        let block = BaseRepoHarness::set_info_block(prev, prev_sequence_number, "info", Utc::now());
        self.created("baz")
            .unwrap()
            .dataset
            .as_metadata_chain()
            .append(
                block,
                odf::dataset::AppendOpts {
                    validation: odf::dataset::AppendValidation::None,
                    update_ref: None,
                    ..odf::dataset::AppendOpts::default()
                },
            )
            .await
            .unwrap()
    }

    async fn seed(&self, name: &str) -> odf::Multihash {
        self.created(name)
            .unwrap()
            .dataset
            .as_metadata_chain()
            .accept_one(odf::dataset::SearchSeedVisitor::new())
            .await
            .unwrap()
            .into_hashed_block()
            .unwrap()
            .0
    }

    /// The head the dataset was created with
    fn head(&self, name: &str) -> &odf::Multihash {
        &self.created(name).unwrap().head
    }

    fn input_ref(&self, name: &str) -> odf::DatasetRef {
        self.find(name).map_or_else(
            || odf::DatasetID::new_seeded_ed25519(name.as_bytes()).into_local_ref(),
            |handle| handle.did.as_local_ref(),
        )
    }

    fn find(&self, name: &str) -> Option<&odf::DatasetHandle> {
        self.created(name).map(|created| &created.handle)
    }

    fn created(&self, name: &str) -> Option<&CreateDatasetResult> {
        self.datasets
            .iter()
            .find(|created| created.handle.name.as_str() == name)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

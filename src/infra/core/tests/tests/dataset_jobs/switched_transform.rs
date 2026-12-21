// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;

use kamu::testing::{BaseRepoHarness, BaseUseCaseHarness, BaseUseCaseHarnessOptions};
use kamu_core::MockDidGenerator;
use kamu_datasets::{CreateDatasetResult, MockDatasetPermissionChecker};
use odf::metadata::testing::MetadataFactory;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Derivative `baz`, whose transform read `foo` at first and reads `bar` at its
/// `HEAD`. The principal has every permission but those on `foo`
pub struct SwitchedTransform {
    pub foo: CreateDatasetResult,
    /// Its `head` is the block with the transform that reads `foo`
    pub baz: CreateDatasetResult,
}

impl SwitchedTransform {
    pub async fn create() -> (BaseUseCaseHarness, Self) {
        let [foo_id, bar_id, baz_id] =
            ["foo", "bar", "baz"].map(|name| odf::DatasetID::new_seeded_ed25519(name.as_bytes()));
        let harness = BaseUseCaseHarness::new(
            BaseUseCaseHarnessOptions::new()
                .with_maybe_permission_checker(Some(MockDatasetPermissionChecker::denying_ids(
                    HashSet::from([foo_id.clone()]),
                )))
                .with_maybe_mock_did_generator(Some(MockDidGenerator::predefined_dataset_ids(
                    vec![foo_id.clone(), bar_id.clone(), baz_id],
                ))),
        );

        let foo = harness
            .create_root_dataset(&BaseRepoHarness::alias("foo"))
            .await;
        harness
            .create_root_dataset(&BaseRepoHarness::alias("bar"))
            .await;
        let baz = harness
            .create_derived_dataset(
                &BaseRepoHarness::alias("baz"),
                vec![foo_id.into_local_ref()],
            )
            .await;
        harness
            .append_event(
                &baz,
                MetadataFactory::set_transform()
                    .inputs_from_refs_and_aliases([(bar_id.into_local_ref(), "bar")])
                    .build()
                    .into(),
            )
            .await;

        (harness, Self { foo, baz })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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

use chrono::{TimeZone, Utc};
use kamu_accounts::DEFAULT_ACCOUNT_NAME;
use kamu_core::MockDidGenerator;
use kamu_datasets::{CommitDatasetEventUseCase, DatasetPermission, MockDatasetPermissionChecker};
use kamu_datasets_services::{
    CommitDatasetEventUseCaseImpl,
    DatasetOperationGuardImpl,
    TransformInputsAccessCheckerImpl,
};
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use time_source::{SystemTimeSourceProvider, SystemTimeSourceStub};

use super::dataset_base_use_case_harness::{
    DatasetBaseUseCaseHarness,
    DatasetBaseUseCaseHarnessOpts,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_commit_dataset_event() {
    let alias_foo = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("foo"),
    );
    let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();

    let mock_permission_checker =
        MockDatasetPermissionChecker::new().expect_check_write_dataset(&dataset_id_foo, 1, true);

    let harness = CommitDatasetEventUseCaseHarness::new(
        mock_permission_checker,
        MockDidGenerator::predefined_dataset_ids(vec![dataset_id_foo.clone()]),
    )
    .await;
    let foo = harness
        .create_root_dataset(&harness.catalog, &alias_foo)
        .await;
    harness.reset_collected_outbox_messages();

    let foo_old_head = foo.head.clone();

    let res = harness
        .use_case
        .execute(
            &foo.handle,
            odf::MetadataEvent::SetInfo(MetadataFactory::set_info().description("test").build()),
        )
        .await;
    assert_matches!(res, Ok(_));

    let foo_new_head = res.unwrap().new_head.to_string();
    assert_eq!(
        indoc::indoc!(
            r#"
            Dataset Reference Messages: 1
              Ref Updated {
                Dataset ID: <foo_id>
                Ref: head
                Prev Head: Some(Multihash<Sha3_256>(<old_head>))
                New Head: Multihash<Sha3_256>(<new_head>)
              }
            Dataset Key Block Messages: 1
              Key Blocks Appended {
                Dataset ID: <foo_id>
                Ref: head
                Key Block Tail: <foo_key_tail>
                Key Block Head: <foo_key_head>
              }
            "#
        )
        .replace("<foo_id>", dataset_id_foo.to_string().as_str())
        .replace("<old_head>", foo_old_head.to_string().as_str())
        .replace("<new_head>", foo_new_head.as_str())
        .replace("<foo_id>", dataset_id_foo.to_string().as_str())
        .replace("<foo_key_tail>", foo_new_head.as_str())
        .replace("<foo_key_head>", foo_new_head.as_str()),
        harness.collected_outbox_messages(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_commit_event_unauthorized() {
    let alias_foo = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("foo"),
    );
    let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();

    let mock_permission_checker =
        MockDatasetPermissionChecker::new().expect_check_write_dataset(&dataset_id_foo, 1, false);

    let harness = CommitDatasetEventUseCaseHarness::new(
        mock_permission_checker,
        MockDidGenerator::predefined_dataset_ids(vec![dataset_id_foo]),
    )
    .await;
    let foo = harness
        .create_root_dataset(&harness.catalog, &alias_foo)
        .await;
    harness.reset_collected_outbox_messages();

    let res = harness
        .use_case
        .execute(
            &foo.handle,
            odf::MetadataEvent::SetInfo(MetadataFactory::set_info().description("test").build()),
        )
        .await;
    assert_matches!(res, Err(odf::dataset::CommitError::Access(_)));

    assert_eq!("", harness.collected_outbox_messages(),);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_commit_event_with_same_dependencies() {
    let alias_foo = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("foo"),
    );
    let alias_bar = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("bar"),
    );
    let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();
    let (_, dataset_id_bar) = odf::DatasetID::new_generated_ed25519();

    let mock_permission_checker = MockDatasetPermissionChecker::new()
        .expect_check_write_dataset(&dataset_id_bar, 1, true)
        .make_expect_classify_datasets_by_allowance(
            DatasetPermission::Read,
            1,
            HashSet::from([alias_foo.as_resolved(&DEFAULT_ACCOUNT_NAME)]),
        )
        .make_expect_classify_datasets_by_allowance(
            DatasetPermission::Write,
            1,
            HashSet::from([alias_bar.clone()]),
        );

    let harness = CommitDatasetEventUseCaseHarness::new(
        mock_permission_checker,
        MockDidGenerator::predefined_dataset_ids(vec![dataset_id_foo, dataset_id_bar.clone()]),
    )
    .await;

    let foo = harness
        .create_root_dataset(&harness.catalog, &alias_foo)
        .await;
    let bar = harness
        .create_derived_dataset(
            &harness.catalog,
            &alias_bar,
            vec![foo.handle.as_local_ref()],
        )
        .await;
    harness.reset_collected_outbox_messages();

    let bar_old_head = bar.head.clone();

    let res = harness
        .use_case
        .execute(
            &bar.handle,
            odf::MetadataEvent::SetTransform(
                MetadataFactory::set_transform()
                    .inputs_from_refs_and_aliases(vec![(foo.handle.did, alias_foo.to_string())])
                    .build(),
            ),
        )
        .await;
    assert_matches!(res, Ok(_));

    // No dependency updates happened
    let bar_new_head = res.unwrap().new_head.to_string();
    assert_eq!(
        indoc::indoc!(
            r#"
            Dataset Reference Messages: 1
              Ref Updated {
                Dataset ID: <bar_id>
                Ref: head
                Prev Head: Some(Multihash<Sha3_256>(<old_head>))
                New Head: Multihash<Sha3_256>(<new_head>)
              }
            Dataset Key Block Messages: 1
              Key Blocks Appended {
                Dataset ID: <bar_id>
                Ref: head
                Key Block Tail: <bar_key_tail>
                Key Block Head: <bar_key_head>
              }
            "#
        )
        .replace("<bar_id>", dataset_id_bar.to_string().as_str())
        .replace("<old_head>", bar_old_head.to_string().as_str())
        .replace("<new_head>", bar_new_head.as_str())
        .replace("<bar_key_tail>", bar_new_head.as_str())
        .replace("<bar_key_head>", bar_new_head.as_str()),
        harness.collected_outbox_messages(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_commit_event_with_new_dependencies() {
    let alias_foo = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("foo"),
    );
    let alias_bar = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("bar"),
    );
    let alias_baz = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("baz"),
    );
    let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();
    let (_, dataset_id_bar) = odf::DatasetID::new_generated_ed25519();
    let (_, dataset_id_baz) = odf::DatasetID::new_generated_ed25519();

    let mock_permission_checker = MockDatasetPermissionChecker::allowing();

    let harness = CommitDatasetEventUseCaseHarness::new(
        mock_permission_checker,
        MockDidGenerator::predefined_dataset_ids(vec![
            dataset_id_foo.clone(),
            dataset_id_bar.clone(),
            dataset_id_baz.clone(),
        ]),
    )
    .await;

    let foo = harness
        .create_root_dataset(&harness.catalog, &alias_foo)
        .await;
    let bar = harness
        .create_root_dataset(&harness.catalog, &alias_bar)
        .await;
    let baz = harness
        .create_derived_dataset(
            &harness.catalog,
            &alias_baz,
            vec![foo.handle.as_local_ref()],
        )
        .await;
    harness.reset_collected_outbox_messages();

    let baz_old_head = baz.head.clone();

    let res = harness
        .use_case
        .execute(
            &baz.handle,
            odf::MetadataEvent::SetTransform(
                MetadataFactory::set_transform()
                    .inputs_from_refs_and_aliases(vec![(bar.handle.did, alias_bar.to_string())])
                    .build(),
            ),
        )
        .await;
    assert_matches!(res, Ok(_));

    // No dependency updates happened
    let baz_new_head = res.unwrap().new_head.to_string();
    assert_eq!(
        indoc::indoc!(
            r#"
            Dataset Reference Messages: 1
              Ref Updated {
                Dataset ID: <baz_id>
                Ref: head
                Prev Head: Some(Multihash<Sha3_256>(<old_head>))
                New Head: Multihash<Sha3_256>(<new_head>)
              }
            Dataset Dependency Messages: 1
              Deps Updated {
                Dataset ID: <baz_id>
                Added: [<bar_id>]
                Removed: [<foo_id>]
              }
            Dataset Key Block Messages: 1
              Key Blocks Appended {
                Dataset ID: <baz_id>
                Ref: head
                Key Block Tail: <baz_key_tail>
                Key Block Head: <baz_key_head>
              }
            "#
        )
        .replace("<foo_id>", dataset_id_foo.to_string().as_str())
        .replace("<bar_id>", dataset_id_bar.to_string().as_str())
        .replace("<baz_id>", dataset_id_baz.to_string().as_str())
        .replace("<old_head>", baz_old_head.to_string().as_str())
        .replace("<new_head>", baz_new_head.as_str())
        .replace("<baz_id>", dataset_id_baz.to_string().as_str())
        .replace("<baz_key_tail>", baz_new_head.as_str())
        .replace("<baz_key_head>", baz_new_head.as_str()),
        harness.collected_outbox_messages(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_commit_event_with_inaccessible_input_is_rejected() {
    let alias_foo = odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("foo"));
    let alias_bar = odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("bar"));
    let alias_baz = odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("baz"));
    let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();
    let (_, dataset_id_bar) = odf::DatasetID::new_generated_ed25519();
    let (_, dataset_id_baz) = odf::DatasetID::new_generated_ed25519();

    let mock_permission_checker = MockDatasetPermissionChecker::new()
        .expect_check_write_dataset(&dataset_id_baz, 1, true)
        .make_expect_classify_datasets_by_allowance(
            DatasetPermission::Read,
            1,
            HashSet::from([alias_foo.as_resolved(&DEFAULT_ACCOUNT_NAME)]),
        )
        .make_expect_classify_datasets_by_allowance(
            DatasetPermission::Write,
            1,
            HashSet::from([alias_baz.as_resolved(&DEFAULT_ACCOUNT_NAME)]),
        );

    let harness = CommitDatasetEventUseCaseHarness::new(
        mock_permission_checker,
        MockDidGenerator::predefined_dataset_ids(vec![
            dataset_id_foo,
            dataset_id_bar,
            dataset_id_baz,
        ]),
    )
    .await;

    let foo = harness
        .create_root_dataset(
            &harness.catalog,
            &alias_foo.as_resolved(&DEFAULT_ACCOUNT_NAME),
        )
        .await;
    let bar = harness
        .create_root_dataset(
            &harness.catalog,
            &alias_bar.as_resolved(&DEFAULT_ACCOUNT_NAME),
        )
        .await;
    let baz = harness
        .create_derived_dataset(
            &harness.catalog,
            &alias_baz.as_resolved(&DEFAULT_ACCOUNT_NAME),
            vec![foo.handle.as_local_ref()],
        )
        .await;
    harness.reset_collected_outbox_messages();

    assert_matches!(
        harness
            .use_case
            .execute(
                &baz.handle,
                odf::MetadataEvent::SetTransform(
                    MetadataFactory::set_transform()
                        .inputs_from_refs_and_aliases(vec![
                            (foo.handle.did, alias_foo.to_string()),
                            (bar.handle.did, alias_bar.to_string()),
                        ])
                        .build(),
                ),
            )
            .await,
        Err(odf::dataset::CommitError::MetadataAppendError(
            odf::dataset::AppendError::InvalidBlock(
                odf::dataset::AppendValidationError::InvalidEvent(e)
            )
        )) if e.to_string().contains("Some input dataset(s) are inaccessible: 'bar'")
    );
    assert_eq!(harness.stored_head(&baz).await, baz.head);
    assert_eq!("", harness.collected_outbox_messages());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_commit_dataset_event_ref_moved_concurrently() {
    let alias_foo = odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("foo"));
    let (_, dataset_id_foo) = odf::DatasetID::new_generated_ed25519();

    let mock_permission_checker =
        MockDatasetPermissionChecker::new().expect_check_write_dataset(&dataset_id_foo, 1, true);

    let harness = CommitDatasetEventUseCaseHarness::new(
        mock_permission_checker,
        MockDidGenerator::predefined_dataset_ids(vec![dataset_id_foo.clone()]),
    )
    .await;
    let foo = harness
        .create_root_dataset(
            &harness.catalog,
            &alias_foo.as_resolved(&DEFAULT_ACCOUNT_NAME),
        )
        .await;

    let concurrent_head = harness
        .append_unreferenced_block(&foo, &foo.head, "concurrent")
        .await;
    harness.move_reference_before_next_update(concurrent_head.clone());
    harness.reset_collected_outbox_messages();

    assert_matches!(
        harness
            .use_case
            .execute(
                &foo.handle,
                odf::MetadataEvent::SetInfo(
                    MetadataFactory::set_info().description("test").build()
                ),
            )
            .await,
        Err(odf::dataset::CommitError::MetadataAppendError(
            odf::dataset::AppendError::RefCASFailed(odf::dataset::RefCASError {
                expected,
                actual,
                ..
            })
        )) if expected == Some(foo.head.clone()) && actual == Some(concurrent_head.clone())
    );
    assert_eq!(harness.stored_head(&foo).await, concurrent_head);
    // Only the concurrent move is announced
    assert_eq!(
        indoc::indoc!(
            r#"
            Dataset Reference Messages: 1
              Ref Updated {
                Dataset ID: <foo_id>
                Ref: head
                Prev Head: Some(Multihash<Sha3_256>(<old_head>))
                New Head: Multihash<Sha3_256>(<concurrent_head>)
              }
            Dataset Key Block Messages: 1
              Key Blocks Appended {
                Dataset ID: <foo_id>
                Ref: head
                Key Block Tail: <concurrent_head>
                Key Block Head: <concurrent_head>
              }
            "#
        )
        .replace("<foo_id>", dataset_id_foo.to_string().as_str())
        .replace("<old_head>", foo.head.to_string().as_str())
        .replace("<concurrent_head>", concurrent_head.to_string().as_str()),
        harness.collected_outbox_messages(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(DatasetBaseUseCaseHarness, dataset_base_use_case_harness)]
struct CommitDatasetEventUseCaseHarness {
    dataset_base_use_case_harness: DatasetBaseUseCaseHarness,
    use_case: Arc<dyn CommitDatasetEventUseCase>,
    catalog: dill::Catalog,
}

impl CommitDatasetEventUseCaseHarness {
    async fn new(
        mock_dataset_permission_checker: MockDatasetPermissionChecker,
        mock_did_generator: MockDidGenerator,
    ) -> Self {
        let dataset_base_use_case_harness =
            DatasetBaseUseCaseHarness::new(DatasetBaseUseCaseHarnessOpts {
                system_time_source_provider: SystemTimeSourceProvider::Stub(
                    SystemTimeSourceStub::new_set(
                        Utc.with_ymd_and_hms(2050, 1, 1, 12, 0, 0).unwrap(),
                    ),
                ),
                maybe_mock_dataset_permission_checker: Some(mock_dataset_permission_checker),
                maybe_mock_did_generator: Some(mock_did_generator),
                racing_references: true,
                ..DatasetBaseUseCaseHarnessOpts::default()
            })
            .await;

        let catalog =
            dill::CatalogBuilder::new_chained(dataset_base_use_case_harness.intermediate_catalog())
                .add::<CommitDatasetEventUseCaseImpl>()
                .add::<DatasetOperationGuardImpl>()
                .add::<TransformInputsAccessCheckerImpl>()
                .build();

        Self {
            dataset_base_use_case_harness,
            use_case: catalog.get_one().unwrap(),
            catalog,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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
use kamu::testing::BaseRepoHarness;
use kamu_accounts::{
    DEFAULT_ACCOUNT_NAME,
    DidEntity,
    DidSecretKeyRepository,
    SAMPLE_DID_SECRET_KEY_ENCRYPTION_KEY,
};
use kamu_core::MockDidGenerator;
use kamu_datasets::{
    CreateDatasetFromSnapshotError,
    CreateDatasetFromSnapshotUseCase,
    MockDatasetPermissionChecker,
};
use kamu_datasets_services::CreateDatasetFromSnapshotUseCaseImpl;
use kamu_datasets_services::utils::CreateDatasetUseCaseHelper;
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use time_source::{SystemTimeSourceProvider, SystemTimeSourceStub};

use super::dataset_base_use_case_harness::{
    DatasetBaseUseCaseHarness,
    DatasetBaseUseCaseHarnessOpts,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_create_root_dataset_from_snapshot() {
    let alias_foo = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("foo"),
    );
    let predefined_foo_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let mock_did_generator =
        MockDidGenerator::predefined_dataset_ids(vec![predefined_foo_id.clone()]);
    let harness = CreateFromSnapshotUseCaseHarness::new(Some(mock_did_generator)).await;

    let (seed_block_hash, _) = BaseRepoHarness::serialize_block(&odf::MetadataBlock {
        system_time: harness.system_time_source().now(),
        prev_block_hash: None,
        sequence_number: 0,
        event: odf::MetadataEvent::Seed(
            MetadataFactory::seed(odf::DatasetKind::Root)
                .id(predefined_foo_id.clone())
                .build(),
        ),
    });
    let snapshot = MetadataFactory::dataset_snapshot()
        .name(alias_foo.clone())
        .kind(odf::DatasetKind::Root)
        .push_event(MetadataFactory::set_polling_source().build())
        .build();

    let foo_created = harness
        .use_case
        .execute(snapshot, Default::default())
        .await
        .unwrap();

    assert_matches!(harness.check_dataset_exists(&alias_foo).await, Ok(_));
    assert_eq!(harness.stored_head(&foo_created).await, foo_created.head);

    // Note: the stability of these identifiers is ensured via
    //  predefined dataset ID and stubbed system time
    assert_eq!(
        indoc::indoc!(
            r#"
            Dataset Lifecycle Messages: 1
              Created {
                Dataset ID: <foo_id>
                Dataset Name: foo
                Owner: did:odf:fed01f9a23c901fda61bf94b6105a09f4d05764e333193ea78dedc392486e6154be62
                Visibility: private
              }
            Dataset Reference Messages: 1
              Ref Updated {
                Dataset ID: <foo_id>
                Ref: head
                Prev Head: None
                New Head: Multihash<Sha3_256>(<foo_head>)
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
        .replace("<foo_id>", predefined_foo_id.to_string().as_str())
        .replace("<foo_head>", foo_created.head.to_string().as_str())
        .replace("<foo_id>", predefined_foo_id.to_string().as_str())
        .replace("<foo_key_tail>", seed_block_hash.to_string().as_str())
        .replace("<foo_key_head>", foo_created.head.to_string().as_str()),
        harness.collected_outbox_messages(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_create_derived_dataset_from_snapshot() {
    let alias_foo = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("foo"),
    );
    let alias_bar = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("bar"),
    );
    let predefined_foo_id = odf::DatasetID::new_seeded_ed25519(b"foo");
    let predefined_bar_id = odf::DatasetID::new_seeded_ed25519(b"bar");

    let mock_did_generator = MockDidGenerator::predefined_dataset_ids(vec![
        predefined_foo_id.clone(),
        predefined_bar_id.clone(),
    ]);
    let harness = CreateFromSnapshotUseCaseHarness::new(Some(mock_did_generator)).await;

    let (foo_hash_seed_block, _) = BaseRepoHarness::serialize_block(&odf::MetadataBlock {
        system_time: harness.system_time_source().now(),
        prev_block_hash: None,
        sequence_number: 0,
        event: odf::MetadataEvent::Seed(
            MetadataFactory::seed(odf::DatasetKind::Root)
                .id(predefined_foo_id.clone())
                .build(),
        ),
    });
    let snapshot_root = MetadataFactory::dataset_snapshot()
        .name(alias_foo.clone())
        .kind(odf::DatasetKind::Root)
        .push_event(MetadataFactory::set_polling_source().build())
        .build();

    let (bar_hash_seed_block, _) = BaseRepoHarness::serialize_block(&odf::MetadataBlock {
        system_time: harness.system_time_source().now(),
        prev_block_hash: None,
        sequence_number: 0,
        event: odf::MetadataEvent::Seed(
            MetadataFactory::seed(odf::DatasetKind::Derivative)
                .id(predefined_bar_id.clone())
                .build(),
        ),
    });
    let snapshot_derived = MetadataFactory::dataset_snapshot()
        .name(alias_bar.clone())
        .kind(odf::DatasetKind::Derivative)
        .push_event(
            MetadataFactory::set_transform()
                .inputs_from_refs(vec![alias_foo.as_local_ref()])
                .build(),
        )
        .build();

    let options = kamu_datasets::CreateDatasetUseCaseOptions::default();

    let foo_created = harness
        .use_case
        .execute(snapshot_root, options.clone())
        .await
        .unwrap();
    let bar_created = harness
        .use_case
        .execute(snapshot_derived, options)
        .await
        .unwrap();

    assert_matches!(harness.check_dataset_exists(&alias_foo).await, Ok(_));
    assert_matches!(harness.check_dataset_exists(&alias_bar).await, Ok(_));

    assert_eq!(harness.stored_head(&foo_created).await, foo_created.head);
    assert_eq!(harness.stored_head(&bar_created).await, bar_created.head);

    // Note: the stability of these identifiers is ensured via
    //  predefined dataset ID and stubbed system time
    assert_eq!(
        indoc::indoc!(
            r#"
            Dataset Lifecycle Messages: 2
              Created {
                Dataset ID: <foo_id>
                Dataset Name: foo
                Owner: did:odf:fed01f9a23c901fda61bf94b6105a09f4d05764e333193ea78dedc392486e6154be62
                Visibility: private
              }
              Created {
                Dataset ID: <bar_id>
                Dataset Name: bar
                Owner: did:odf:fed01f9a23c901fda61bf94b6105a09f4d05764e333193ea78dedc392486e6154be62
                Visibility: private
              }
            Dataset Reference Messages: 2
              Ref Updated {
                Dataset ID: <foo_id>
                Ref: head
                Prev Head: None
                New Head: Multihash<Sha3_256>(<foo_head>)
              }
              Ref Updated {
                Dataset ID: <bar_id>
                Ref: head
                Prev Head: None
                New Head: Multihash<Sha3_256>(<bar_head>)
              }
            Dataset Dependency Messages: 1
              Deps Updated {
                Dataset ID: <bar_id>
                Added: [<foo_id>]
                Removed: []
              }
            Dataset Key Block Messages: 2
              Key Blocks Appended {
                Dataset ID: <foo_id>
                Ref: head
                Key Block Tail: <foo_key_tail>
                Key Block Head: <foo_key_head>
              }
              Key Blocks Appended {
                Dataset ID: <bar_id>
                Ref: head
                Key Block Tail: <bar_key_tail>
                Key Block Head: <bar_key_head>
              }
            "#
        )
        .replace("<foo_id>", predefined_foo_id.to_string().as_str())
        .replace("<bar_id>", predefined_bar_id.to_string().as_str())
        .replace("<foo_head>", foo_created.head.to_string().as_str())
        .replace("<bar_head>", bar_created.head.to_string().as_str())
        .replace("<foo_id>", predefined_foo_id.to_string().as_str())
        .replace("<foo_key_tail>", foo_hash_seed_block.to_string().as_str())
        .replace("<foo_key_head>", foo_created.head.to_string().as_str())
        .replace("<bar_id>", predefined_bar_id.to_string().as_str())
        .replace("<bar_key_tail>", bar_hash_seed_block.to_string().as_str())
        .replace("<bar_key_head>", bar_created.head.to_string().as_str()),
        harness.collected_outbox_messages(),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_create_dataset_from_snapshot_creates_did_secret_key() {
    let alias_foo = odf::DatasetAliasResolved::new(
        DEFAULT_ACCOUNT_NAME.clone(),
        odf::DatasetName::new_unchecked("foo"),
    );

    let harness = CreateFromSnapshotUseCaseHarness::new(None).await;

    let snapshot = MetadataFactory::dataset_snapshot()
        .name(alias_foo.clone())
        .kind(odf::DatasetKind::Root)
        .push_event(MetadataFactory::set_polling_source().build())
        .build();

    let foo_created = harness
        .use_case
        .execute(snapshot, Default::default())
        .await
        .unwrap();

    assert_matches!(harness.check_dataset_exists(&alias_foo).await, Ok(_));
    assert_eq!(harness.stored_head(&foo_created).await, foo_created.head);

    let did_secret_key = harness
        .did_secret_key_repo
        .get_did_secret_key(&DidEntity::new_dataset(foo_created.handle.did.to_string()))
        .await
        .unwrap();

    let did_private_key = did_secret_key
        .get_decrypted_private_key(SAMPLE_DID_SECRET_KEY_ENCRYPTION_KEY)
        .unwrap();

    let public_key = did_private_key.verifying_key();
    let did_odf = odf::metadata::DidOdf::from(public_key);

    // Compare original account_id from db and id generated from a stored private
    // key
    assert_eq!(foo_created.handle.did.as_did(), &did_odf);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_unreadable_inputs_of_a_snapshot_are_reported_as_missing() {
    let alias_foo = odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("foo"));
    let alias_bar = odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("bar"));
    let foo_id = odf::DatasetID::new_seeded_ed25519(b"foo");

    let harness = CreateFromSnapshotUseCaseHarness::new_with_permission_checker(
        Some(MockDidGenerator::predefined_dataset_ids(vec![
            foo_id.clone(),
        ])),
        Some(MockDatasetPermissionChecker::denying_ids(HashSet::from([
            foo_id.clone(),
        ]))),
    )
    .await;
    harness
        .use_case
        .execute(
            MetadataFactory::dataset_snapshot()
                .name(alias_foo.clone())
                .kind(odf::DatasetKind::Root)
                .build(),
            Default::default(),
        )
        .await
        .unwrap();
    harness.reset_collected_outbox_messages();

    // Each input under the reference of the snapshot: an alias does not reveal the
    // ID of a private dataset
    let input_refs = vec![
        alias_foo.as_local_ref(),
        odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("missing")).as_local_ref(),
        foo_id.as_local_ref(),
    ];
    let result = harness
        .use_case
        .execute(
            MetadataFactory::dataset_snapshot()
                .name(alias_bar.clone())
                .kind(odf::DatasetKind::Derivative)
                .push_event(
                    MetadataFactory::set_transform()
                        .inputs_from_refs(input_refs.clone())
                        .build(),
                )
                .build(),
            Default::default(),
        )
        .await;

    assert_matches!(
        result.map(|created| created.head),
        Err(CreateDatasetFromSnapshotError::MissingInputs(e))
            if e.dataset_ref == alias_bar.as_local_ref() && e.missing_inputs == input_refs
    );
    assert_matches!(
        harness
            .check_dataset_exists(&alias_bar.as_resolved(&DEFAULT_ACCOUNT_NAME))
            .await,
        Err(odf::DatasetRefUnresolvedError::NotFound(_))
    );
    assert_eq!(harness.collected_outbox_messages(), "");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(DatasetBaseUseCaseHarness, dataset_base_use_case_harness)]
struct CreateFromSnapshotUseCaseHarness {
    dataset_base_use_case_harness: DatasetBaseUseCaseHarness,
    use_case: Arc<dyn CreateDatasetFromSnapshotUseCase>,
    did_secret_key_repo: Arc<dyn DidSecretKeyRepository>,
}

impl CreateFromSnapshotUseCaseHarness {
    async fn new(maybe_mock_did_generator: Option<MockDidGenerator>) -> Self {
        Self::new_with_permission_checker(maybe_mock_did_generator, None).await
    }

    async fn new_with_permission_checker(
        maybe_mock_did_generator: Option<MockDidGenerator>,
        maybe_mock_dataset_permission_checker: Option<MockDatasetPermissionChecker>,
    ) -> Self {
        let dataset_base_use_case_harness =
            DatasetBaseUseCaseHarness::new(DatasetBaseUseCaseHarnessOpts {
                system_time_source_provider: SystemTimeSourceProvider::Stub(
                    SystemTimeSourceStub::new_set(
                        Utc.with_ymd_and_hms(2050, 1, 1, 12, 0, 0).unwrap(),
                    ),
                ),
                maybe_mock_did_generator,
                maybe_mock_dataset_permission_checker,
                ..DatasetBaseUseCaseHarnessOpts::default()
            })
            .await;

        let mut b =
            dill::CatalogBuilder::new_chained(dataset_base_use_case_harness.intermediate_catalog());
        b.add::<CreateDatasetFromSnapshotUseCaseImpl>()
            .add::<CreateDatasetUseCaseHelper>();

        let catalog = b.build();

        Self {
            dataset_base_use_case_harness,
            use_case: catalog.get_one().unwrap(),
            did_secret_key_repo: catalog.get_one().unwrap(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

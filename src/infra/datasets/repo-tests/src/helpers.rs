// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;

use chrono::{SubsecRound, Utc};
use database_common::testing::{
    RacingTransactionOutcome,
    in_committed_transaction,
    race_transactions,
};
use email_utils::Email;
use kamu_accounts::{Account, AccountRepository, AccountType};
use kamu_datasets::{DatasetBlock, DatasetEntry, DatasetEntryRepository};
use odf::metadata::testing::MetadataFactory;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) async fn new_account_with_name(
    account_repo: &Arc<dyn AccountRepository>,
    account_name: &str,
) -> Account {
    let (_, id) = odf::AccountID::new_generated_ed25519();

    let account = Account {
        id,
        resource_id: Account::generate_resource_id(),
        account_name: odf::AccountName::new_unchecked(account_name),
        email: Email::parse(format!("{account_name}@example.com").as_str()).unwrap(),
        display_name: String::new(),
        account_type: AccountType::User,
        avatar_url: None,
        registered_at: Utc::now().round_subsecs(6),
        provider: "unit-test-provider".to_string(),
        provider_identity_key: account_name.to_string(),
    };
    let create_res = account_repo.save_account(&account).await;

    assert_matches!(create_res, Ok(_));

    account
}

pub(crate) async fn new_account(account_repo: &Arc<dyn AccountRepository>) -> Account {
    new_account_with_name(account_repo, "unit-test-user").await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn new_dataset_entry_with(
    owner: &Account,
    dataset_name: &str,
    dataset_kind: odf::DatasetKind,
) -> DatasetEntry {
    // A fresh ID per call: tests rely on two calls with the same name being distinct datasets
    let (_, dataset_id) = odf::DatasetID::new_generated_ed25519();

    DatasetEntry::new(
        odf::DatasetHandle::new(
            odf::ResourceOwnerHandle::new_user(
                owner.resource_id,
                owner.id.clone(),
                owner.account_name.clone(),
            ),
            dataset_id,
            odf::DatasetName::new_unchecked(dataset_name),
            dataset_kind,
        ),
        DatasetEntry::generate_resource_id(),
        Utc::now().round_subsecs(6),
    )
}

pub(crate) fn new_dataset_entry(owner: &Account, dataset_kind: odf::DatasetKind) -> DatasetEntry {
    // NOTE: Dataset name mixed case here is intentional
    new_dataset_entry_with(owner, "daTAseT", dataset_kind)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) async fn init_test_account(
    catalog: &dill::Catalog,
) -> (odf::AccountID, odf::AccountName) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();

    let account = Account::dummy();

    account_repo.save_account(&account).await.unwrap();

    (account.id, account.account_name)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) async fn init_dataset_entry(
    catalog: &dill::Catalog,
    account_id: &odf::AccountID,
    account_name: &odf::AccountName,
    dataset_id: &odf::DatasetID,
    dataset_name: &odf::DatasetName,
    dataset_kind: odf::DatasetKind,
) {
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    dataset_entry_repo
        .save_dataset_entry(&DatasetEntry {
            handle: odf::DatasetHandle::new(
                odf::ResourceOwnerHandle::new_user(
                    odf::ResourceID::new(uuid::Uuid::new_v4()),
                    account_id.clone(),
                    account_name.clone(),
                ),
                dataset_id.clone(),
                dataset_name.clone(),
                dataset_kind,
            ),
            resource_id: DatasetEntry::generate_resource_id(),
            created_at: Utc::now(),
        })
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) async fn remove_dataset_entry(catalog: &dill::Catalog, dataset_id: &odf::DatasetID) {
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    dataset_entry_repo
        .delete_dataset_entry(dataset_id)
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn make_add_data_block(sequence_number: u64) -> DatasetBlock {
    let event = MetadataFactory::add_data()
        .prev_offset(if sequence_number > 1 {
            Some(sequence_number * 10 - 1)
        } else {
            None
        })
        .some_new_data_with_offset(sequence_number * 10, sequence_number * 10 + 9)
        .build();

    let block = MetadataFactory::metadata_block(event).build();

    make_block(sequence_number, &block, odf::MetadataEventType::AddData)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn make_execute_transform_block(sequence_number: u64) -> DatasetBlock {
    let event = MetadataFactory::execute_transform()
        .empty_query_inputs_from_seeded_ids(["upstream-1", "upstream-2"])
        .prev_offset(if sequence_number > 1 {
            Some(sequence_number * 10 - 1)
        } else {
            None
        })
        .some_new_data_with_offset(sequence_number * 10, sequence_number * 10 + 9)
        .build();

    let block = MetadataFactory::metadata_block(event).build();

    make_block(
        sequence_number,
        &block,
        odf::MetadataEventType::ExecuteTransform,
    )
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn make_seed_block(kind: odf::DatasetKind) -> DatasetBlock {
    let event = MetadataFactory::seed(kind).build();

    let block = MetadataFactory::metadata_block(event).build();

    make_block(0, &block, odf::MetadataEventType::Seed)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn make_info_block(sequence_number: u64) -> DatasetBlock {
    let event = MetadataFactory::set_info()
        .description("Test dataset")
        .keyword("demo")
        .build();

    let block = MetadataFactory::metadata_block(event).build();

    make_block(sequence_number, &block, odf::MetadataEventType::SetInfo)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn make_license_block(sequence_number: u64) -> DatasetBlock {
    let event = MetadataFactory::set_license()
        .short_name("MIT")
        .name("MIT License")
        .build();

    let block = MetadataFactory::metadata_block(event).build();

    make_block(sequence_number, &block, odf::MetadataEventType::SetLicense)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn make_block(
    sequence_number: u64,
    block: &odf::MetadataBlock,
    kind: odf::MetadataEventType,
) -> DatasetBlock {
    let block_hash =
        odf::Multihash::from_digest_sha3_256(format!("block-{sequence_number}").as_bytes());

    let block_payload = odf::MetadataBlockBytes::new(bytes::Bytes::from(
        odf::storage::serialize_metadata_block(block).unwrap(),
    ));

    DatasetBlock {
        event_kind: kind,
        sequence_number,
        block_hash,
        block_payload,
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Commits a new account with one entry per `(name, kind)`, for fixtures that
/// race their own transactions
pub(crate) async fn init_committed_entries(
    catalog: &dill::Catalog,
    entries: &[(&str, odf::DatasetKind)],
) -> (Account, Vec<DatasetEntry>) {
    in_committed_transaction(catalog, |catalog| async move {
        let account = new_account(&catalog.get_one::<dyn AccountRepository>().unwrap()).await;
        let entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();

        let mut saved = Vec::new();
        for (name, kind) in entries {
            let entry = new_dataset_entry_with(&account, name, *kind);
            entry_repo.save_dataset_entry(&entry).await.unwrap();
            saved.push(entry);
        }

        (account, saved)
    })
    .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What two racing transactions left behind after saving one block each to the
/// `Head` of the same new dataset
pub(crate) struct BlockSaveRace<E> {
    pub outcome: RacingTransactionOutcome<E>,
    pub committed_hashes: Vec<odf::Multihash>,
}

/// Races `save` of `first_block` against `save` of `second_block` (see
/// `race_transactions`), then reads the committed block hashes with
/// `committed_hashes`
pub(crate) async fn race_block_saves<E, Save, SaveFut, List, ListFut>(
    catalog: &dill::Catalog,
    first_block: DatasetBlock,
    second_block: DatasetBlock,
    save: Save,
    committed_hashes: List,
) -> BlockSaveRace<E>
where
    Save: Fn(dill::Catalog, odf::DatasetID, DatasetBlock) -> SaveFut + Copy + Send + 'static,
    SaveFut: Future<Output = Result<(), E>> + Send,
    E: Debug + Send + 'static,
    List: FnOnce(dill::Catalog, odf::DatasetID) -> ListFut,
    ListFut: Future<Output = Vec<odf::Multihash>>,
{
    let (_, entries) = init_committed_entries(catalog, &[("foo", odf::DatasetKind::Root)]).await;
    let dataset_id = entries[0].handle.did.clone();
    let second_dataset_id = dataset_id.clone();

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            save(catalog, dataset_id, first_block).await.unwrap();
        },
        move |catalog| save(catalog, second_dataset_id, second_block),
    )
    .await;

    let dataset_id = entries[0].handle.did.clone();
    let committed_hashes =
        in_committed_transaction(catalog, |catalog| committed_hashes(catalog, dataset_id)).await;

    BlockSaveRace {
        outcome,
        committed_hashes,
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

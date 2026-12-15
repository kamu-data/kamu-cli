// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::LazyLock;
use std::{assert_matches, slice};

use chrono::{DateTime, TimeDelta, TimeZone, Utc};
use database_common::PaginationOpts;
use database_common::testing::{
    RacingTransactionOutcome,
    in_committed_transaction,
    in_rolled_back_transaction,
    race_transactions,
};
use dill::Catalog;
use event_sourcing::EventID;
use futures::TryStreamExt;
use internal_error::InternalError;
use kamu_accounts::{Account, AccountRepository, AccountType};
use kamu_resources::{
    CreateResourceError,
    Description,
    ResourceAnnotations,
    ResourceHandle,
    ResourceHandleRow,
    ResourceHeaders,
    ResourceHeadersExt,
    ResourceID,
    ResourceLabelPair,
    ResourceLabelProjectionRepository,
    ResourceName,
    ResourceOwnerProjectionRepository,
    ResourcePhase,
    ResourcePhaseCounts,
    ResourcePurgeDeadline,
    ResourceQuery,
    ResourceRawEventQuery,
    ResourceRepository,
    ResourceScope,
    ResourceSearchFilter,
    ResourceSnapshot,
    ResourceSnapshotUpdate,
    ResourceStatus,
    ResourceSummaryRow,
    ResourceTargetProjectionRepository,
    ResourceTypeQuery,
    ResourceVisibility,
    TypeRef,
    TypeUri,
    UpdateResourceError,
    deleted_account_name_sentinel,
    description_annotation_type_ref,
    new_pending_resource_status,
    owner_ids,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

static TEST_KIND: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("TestKind"));
static OTHER_KIND: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("OtherKind"));
static KIND_A: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("KindA"));
static KIND_A_V2: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("KindA-v2"));
static KIND_B: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("KindB"));
static KIND_C: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("KindC"));

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn make_test_snapshot(
    account: &odf::ResourceOwnerHandle,
    schema: &TypeUri,
    name: &str,
) -> ResourceSnapshot {
    let id = ResourceID::new(uuid::Uuid::new_v4());

    ResourceSnapshot {
        id,
        schema: schema.clone(),
        headers: ResourceHeaders::simple(Utc::now(), id, account.clone(), name),
        spec: serde_json::json!({"key": "value"}),
        status: None,
        last_event_id: None,
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn status_with_phase(phase: ResourcePhase) -> ResourceStatus {
    let mut status = new_pending_resource_status();
    status.phase = phase;
    status
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_no_resources_initially(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_name = odf::AccountName::new_unchecked("test-account");
    let account_id = odf::AccountID::new_seeded_ed25519(account_name.as_bytes());

    let snapshots: Vec<_> = repo
        .list_resource_snapshots(
            &account_id,
            &ResourceScope::default(),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(snapshots, []);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_create_and_find_resource(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "my-resource");
    snapshot.id = repo.new_resource_id().await.unwrap();
    let id = snapshot.id;

    repo.create_resource(&snapshot).await.unwrap();

    let found = repo.find_resource_snapshot_by_id(&id).await.unwrap();
    assert!(found.is_some());
    let found = found.unwrap();
    assert_eq!(found.id, id);
    assert_eq!(found.schema, *TEST_KIND);
    assert_eq!(found.headers.name, "my-resource");
    assert_eq!(found.last_event_id, None);

    let found_id = repo
        .find_resource_id_by_name(
            &account_handle.did,
            &TEST_KIND,
            &"my-resource".parse().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(found_id, Some(id));

    let found = repo
        .find_resource_snapshot(&ResourceRawEventQuery {
            schema: TEST_KIND.clone(),
            id,
        })
        .await
        .unwrap();
    assert!(found.is_some());
    assert_eq!(found.unwrap().id, id);

    let not_found = repo
        .find_resource_snapshot(&ResourceRawEventQuery {
            schema: OTHER_KIND.clone(),
            id,
        })
        .await
        .unwrap();
    assert!(not_found.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_create_find_update_resource_with_populated_labels_annotations(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "labeled-resource");
    snapshot.id = repo.new_resource_id().await.unwrap();
    let id = snapshot.id;

    snapshot
        .headers
        .labels
        .entries
        .insert("env".parse().unwrap(), serde_json::json!("prod").into());
    snapshot.headers.labels.entries.insert(
        "https://opendatafabric.org/schemas/labels/v1/Team"
            .parse()
            .unwrap(),
        serde_json::json!({ "name": "data-platform", "oncall": ["alice", "bob"] }).into(),
    );
    snapshot.headers.annotations.entries.insert(
        "https://opendatafabric.org/schemas/labels/v1/Repo"
            .parse()
            .unwrap(),
        serde_json::json!("https://github.com/open-data-fabric/spec").into(),
    );

    repo.create_resource(&snapshot).await.unwrap();

    let found = repo
        .find_resource_snapshot_by_id(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.headers.labels, snapshot.headers.labels);
    assert_eq!(found.headers.annotations, snapshot.headers.annotations);

    let mut updated_headers = found.headers.clone();
    updated_headers
        .labels
        .entries
        .insert("env".parse().unwrap(), serde_json::json!("staging").into());
    updated_headers.labels.entries.remove(
        &"https://opendatafabric.org/schemas/labels/v1/Team"
            .parse()
            .unwrap(),
    );
    updated_headers.annotations.entries.insert(
        "owner".parse().unwrap(),
        serde_json::json!("https://github.com/open-data-fabric").into(),
    );

    let event_id = EventID::new(1);
    let updated_snapshot = ResourceSnapshot {
        headers: updated_headers.clone(),
        last_event_id: Some(event_id),
        ..found.clone()
    };

    repo.update_resource(&updated_snapshot, found.last_event_id)
        .await
        .unwrap();

    let found_after_update = repo
        .find_resource_snapshot_by_id(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found_after_update.headers.labels, updated_headers.labels);
    assert_eq!(
        found_after_update.headers.annotations,
        updated_headers.annotations
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_resource_snapshots_by_ids(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");

    let mut first = make_test_snapshot(&account_handle, &TEST_KIND, "first");
    first.id = repo.new_resource_id().await.unwrap();
    let mut second = make_test_snapshot(&account_handle, &OTHER_KIND, "second");
    second.id = repo.new_resource_id().await.unwrap();
    let mut other_account = make_test_snapshot(&other_account_handle, &TEST_KIND, "other-account");
    other_account.id = repo.new_resource_id().await.unwrap();
    let missing_id = repo.new_resource_id().await.unwrap();

    repo.create_resource(&first).await.unwrap();
    repo.create_resource(&second).await.unwrap();
    repo.create_resource(&other_account).await.unwrap();

    let found = repo
        .find_resource_snapshots_by_ids(
            &account_handle.did,
            &[second.id, missing_id, first.id, other_account.id],
        )
        .await
        .unwrap();

    let found_ids = found
        .into_iter()
        .map(|snapshot| snapshot.id)
        .collect::<Vec<_>>();
    assert_eq!(found_ids, vec![second.id, first.id]);

    // Request order is the contract, so reversing the request must reverse the
    // result. Asserting only the forward case would pass against a backend that
    // returns an arbitrary-but-stable scan order.
    let reversed = repo
        .find_resource_snapshots_by_ids(
            &account_handle.did,
            &[other_account.id, first.id, missing_id, second.id],
        )
        .await
        .unwrap();

    let reversed_ids = reversed
        .into_iter()
        .map(|snapshot| snapshot.id)
        .collect::<Vec<_>>();
    assert_eq!(reversed_ids, vec![first.id, second.id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_resource_handles_by_ids(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");

    let found = repo
        .find_resource_handles_by_ids(Some(&account_handle.did), &[])
        .await
        .unwrap();
    assert!(found.is_empty());

    let mut first = make_test_snapshot(&account_handle, &TEST_KIND, "first");
    first.id = repo.new_resource_id().await.unwrap();
    // Different schema on purpose: unlike `search_resource_handles`, this
    // method has no schema filter, so a match here must still come back.
    let mut second = make_test_snapshot(&account_handle, &OTHER_KIND, "second");
    second.id = repo.new_resource_id().await.unwrap();
    let mut other_account = make_test_snapshot(&other_account_handle, &TEST_KIND, "other-account");
    other_account.id = repo.new_resource_id().await.unwrap();
    let mut to_delete = make_test_snapshot(&account_handle, &TEST_KIND, "to-delete");
    to_delete.id = repo.new_resource_id().await.unwrap();
    let missing_id = repo.new_resource_id().await.unwrap();

    repo.create_resource(&first).await.unwrap();
    repo.create_resource(&second).await.unwrap();
    repo.create_resource(&other_account).await.unwrap();
    repo.create_resource(&to_delete).await.unwrap();

    let deleted = ResourceSnapshot {
        headers: ResourceHeaders {
            deletion_requested_at: Some(Utc::now()),
            deleted_at: Some(Utc::now()),
            ..to_delete.headers.clone()
        },
        ..to_delete.clone()
    };
    repo.update_resource(&deleted, None).await.unwrap();

    let found = repo
        .find_resource_handles_by_ids(Some(&account_handle.did), &[first.id])
        .await
        .unwrap();
    let found_ids = found.into_iter().map(|row| row.id).collect::<Vec<_>>();
    assert_eq!(found_ids, vec![*first.id.as_ref()]);

    let found = repo
        .find_resource_handles_by_ids(
            Some(&account_handle.did),
            &[
                first.id,
                second.id,
                missing_id,
                other_account.id,
                to_delete.id,
            ],
        )
        .await
        .unwrap();
    // Request order is the contract: the survivors keep the relative order they
    // were asked in, with misses simply absent.
    assert!(found[2].deleted_at.is_some(), "deleted resources are found");
    let found_ids = found.into_iter().map(|row| row.id).collect::<Vec<_>>();
    assert_eq!(
        found_ids,
        vec![
            *first.id.as_ref(),
            *second.id.as_ref(),
            *to_delete.id.as_ref()
        ]
    );

    // Without an account, every account's are found
    let in_any_account = repo
        .find_resource_handles_by_ids(None, &[other_account.id, missing_id, first.id])
        .await
        .unwrap();
    assert_eq!(
        in_any_account
            .into_iter()
            .map(|row| (row.id, row.account_id))
            .collect::<Vec<_>>(),
        [
            (
                *other_account.id.as_ref(),
                other_account.headers.account.did.clone()
            ),
            (*first.id.as_ref(), account_handle.did.clone()),
        ]
    );

    // Reversing the request must reverse the result, which an arbitrary-but-
    // stable scan order would not do.
    let reversed = repo
        .find_resource_handles_by_ids(
            Some(&account_handle.did),
            &[
                to_delete.id,
                other_account.id,
                missing_id,
                second.id,
                first.id,
            ],
        )
        .await
        .unwrap();
    let reversed_ids = reversed.into_iter().map(|row| row.id).collect::<Vec<_>>();
    assert_eq!(
        reversed_ids,
        vec![
            *to_delete.id.as_ref(),
            *second.id.as_ref(),
            *first.id.as_ref()
        ]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_touch_live_resources(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");

    let touched = repo
        .touch_live_resources(&account_handle.did, &[])
        .await
        .unwrap();
    assert_eq!(touched, []);

    let live = make_test_snapshot(&account_handle, &TEST_KIND, "live");
    let deleting = make_test_snapshot(&account_handle, &TEST_KIND, "deleting");
    let deleted = make_test_snapshot(&account_handle, &OTHER_KIND, "deleted");
    let other_account = make_test_snapshot(&other_account_handle, &TEST_KIND, "other-account");
    let missing_id = ResourceID::new(uuid::Uuid::new_v4());
    for snapshot in [&live, &deleting, &deleted, &other_account] {
        repo.create_resource(snapshot).await.unwrap();
    }
    request_deletion(repo.as_ref(), &deleting, None)
        .await
        .unwrap();
    request_deletion(repo.as_ref(), &deleted, Some(Utc::now()))
        .await
        .unwrap();
    let live_before = repo.find_resource_snapshot_by_id(&live.id).await.unwrap();

    let touched = repo
        .touch_live_resources(
            &account_handle.did,
            &[
                live.id,
                deleting.id,
                deleted.id,
                other_account.id,
                missing_id,
            ],
        )
        .await
        .unwrap();
    assert_eq!(touched, [live.id]);

    // The touch changes nothing a read sees
    let live_after = repo.find_resource_snapshot_by_id(&live.id).await.unwrap();
    assert_eq!(live_after, live_before);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The touch waits for the deletion request, then finds the owner not live;
/// the in-memory manager fails its commit instead
pub async fn test_touch_after_concurrent_deletion_request(catalog: &Catalog) {
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let owner = make_test_snapshot(&account_handle, &TEST_KIND, "owner");
    let owner_id = owner.id;
    in_committed_transaction(catalog, {
        let owner = owner.clone();
        |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            repo.create_resource(&owner).await.unwrap();
        }
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            request_deletion(repo.as_ref(), &owner, None).await.unwrap();
        },
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            let touched = repo
                .touch_live_resources(&account_handle.did, &[owner_id])
                .await
                .unwrap();
            if touched.is_empty() {
                return Err(OwnerNotLive);
            }
            Ok(())
        },
    )
    .await;

    assert_matches!(
        outcome,
        RacingTransactionOutcome::FailedAtWrite(OwnerNotLive)
            | RacingTransactionOutcome::FailedAtCommit(_)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The deletion request waits for the touch, then requests the deletion
pub async fn test_deletion_request_after_concurrent_touch(catalog: &Catalog) {
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let owner = make_test_snapshot(&account_handle, &TEST_KIND, "owner");
    let owner_id = owner.id;
    in_committed_transaction(catalog, {
        let owner = owner.clone();
        |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            repo.create_resource(&owner).await.unwrap();
        }
    })
    .await;

    let outcome = race_transactions(
        catalog,
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            let touched = repo
                .touch_live_resources(&account_handle.did, &[owner_id])
                .await
                .unwrap();
            assert_eq!(touched, [owner_id]);
        },
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            request_deletion(repo.as_ref(), &owner, None).await
        },
    )
    .await;

    assert_matches!(outcome, RacingTransactionOutcome::Committed);
    let found = in_committed_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn ResourceRepository>()
            .unwrap()
            .find_resource_snapshot_by_id(&owner_id)
            .await
            .unwrap()
            .unwrap()
    })
    .await;
    assert!(found.headers.deletion_requested_at.is_some());
}

#[derive(Debug)]
struct OwnerNotLive;

async fn request_deletion(
    repo: &dyn ResourceRepository,
    snapshot: &ResourceSnapshot,
    deleted_at: Option<DateTime<Utc>>,
) -> Result<(), UpdateResourceError> {
    let mut snapshot = snapshot.clone();
    snapshot.headers.deletion_requested_at = Some(Utc::now());
    snapshot.headers.deleted_at = deleted_at;
    repo.update_resource(&snapshot, snapshot.last_event_id)
        .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_resource_snapshots_by_schema_and_ids(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");

    let mut first = make_test_snapshot(&account_handle, &TEST_KIND, "first");
    first.id = repo.new_resource_id().await.unwrap();
    let mut second = make_test_snapshot(&account_handle, &OTHER_KIND, "second");
    second.id = repo.new_resource_id().await.unwrap();
    let mut third = make_test_snapshot(&other_account_handle, &TEST_KIND, "third");
    third.id = repo.new_resource_id().await.unwrap();
    let missing_id = repo.new_resource_id().await.unwrap();

    repo.create_resource(&first).await.unwrap();
    repo.create_resource(&second).await.unwrap();
    repo.create_resource(&third).await.unwrap();

    let found = repo
        .find_resource_snapshots_by_schema_and_ids(
            &TEST_KIND,
            &[second.id, missing_id, third.id, first.id],
        )
        .await
        .unwrap();

    // Request order is the contract. `third` belongs to another account: this
    // lookup is by schema, not by account, so it is expected in the result.
    let found_ids = found
        .into_iter()
        .map(|snapshot| snapshot.id)
        .collect::<Vec<_>>();
    assert_eq!(found_ids, vec![third.id, first.id]);

    // Reversing the request must reverse the result.
    let reversed = repo
        .find_resource_snapshots_by_schema_and_ids(
            &TEST_KIND,
            &[first.id, third.id, missing_id, second.id],
        )
        .await
        .unwrap();
    let reversed_ids = reversed
        .into_iter()
        .map(|snapshot| snapshot.id)
        .collect::<Vec<_>>();
    assert_eq!(reversed_ids, vec![first.id, third.id]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_search_resource_handles(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    seed_search_resource_handles(repo.as_ref(), &account_handle).await;

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("app-%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["app-beta", "app-alpha"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("APP-%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["app-beta", "app-alpha"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactNames(vec![
                    "app-alpha".parse().unwrap(),
                    "db-alpha".parse().unwrap(),
                ])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec!["app-alpha", "db-alpha"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactNames(vec![
                    "App-Alpha".parse().unwrap(),
                    "DB-ALPHA".parse().unwrap(),
                ])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec!["app-alpha", "db-alpha"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::types(vec![
                ResourceTypeQuery {
                    schema: TEST_KIND.clone(),
                    query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
                ResourceTypeQuery {
                    schema: OTHER_KIND.clone(),
                    query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
            ]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        names,
        vec!["app-alpha", "app-beta", "app-delta", "app-gamma"]
    );

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("app-other-%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    assert!(rows.is_empty());

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern(String::new())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    assert!(rows.is_empty());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_search_resource_handles_exact_ids(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let ids = seed_search_resource_handles(repo.as_ref(), &account_handle).await;

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactIds(vec![ids.app_alpha])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["app-alpha"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactIds(vec![ids.app_alpha, ids.db_alpha])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec!["app-alpha", "db-alpha"]);

    let missing_id = repo.new_resource_id().await.unwrap();
    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactIds(vec![ids.app_alpha, missing_id])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["app-alpha"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                OTHER_KIND.clone(),
                Some(ResourceQuery::ExactIds(vec![ids.app_alpha])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    assert!(rows.is_empty());

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactIds(vec![ids.other_account])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    assert!(rows.is_empty());

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::types(vec![
                ResourceTypeQuery {
                    schema: TEST_KIND.clone(),
                    query: Some(ResourceQuery::ExactIds(vec![ids.app_alpha, ids.app_gamma])),
                    account_id: None,
                    label_pairs: vec![],
                },
                ResourceTypeQuery {
                    schema: OTHER_KIND.clone(),
                    query: Some(ResourceQuery::ExactIds(vec![ids.app_alpha, ids.app_gamma])),
                    account_id: None,
                    label_pairs: vec![],
                },
            ]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec!["app-alpha", "app-gamma"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(TEST_KIND.clone(), Some(ResourceQuery::ExactIds(vec![]))),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    assert!(rows.is_empty());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A scope where only *some* rows are vacuous.
///
/// `ResourceScope::is_vacuous` folds with `.all()`, so this scope is not
/// vacuous and no short-circuit fires — the empty list reaches the query
/// builder. The single-row cases above never exercise that path, because one
/// empty row makes the whole scope vacuous and returns before any SQL is built.
///
/// Both SQL backends happen to render the empty list correctly today (`SQLite`
/// accepts `IN ()` as an extension, and Postgres' `STRING_TO_ARRAY('', ',')`
/// yields an empty array, so both match nothing). That is load-bearing but
/// unobvious, and neither is required by the SQL standard — this test pins it
/// so a future rewrite of the predicate builder cannot regress it silently.
///
/// A vacuous row matches nothing, so the result is exactly what the non-vacuous
/// row alone would return.
pub async fn test_search_resource_handles_partially_vacuous_scope(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    seed_search_resource_handles(repo.as_ref(), &account_handle).await;

    for empty_query in [
        ResourceQuery::ExactIds(vec![]),
        ResourceQuery::ExactNames(vec![]),
    ] {
        let scope = ResourceScope::types(vec![
            ResourceTypeQuery {
                schema: TEST_KIND.clone(),
                query: Some(empty_query.clone()),
                account_id: None,
                label_pairs: vec![],
            },
            ResourceTypeQuery {
                schema: OTHER_KIND.clone(),
                query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                account_id: None,
                label_pairs: vec![],
            },
        ]);

        let rows = repo
            .search_resource_handles(
                &account_handle.did,
                &scope,
                ResourceVisibility::Active,
                &ResourceSearchFilter::default(),
                PaginationOpts::from_max_results(10),
            )
            .await
            .unwrap();
        let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
        names.sort();
        assert_eq!(
            names,
            vec!["app-delta", "app-gamma"],
            "the vacuous row must contribute nothing, not widen or break the query"
        );

        // The count shares the scope predicate, so it must agree.
        let count = repo
            .count_search_resource_handles(
                &account_handle.did,
                &scope,
                ResourceVisibility::Active,
                &ResourceSearchFilter::default(),
            )
            .await
            .unwrap();
        assert_eq!(count, 2);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_search_resource_handles_any_type(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let ids = seed_search_resource_handles(repo.as_ref(), &account_handle).await;

    // `AnyType` finds a match regardless of which seeded schema it carries,
    // with no schema filter narrowing the search.
    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::AnyType {
                query: Some(ResourceQuery::ExactIds(vec![ids.app_alpha, ids.app_gamma])),
                account_id: None,
                label_pairs: vec![],
            },
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        names,
        vec!["app-alpha", "app-gamma"],
        "AnyType must match ids across differing schemas"
    );

    // Account scoping still applies under `AnyType` — it only removes the
    // schema filter, not the account filter.
    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::AnyType {
                query: Some(ResourceQuery::ExactIds(vec![ids.other_account])),
                account_id: None,
                label_pairs: vec![],
            },
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    assert!(rows.is_empty(), "AnyType must not cross account boundaries");

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::AnyType {
                query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                account_id: None,
                label_pairs: vec![],
            },
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        names,
        vec!["app-alpha", "app-beta", "app-delta", "app-gamma"],
        "AnyType name-pattern search must span every schema"
    );

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::AnyType {
                query: Some(ResourceQuery::ExactIds(vec![ids.app_alpha, ids.app_gamma])),
                account_id: None,
                label_pairs: vec![],
            },
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 2);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_count_search_resource_handles_exact_ids(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let ids = seed_search_resource_handles(repo.as_ref(), &account_handle).await;

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactIds(vec![ids.app_alpha, ids.db_alpha])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 2);

    let missing_id = repo.new_resource_id().await.unwrap();
    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactIds(vec![ids.app_alpha, missing_id])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 1);

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(TEST_KIND.clone(), Some(ResourceQuery::ExactIds(vec![]))),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Pins escaping behavior for literal `_` inside a `NamePattern`.
pub async fn test_search_resource_handles_pattern_special_characters(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    // "a-b" and "a_b" differ only in whether the middle character is a
    // literal underscore or a hyphen — an unescaped `_` in a LIKE pattern
    // would match both.
    for name in ["a-b", "a_b", "a-b-plain"] {
        let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, name);
        snapshot.id = repo.new_resource_id().await.unwrap();
        repo.create_resource(&snapshot).await.unwrap();
    }

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("a_b".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["a_b"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("a-b-%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["a-b-plain"]);

    // A `%` is deliberately NOT tested as a literal here: `NamePattern` is a
    // `LIKE` pattern by ODF definition, and the repository escapes it with
    // `sql_like_escape_pattern`, which passes `%` through as a wildcard. A
    // caller cannot pre-escape a literal `%` into this field — the two escapes
    // would compound into `\\%` ("a backslash, then a wildcard").
    //
    // That is sound because a `ResourceName` is a hostname, so `%` is
    // unrepresentable in a stored name in the first place. Both halves are
    // already pinned where they belong: `test_sql_like_escape_literal` in
    // `database-common`, and
    // `resource_names_cannot_contain_like_metacharacters` in the CLI
    // resolution-service tests.
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_count_search_resource_handles(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    seed_search_resource_handles(repo.as_ref(), &account_handle).await;

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("app-%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 2);

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactNames(vec![
                    "App-Alpha".parse().unwrap(),
                    "DB-ALPHA".parse().unwrap(),
                ])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 2);

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::types(vec![
                ResourceTypeQuery {
                    schema: TEST_KIND.clone(),
                    query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
                ResourceTypeQuery {
                    schema: OTHER_KIND.clone(),
                    query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
            ]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 4);

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("app-other-%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 0);

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(TEST_KIND.clone(), Some(ResourceQuery::ExactNames(vec![]))),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_resource_name_case_insensitive(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    // Stored names are always lowercase (as produced by try_new).
    let mut alpha = make_test_snapshot(&account_handle, &TEST_KIND, "my-resource");
    alpha.id = repo.new_resource_id().await.unwrap();
    let id = alpha.id;
    repo.create_resource(&alpha).await.unwrap();

    let mut beta = make_test_snapshot(&account_handle, &TEST_KIND, "other-resource");
    beta.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&beta).await.unwrap();

    let found = repo
        .find_resource_id_by_name(
            &account_handle.did,
            &TEST_KIND,
            &"My-Resource".parse().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(found, Some(id));

    let found = repo
        .find_resource_id_by_name(
            &account_handle.did,
            &TEST_KIND,
            &"MY-RESOURCE".parse().unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(found, Some(id));

    let rows = repo
        .resolve_resource_ids_by_names(
            &account_handle.did,
            &TEST_KIND,
            &[
                "My-Resource".parse().unwrap(),
                "OTHER-RESOURCE".parse().unwrap(),
            ],
            ResourceVisibility::Active,
        )
        .await
        .unwrap();
    // Request order is the contract, and it holds even though the requested
    // spelling differs in case from the stored one.
    let names = rows
        .into_iter()
        .map(|(name, _)| name.to_string())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["my-resource", "other-resource"]);

    let rows = repo
        .resolve_resource_ids_by_names(
            &account_handle.did,
            &TEST_KIND,
            &[
                "OTHER-RESOURCE".parse().unwrap(),
                "My-Resource".parse().unwrap(),
            ],
            ResourceVisibility::Active,
        )
        .await
        .unwrap();
    let names = rows
        .into_iter()
        .map(|(name, _)| name.to_string())
        .collect::<Vec<_>>();
    assert_eq!(names, vec!["other-resource", "my-resource"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::ExactNames(vec![
                    "MY-RESOURCE".parse().unwrap(),
                ])),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|r| r.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["my-resource"]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &ResourceScope::one_type(
                TEST_KIND.clone(),
                Some(ResourceQuery::NamePattern("MY-%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|r| r.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["my-resource"]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Seeds resources and their label projection rows.
async fn seed_label_filtered_resources(
    repo: &dyn ResourceRepository,
    projection_repo: &dyn ResourceLabelProjectionRepository,
    account_handle: &odf::ResourceOwnerHandle,
) {
    for (name, labels) in [
        ("prod-data", vec![("environment", "prod"), ("team", "data")]),
        (
            "prod-infra",
            vec![("environment", "prod"), ("team", "infra")],
        ),
        (
            "staging-data",
            vec![("environment", "staging"), ("team", "data")],
        ),
    ] {
        let mut snapshot = make_test_snapshot(account_handle, &TEST_KIND, name);
        snapshot.id = repo.new_resource_id().await.unwrap();
        snapshot.headers.labels.entries = labels
            .iter()
            .map(|(k, v)| ((*k).parse().unwrap(), serde_json::json!(v).into()))
            .collect();

        repo.create_resource(&snapshot).await.unwrap();

        let entries = labels
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect::<Vec<_>>();
        projection_repo
            .replace_entries(&snapshot.id, &entries)
            .await
            .unwrap();
    }
}

/// Seeds one labelled resource of an arbitrary type.
async fn seed_labelled_resource(
    repo: &dyn ResourceRepository,
    projection_repo: &dyn ResourceLabelProjectionRepository,
    account_handle: &odf::ResourceOwnerHandle,
    schema: &TypeUri,
    name: &str,
    labels: &[(&str, &str)],
) {
    let mut snapshot = make_test_snapshot(account_handle, schema, name);
    snapshot.id = repo.new_resource_id().await.unwrap();
    snapshot.headers.labels.entries = labels
        .iter()
        .map(|(k, v)| ((*k).parse().unwrap(), serde_json::json!(v).into()))
        .collect();

    repo.create_resource(&snapshot).await.unwrap();

    let entries = labels
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect::<Vec<_>>();
    projection_repo
        .replace_entries(&snapshot.id, &entries)
        .await
        .unwrap();
}

/// Per-row label pairs: two scope rows filtering by **different** labels.
///
/// The capability the per-row `label_pairs` exist for. A backend that hoisted
/// the pairs out of the row, evaluating one filter for the whole scope, returns
/// the wrong set here while still passing every single-row label test.
///
/// Like `test_search_resource_handles_per_row_account`, this is the only safety
/// net for `SQLite`, whose scope predicate is built with a runtime
/// `QueryBuilder` and so is not compile-time checked.
pub async fn test_search_resource_handles_per_row_labels(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    for (schema, name, labels) in [
        (&*KIND_A, "a-prod", vec![("environment", "prod")]),
        (&*KIND_A, "a-staging", vec![("environment", "staging")]),
        (&*KIND_B, "b-prod", vec![("environment", "prod")]),
        (&*KIND_B, "b-staging", vec![("environment", "staging")]),
    ] {
        seed_labelled_resource(
            repo.as_ref(),
            projection_repo.as_ref(),
            &account_handle,
            schema,
            name,
            &labels,
        )
        .await;
    }

    // KindA filtered to prod, KindB filtered to staging — in one call.
    let scope = ResourceScope::Types(vec![
        ResourceTypeQuery {
            schema: KIND_A.clone(),
            query: None,
            account_id: None,
            label_pairs: label_pairs_of(&[("environment", "prod")]),
        },
        ResourceTypeQuery {
            schema: KIND_B.clone(),
            query: None,
            account_id: None,
            label_pairs: label_pairs_of(&[("environment", "staging")]),
        },
    ]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &scope,
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        names,
        vec!["a-prod", "b-staging"],
        "each row must apply only its own label pairs"
    );

    // The count must agree with the rows, or pagination totals drift.
    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &scope,
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 2);

    // A filtered row beside an unfiltered one: the filter must not leak.
    let mixed_scope = ResourceScope::Types(vec![
        ResourceTypeQuery {
            schema: KIND_A.clone(),
            query: None,
            account_id: None,
            label_pairs: label_pairs_of(&[("environment", "prod")]),
        },
        ResourceTypeQuery {
            schema: KIND_B.clone(),
            query: None,
            account_id: None,
            label_pairs: Vec::new(),
        },
    ]);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &mixed_scope,
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        names,
        vec!["a-prod", "b-prod", "b-staging"],
        "an unfiltered row must not inherit its neighbour's label pairs"
    );

    // `list_resource_snapshots` shares the scope shape, so it must agree.
    let snapshots = repo
        .list_resource_snapshots(
            &account_handle.did,
            &scope,
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let mut names = snapshots
        .into_iter()
        .map(|s| s.headers.name.to_string())
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec!["a-prod", "b-staging"]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `AnyType` carries label pairs for the whole scope, spanning every type.
pub async fn test_search_resource_handles_any_type_labels(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    for (schema, name, labels) in [
        (&*KIND_A, "any-a-prod", vec![("environment", "prod")]),
        (&*KIND_A, "any-a-staging", vec![("environment", "staging")]),
        (&*KIND_B, "any-b-prod", vec![("environment", "prod")]),
    ] {
        seed_labelled_resource(
            repo.as_ref(),
            projection_repo.as_ref(),
            &account_handle,
            schema,
            name,
            &labels,
        )
        .await;
    }

    let scope = ResourceScope::AnyType {
        query: None,
        account_id: None,
        label_pairs: label_pairs_of(&[("environment", "prod")]),
    };

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &scope,
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(
        names,
        vec!["any-a-prod", "any-b-prod"],
        "an any-type scope must apply its labels across every type"
    );

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &scope,
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 2);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The resolved `(key, value)` pairs a scope row carries.
fn label_pairs_of(pairs: &[(&str, &str)]) -> Vec<ResourceLabelPair> {
    pairs
        .iter()
        .map(|(key, value)| (TypeRef::Name((*key).parse().unwrap()), (*value).to_string()))
        .collect()
}

/// One type, unnarrowed by name, filtered by `label_pairs`.
fn one_type_scope_with_labels(label_pairs: Vec<ResourceLabelPair>) -> ResourceScope {
    ResourceScope::Types(vec![ResourceTypeQuery {
        schema: TEST_KIND.clone(),
        query: None,
        account_id: None,
        label_pairs,
    }])
}

async fn filtered_list_names(
    repo: &dyn ResourceRepository,
    account_handle: &odf::ResourceOwnerHandle,
    label_pairs: Vec<ResourceLabelPair>,
) -> Vec<String> {
    let snapshots = repo
        .list_resource_snapshots(
            &account_handle.did,
            &one_type_scope_with_labels(label_pairs),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    let mut names = snapshots
        .into_iter()
        .map(|s| s.headers.name.to_string())
        .collect::<Vec<_>>();
    names.sort();
    names
}

pub async fn test_list_resource_snapshots_label_filtering(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    seed_label_filtered_resources(repo.as_ref(), projection_repo.as_ref(), &account_handle).await;

    let names = filtered_list_names(repo.as_ref(), &account_handle, Vec::new()).await;
    assert_eq!(names, vec!["prod-data", "prod-infra", "staging-data"]);

    let names = filtered_list_names(
        repo.as_ref(),
        &account_handle,
        label_pairs_of(&[("environment", "prod")]),
    )
    .await;
    assert_eq!(names, vec!["prod-data", "prod-infra"]);

    let names = filtered_list_names(
        repo.as_ref(),
        &account_handle,
        label_pairs_of(&[("environment", "prod"), ("team", "data")]),
    )
    .await;
    assert_eq!(names, vec!["prod-data"]);

    let names = filtered_list_names(
        repo.as_ref(),
        &account_handle,
        label_pairs_of(&[("environment", "nope")]),
    )
    .await;
    assert!(names.is_empty(), "expected no matches, got {names:?}");

    let names = filtered_list_names(
        repo.as_ref(),
        &account_handle,
        label_pairs_of(&[("no-such-label", "x")]),
    )
    .await;
    assert!(names.is_empty(), "expected no matches, got {names:?}");

    let names = filtered_list_names(
        repo.as_ref(),
        &account_handle,
        label_pairs_of(&[("environment", "PROD")]),
    )
    .await;
    assert!(names.is_empty(), "expected no matches, got {names:?}");
}

pub async fn test_search_resource_handles_label_filtering(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    seed_label_filtered_resources(repo.as_ref(), projection_repo.as_ref(), &account_handle).await;

    let scope_with_pattern = |pattern: &str| {
        ResourceScope::Types(vec![ResourceTypeQuery {
            schema: TEST_KIND.clone(),
            query: Some(ResourceQuery::NamePattern(pattern.to_string())),
            account_id: None,
            label_pairs: label_pairs_of(&[("environment", "prod")]),
        }])
    };

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &scope_with_pattern("%"),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec!["prod-data", "prod-infra"]);

    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &scope_with_pattern("%"),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 2);

    let rows = repo
        .search_resource_handles(
            &account_handle.did,
            &scope_with_pattern("%-infra"),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(10),
        )
        .await
        .unwrap();
    let names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
    assert_eq!(names, vec!["prod-infra"]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct SeededSearchHandleIds {
    app_alpha: ResourceID,
    db_alpha: ResourceID,
    app_gamma: ResourceID,
    other_account: ResourceID,
}

/// Per-row account: a scope row may name its own account, and rows that do not
/// fall back to the default scalar.
///
/// This is the *only* safety net for the `SQLite` backend, whose scope
/// predicate is built with a runtime `QueryBuilder` and so is not compile-time
/// checked.
pub async fn test_search_resource_handles_per_row_account(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");
    seed_search_resource_handles(repo.as_ref(), &account_handle).await;

    let search = async |scope: ResourceScope| {
        let rows = repo
            .search_resource_handles(
                &account_handle.did,
                &scope,
                ResourceVisibility::Active,
                &ResourceSearchFilter::default(),
                PaginationOpts::from_max_results(100),
            )
            .await
            .unwrap();
        let mut names = rows.into_iter().map(|row| row.name).collect::<Vec<_>>();
        names.sort();
        names
    };

    // A row naming another account reads that account, not the caller's — the
    // whole point of the stage.
    assert_eq!(
        search(ResourceScope::Types(vec![ResourceTypeQuery {
            schema: TEST_KIND.clone(),
            query: None,
            account_id: Some(other_account_handle.did.clone()),
            label_pairs: vec![],
        }]))
        .await,
        vec!["app-other-account"]
    );

    // A row with no account falls back to the default one.
    assert_eq!(
        search(ResourceScope::Types(vec![ResourceTypeQuery {
            schema: TEST_KIND.clone(),
            query: None,
            account_id: None,
            label_pairs: vec![],
        }]))
        .await,
        vec!["app-alpha", "app-beta", "db-alpha"]
    );

    // Both in one call: the two rows are a logical OR spanning two accounts,
    // which is what the ODF-shaped API exists to express.
    assert_eq!(
        search(ResourceScope::Types(vec![
            ResourceTypeQuery {
                schema: TEST_KIND.clone(),
                query: Some(ResourceQuery::NamePattern("app-a%".to_string())),
                account_id: None,
                label_pairs: vec![],
            },
            ResourceTypeQuery {
                schema: TEST_KIND.clone(),
                query: None,
                account_id: Some(other_account_handle.did.clone()),
                label_pairs: vec![],
            },
        ]))
        .await,
        vec!["app-alpha", "app-other-account"]
    );

    // The per-row account narrows as well as redirects: the caller's own
    // resources are excluded from a row naming someone else.
    assert_eq!(
        search(ResourceScope::Types(vec![ResourceTypeQuery {
            schema: TEST_KIND.clone(),
            query: Some(ResourceQuery::NamePattern("app-a%".to_string())),
            account_id: Some(other_account_handle.did.clone()),
            label_pairs: vec![],
        }]))
        .await,
        Vec::<String>::new(),
        "`app-alpha` belongs to the caller, so a row naming another account must not see it"
    );

    // `AnyType` carries an account too, spanning every schema under it rather
    // than the caller's own. Its own branch of the scope predicate, so the
    // `Types` rows above do not cover it.
    assert_eq!(
        search(ResourceScope::AnyType {
            query: None,
            account_id: Some(other_account_handle.did.clone()),
            label_pairs: vec![],
        })
        .await,
        vec!["app-other-account"]
    );

    // ...and falls back to the default scalar when it names none. Spans every
    // schema, unlike the `TEST_KIND`-filtered rows above.
    assert_eq!(
        search(ResourceScope::AnyType {
            query: None,
            account_id: None,
            label_pairs: vec![],
        })
        .await,
        vec![
            "app-alpha",
            "app-beta",
            "app-delta",
            "app-gamma",
            "db-alpha"
        ]
    );

    // `count_search_resource_handles` shares the scope predicate with
    // `search_resource_handles`, so it must agree row-for-row.
    let count = repo
        .count_search_resource_handles(
            &account_handle.did,
            &ResourceScope::Types(vec![ResourceTypeQuery {
                schema: TEST_KIND.clone(),
                query: None,
                account_id: Some(other_account_handle.did.clone()),
                label_pairs: vec![],
            }]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
        )
        .await
        .unwrap();
    assert_eq!(count, 1, "count must honour the per-row account too");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn seed_search_resource_handles(
    repo: &dyn ResourceRepository,
    account_handle: &odf::ResourceOwnerHandle,
) -> SeededSearchHandleIds {
    let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");

    let mut ids = std::collections::HashMap::new();
    // Results are ordered `updated_at DESC, resource_id DESC`. Seeding with a
    // bare `Utc::now()` per row lets two rows share a timestamp, which drops
    // the tiebreak onto a random v4 UUID and makes order assertions flip. Stagger
    // the timestamps so `updated_at` alone decides, newest last in this list.
    let base = Utc::now() - chrono::Duration::seconds(60);
    for (index, (kind, name, account)) in [
        (&*TEST_KIND, "app-alpha", account_handle.clone()),
        (&*TEST_KIND, "app-beta", account_handle.clone()),
        (&*TEST_KIND, "db-alpha", account_handle.clone()),
        (&*OTHER_KIND, "app-gamma", account_handle.clone()),
        (&*OTHER_KIND, "app-delta", account_handle.clone()),
        (&*TEST_KIND, "app-other-account", other_account_handle),
    ]
    .into_iter()
    .enumerate()
    {
        let mut snapshot = make_test_snapshot(&account, kind, name);
        snapshot.id = repo.new_resource_id().await.unwrap();
        snapshot.headers = ResourceHeaders::simple(
            base + chrono::Duration::seconds(i64::try_from(index).unwrap()),
            snapshot.id,
            account.clone(),
            name,
        );
        ids.insert(name, snapshot.id);
        repo.create_resource(&snapshot).await.unwrap();
    }

    SeededSearchHandleIds {
        app_alpha: ids["app-alpha"],
        db_alpha: ids["db-alpha"],
        app_gamma: ids["app-gamma"],
        other_account: ids["app-other-account"],
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_create_resource_duplicate_fails(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut first = make_test_snapshot(&account_handle, &TEST_KIND, "duplicate-resource");
    first.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&first).await.unwrap();

    // Same name - should be considered duplicate
    let mut second = make_test_snapshot(&account_handle, &TEST_KIND, "duplicate-resource");
    second.id = repo.new_resource_id().await.unwrap();

    let result = repo.create_resource(&second).await;
    assert_matches!(result, Err(CreateResourceError::Duplicate(_)));

    // The transaction stays usable: the caller may look the first one up, or
    // create the second under another name
    let found_id = repo
        .find_resource_id_by_name(&account_handle.did, &TEST_KIND, &first.headers.name)
        .await
        .unwrap();
    assert_eq!(found_id, Some(first.id));

    second.headers.name = "other-resource".parse().unwrap();
    repo.create_resource(&second).await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_create_resource_with_taken_id_fails(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let first = make_test_snapshot(&account_handle, &TEST_KIND, "first-resource");
    repo.create_resource(&first).await.unwrap();

    // Not a duplicate, which means a taken name
    let mut second = make_test_snapshot(&account_handle, &TEST_KIND, "second-resource");
    second.id = first.id;

    let result = repo.create_resource(&second).await;
    assert_matches!(result, Err(CreateResourceError::Internal(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_create_resource_duplicate_ignore_case_fails(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut first = make_test_snapshot(&account_handle, &TEST_KIND, "duplicate-resource");
    first.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&first).await.unwrap();

    // Same name but different case - should still be considered duplicate
    let mut second = make_test_snapshot(&account_handle, &TEST_KIND, "Duplicate-Resource");
    second.id = repo.new_resource_id().await.unwrap();

    let result = repo.create_resource(&second).await;
    assert_matches!(result, Err(CreateResourceError::Duplicate(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_update_resource(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "update-me");
    snapshot.id = repo.new_resource_id().await.unwrap();
    let id = snapshot.id;
    repo.create_resource(&snapshot).await.unwrap();

    let event_id = EventID::new(1);
    let mut annotations = snapshot.headers.annotations.entries.clone();
    annotations.insert(
        description_annotation_type_ref(),
        serde_json::json!("Updated description").into(),
    );
    let updated = ResourceSnapshot {
        headers: ResourceHeaders {
            annotations: ResourceAnnotations {
                entries: annotations,
            },
            generation: 1,
            updated_at: Utc::now(),
            ..snapshot.headers.clone()
        },
        last_event_id: Some(event_id),
        ..snapshot.clone()
    };

    repo.update_resource(&updated, None).await.unwrap();

    let found = repo
        .find_resource_snapshot_by_id(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        found
            .headers
            .annotations
            .get::<Description>()
            .map(Result::unwrap),
        Some(Description::parse(&serde_json::json!("Updated description")).unwrap())
    );
    assert_eq!(found.headers.generation, 1);
    assert_eq!(found.last_event_id, Some(event_id));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_status_generation_round_trips(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "status-counted");
    snapshot.id = repo.new_resource_id().await.unwrap();
    snapshot.headers.status_generation = 4;
    let id = snapshot.id;
    repo.create_resource(&snapshot).await.unwrap();

    let read_status_generations = async || {
        let by_id = repo
            .find_resource_snapshot_by_id(&id)
            .await
            .unwrap()
            .unwrap();
        let by_query = repo
            .find_resource_snapshot(&ResourceRawEventQuery {
                schema: TEST_KIND.clone(),
                id,
            })
            .await
            .unwrap()
            .unwrap();
        let by_ids = repo
            .find_resource_snapshots_by_ids(&account_handle.did, &[id])
            .await
            .unwrap();
        let by_schema_and_ids = repo
            .find_resource_snapshots_by_schema_and_ids(&TEST_KIND, &[id])
            .await
            .unwrap();
        let listed: Vec<_> = repo
            .list_resource_snapshots(
                &account_handle.did,
                &ResourceScope::default(),
                ResourceVisibility::Active,
                &ResourceSearchFilter::default(),
                PaginationOpts::from_max_results(100),
            )
            .try_collect()
            .await
            .unwrap();

        [by_id, by_query]
            .into_iter()
            .chain(by_ids)
            .chain(by_schema_and_ids)
            .chain(listed)
            .map(|s| s.headers.status_generation)
            .collect::<Vec<_>>()
    };

    assert_eq!(read_status_generations().await, [4; 5]);

    let updated = ResourceSnapshot {
        headers: ResourceHeaders {
            status_generation: 7,
            ..snapshot.headers.clone()
        },
        last_event_id: Some(EventID::new(1)),
        ..snapshot.clone()
    };
    repo.update_resources(&[ResourceSnapshotUpdate {
        snapshot: updated,
        expected_last_event_id: None,
    }])
    .await
    .unwrap();

    assert_eq!(read_status_generations().await, [7; 5]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_update_resource_wrong_event_id_fails(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "concurrent-resource");
    snapshot.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&snapshot).await.unwrap();

    // Resource has last_event_id = None, but we pass Some(...)
    let result = repo
        .update_resource(&snapshot, Some(EventID::new(99)))
        .await;
    assert_matches!(result, Err(UpdateResourceError::ConcurrentModification(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_update_resource_optimistic_locking(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "locked-resource");
    snapshot.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&snapshot).await.unwrap();

    // First update: sets last_event_id to Some(1)
    let event_id_v1 = EventID::new(1);
    let v1 = ResourceSnapshot {
        headers: ResourceHeaders {
            generation: 1,
            ..snapshot.headers.clone()
        },
        last_event_id: Some(event_id_v1),
        ..snapshot.clone()
    };
    repo.update_resource(&v1, None).await.unwrap();

    // Second update using correct expected_last_event_id
    let event_id_v2 = EventID::new(2);
    let v2 = ResourceSnapshot {
        headers: ResourceHeaders {
            generation: 2,
            ..v1.headers.clone()
        },
        last_event_id: Some(event_id_v2),
        ..v1.clone()
    };
    repo.update_resource(&v2, Some(event_id_v1)).await.unwrap();

    // Stale update using the old event id should fail
    let result = repo.update_resource(&v2, Some(event_id_v1)).await;
    assert_matches!(result, Err(UpdateResourceError::ConcurrentModification(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_update_resources(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut first = make_test_snapshot(&account_handle, &TEST_KIND, "bulk-first");
    first.id = repo.new_resource_id().await.unwrap();
    let mut second = make_test_snapshot(&account_handle, &TEST_KIND, "bulk-second");
    second.id = repo.new_resource_id().await.unwrap();

    repo.create_resource(&first).await.unwrap();
    repo.create_resource(&second).await.unwrap();

    let first_event_id = EventID::new(1);
    let second_event_id = EventID::new(2);

    let mut first_annotations = first.headers.annotations.entries.clone();
    first_annotations.insert(
        description_annotation_type_ref(),
        serde_json::json!("Updated first").into(),
    );
    let mut second_annotations = second.headers.annotations.entries.clone();
    second_annotations.insert(
        description_annotation_type_ref(),
        serde_json::json!("Updated second").into(),
    );

    let updated_first = ResourceSnapshot {
        headers: ResourceHeaders {
            annotations: ResourceAnnotations {
                entries: first_annotations,
            },
            generation: 1,
            updated_at: Utc::now(),
            ..first.headers.clone()
        },
        last_event_id: Some(first_event_id),
        ..first.clone()
    };
    let updated_second = ResourceSnapshot {
        headers: ResourceHeaders {
            annotations: ResourceAnnotations {
                entries: second_annotations,
            },
            generation: 1,
            updated_at: Utc::now(),
            ..second.headers.clone()
        },
        last_event_id: Some(second_event_id),
        ..second.clone()
    };

    repo.update_resources(&[
        ResourceSnapshotUpdate {
            snapshot: updated_first.clone(),
            expected_last_event_id: None,
        },
        ResourceSnapshotUpdate {
            snapshot: updated_second.clone(),
            expected_last_event_id: None,
        },
    ])
    .await
    .unwrap();

    let found_first = repo
        .find_resource_snapshot_by_id(&first.id)
        .await
        .unwrap()
        .unwrap();
    let found_second = repo
        .find_resource_snapshot_by_id(&second.id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        found_first
            .headers
            .annotations
            .get::<Description>()
            .map(Result::unwrap),
        updated_first
            .headers
            .annotations
            .get::<Description>()
            .map(Result::unwrap)
    );
    assert_eq!(found_first.headers.generation, 1);
    assert_eq!(found_first.last_event_id, Some(first_event_id));

    assert_eq!(
        found_second
            .headers
            .annotations
            .get::<Description>()
            .map(Result::unwrap),
        updated_second
            .headers
            .annotations
            .get::<Description>()
            .map(Result::unwrap)
    );
    assert_eq!(found_second.headers.generation, 1);
    assert_eq!(found_second.last_event_id, Some(second_event_id));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_update_resources_wrong_event_id_fails(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut first = make_test_snapshot(&account_handle, &TEST_KIND, "bulk-concurrent-first");
    first.id = repo.new_resource_id().await.unwrap();
    let mut second = make_test_snapshot(&account_handle, &TEST_KIND, "bulk-concurrent-second");
    second.id = repo.new_resource_id().await.unwrap();

    repo.create_resource(&first).await.unwrap();
    repo.create_resource(&second).await.unwrap();

    let updated_first = ResourceSnapshot {
        headers: ResourceHeaders {
            generation: 1,
            ..first.headers.clone()
        },
        last_event_id: Some(EventID::new(1)),
        ..first.clone()
    };
    let updated_second = ResourceSnapshot {
        headers: ResourceHeaders {
            generation: 1,
            ..second.headers.clone()
        },
        last_event_id: Some(EventID::new(2)),
        ..second.clone()
    };

    let result = repo
        .update_resources(&[
            ResourceSnapshotUpdate {
                snapshot: updated_first,
                expected_last_event_id: Some(EventID::new(99)),
            },
            ResourceSnapshotUpdate {
                snapshot: updated_second,
                expected_last_event_id: None,
            },
        ])
        .await;

    assert_matches!(result, Err(UpdateResourceError::ConcurrentModification(_)));

    let found_first = repo
        .find_resource_snapshot_by_id(&first.id)
        .await
        .unwrap()
        .unwrap();
    let found_second = repo
        .find_resource_snapshot_by_id(&second.id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(found_first.last_event_id, None);
    assert_eq!(found_first.headers.generation, 0);
    assert_eq!(found_second.last_event_id, None);
    assert_eq!(found_second.headers.generation, 0);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_list_resource_snapshots_by_scope(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    for i in 1..=3_u32 {
        let mut snapshot = make_test_snapshot(&account_handle, &KIND_A, &format!("resource-a-{i}"));
        snapshot.id = repo.new_resource_id().await.unwrap();
        repo.create_resource(&snapshot).await.unwrap();
    }
    for i in 1..=2_u32 {
        let mut snapshot = make_test_snapshot(&account_handle, &KIND_B, &format!("resource-b-{i}"));
        snapshot.id = repo.new_resource_id().await.unwrap();
        repo.create_resource(&snapshot).await.unwrap();
    }

    let kind_a: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::one_type(KIND_A.clone(), None),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(kind_a.len(), 3);
    assert!(kind_a.iter().all(|s| s.schema == *KIND_A));

    let kind_b: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::one_type(KIND_B.clone(), None),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(kind_b.len(), 2);
    assert!(kind_b.iter().all(|s| s.schema == *KIND_B));

    let kind_c: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::one_type(KIND_C.clone(), None),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(kind_c, []);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_list_resource_snapshots_with_queries(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut app_a = make_test_snapshot(&account_handle, &KIND_A, "app-alpha");
    app_a.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&app_a).await.unwrap();

    let mut db_a = make_test_snapshot(&account_handle, &KIND_A, "db-alpha");
    db_a.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&db_a).await.unwrap();

    let mut app_b = make_test_snapshot(&account_handle, &KIND_B, "app-beta");
    app_b.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&app_b).await.unwrap();

    let names = |snapshots: Vec<ResourceSnapshot>| {
        let mut names = snapshots
            .into_iter()
            .map(|snapshot| snapshot.headers.name.to_string())
            .collect::<Vec<_>>();
        names.sort();
        names
    };

    // A name pattern narrows within one type.
    let matched: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::one_type(
                KIND_A.clone(),
                Some(ResourceQuery::NamePattern("app-%".to_string())),
            ),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(names(matched), vec!["app-alpha"]);

    // An exact ID is matched as an ID, never as a `LIKE` pattern.
    let by_id: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::one_type(KIND_A.clone(), Some(ResourceQuery::ExactIds(vec![db_a.id]))),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(names(by_id), vec!["db-alpha"]);

    // An ID belonging to another type yields nothing rather than erroring.
    let wrong_type: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::one_type(KIND_B.clone(), Some(ResourceQuery::ExactIds(vec![db_a.id]))),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(wrong_type, []);

    // Each type carries its own query, so one call can span several.
    let multi_type: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::types(vec![
                ResourceTypeQuery {
                    schema: KIND_A.clone(),
                    query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
                ResourceTypeQuery {
                    schema: KIND_B.clone(),
                    query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
            ]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(names(multi_type), vec!["app-alpha", "app-beta"]);

    // A per-type query applies only to its own type.
    let asymmetric: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::types(vec![
                ResourceTypeQuery {
                    schema: KIND_A.clone(),
                    query: Some(ResourceQuery::NamePattern("db-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
                ResourceTypeQuery {
                    schema: KIND_B.clone(),
                    query: None,
                    account_id: None,
                    label_pairs: vec![],
                },
            ]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(names(asymmetric), vec!["app-beta", "db-alpha"]);

    // A query spanning every type.
    let any_type: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::any_type_with_query(ResourceQuery::NamePattern("app-%".to_string())),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(names(any_type), vec!["app-alpha", "app-beta"]);

    // Exact names across every type — the `AnyType` + `ExactNames` pairing.
    let any_type_names: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::any_type_with_query(ResourceQuery::ExactNames(vec![
                "app-alpha".parse().unwrap(),
                "app-beta".parse().unwrap(),
            ])),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(names(any_type_names), vec!["app-alpha", "app-beta"]);

    // Per-type exact names in a multi-type scope.
    let multi_type_names: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::types(vec![
                ResourceTypeQuery {
                    schema: KIND_A.clone(),
                    query: Some(ResourceQuery::ExactNames(vec!["db-alpha".parse().unwrap()])),
                    account_id: None,
                    label_pairs: vec![],
                },
                ResourceTypeQuery {
                    schema: KIND_B.clone(),
                    query: Some(ResourceQuery::ExactNames(vec!["app-beta".parse().unwrap()])),
                    account_id: None,
                    label_pairs: vec![],
                },
            ]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(multi_type_names.len(), 2);

    // Mixed query modes across rows — the pairing must bind each type to *its
    // own* query, so a cross-wired implementation would return the wrong rows
    // here even though every individual mode works in isolation.
    let mixed: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::types(vec![
                ResourceTypeQuery {
                    schema: KIND_A.clone(),
                    query: Some(ResourceQuery::ExactIds(vec![db_a.id])),
                    account_id: None,
                    label_pairs: vec![],
                },
                ResourceTypeQuery {
                    schema: KIND_B.clone(),
                    query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
            ]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(names(mixed), vec!["app-beta", "db-alpha"]);

    // Swapping the two queries must change the result, proving the binding is
    // positional rather than "any query matches any type".
    let mixed_swapped: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::types(vec![
                ResourceTypeQuery {
                    schema: KIND_A.clone(),
                    query: Some(ResourceQuery::NamePattern("app-%".to_string())),
                    account_id: None,
                    label_pairs: vec![],
                },
                ResourceTypeQuery {
                    schema: KIND_B.clone(),
                    query: Some(ResourceQuery::ExactIds(vec![db_a.id])),
                    account_id: None,
                    label_pairs: vec![],
                },
            ]),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        names(mixed_swapped),
        vec!["app-alpha"],
        "`db_a.id` belongs to KIND_A, so scoping it to KIND_B must match nothing"
    );

    // An empty type list can never match, and must not degrade into "all".
    let empty_scope: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::Types(Vec::new()),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(empty_scope, []);

    // Pagination must apply after filtering, not before.
    let first_page: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::any_type_with_query(ResourceQuery::NamePattern("app-%".to_string())),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts {
                limit: 1,
                offset: 0,
            },
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(first_page.len(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_list_all_resource_snapshots(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");

    for i in 1..=2_u32 {
        let mut snapshot = make_test_snapshot(&account_handle, &KIND_A, &format!("resource-a-{i}"));
        snapshot.id = repo.new_resource_id().await.unwrap();
        repo.create_resource(&snapshot).await.unwrap();
    }
    for i in 1..=2_u32 {
        let mut snapshot = make_test_snapshot(&account_handle, &KIND_B, &format!("resource-b-{i}"));
        snapshot.id = repo.new_resource_id().await.unwrap();
        repo.create_resource(&snapshot).await.unwrap();
    }

    // Resources for a different account — must not appear in results
    let mut other = make_test_snapshot(&other_account_handle, &KIND_A, "other-resource");
    other.id = repo.new_resource_id().await.unwrap();
    repo.create_resource(&other).await.unwrap();

    let all: Vec<_> = repo
        .list_resource_snapshots(
            &account_handle.did,
            &ResourceScope::default(),
            ResourceVisibility::Active,
            &ResourceSearchFilter::default(),
            PaginationOpts::from_max_results(100),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(all.len(), 4);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_summarize_resources(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");

    let mut pending = make_test_snapshot(&account_handle, &KIND_A, "pending");
    pending.id = repo.new_resource_id().await.unwrap();
    pending.status = None;
    repo.create_resource(&pending).await.unwrap();

    let mut ready = make_test_snapshot(&account_handle, &KIND_A, "ready");
    ready.id = repo.new_resource_id().await.unwrap();
    ready.status = Some(status_with_phase(ResourcePhase::Ready));
    repo.create_resource(&ready).await.unwrap();

    let mut pending_v2 = make_test_snapshot(&account_handle, &KIND_A, "pending-v2");
    pending_v2.id = repo.new_resource_id().await.unwrap();
    pending_v2.schema = KIND_A_V2.clone();
    pending_v2.status = None;
    repo.create_resource(&pending_v2).await.unwrap();

    let mut failed = make_test_snapshot(&account_handle, &KIND_B, "failed");
    failed.id = repo.new_resource_id().await.unwrap();
    failed.status = Some(status_with_phase(ResourcePhase::Failed));
    repo.create_resource(&failed).await.unwrap();

    let mut pending_b = make_test_snapshot(&account_handle, &KIND_B, "pending-b");
    pending_b.id = repo.new_resource_id().await.unwrap();
    pending_b.status = None;
    repo.create_resource(&pending_b).await.unwrap();

    let mut deleting = make_test_snapshot(&account_handle, &KIND_B, "deleting");
    deleting.id = repo.new_resource_id().await.unwrap();
    deleting.headers.deletion_requested_at = Some(Utc::now());
    deleting.status = Some(status_with_phase(ResourcePhase::Deleting));
    repo.create_resource(&deleting).await.unwrap();

    let mut deleted = make_test_snapshot(&account_handle, &KIND_B, "deleted");
    deleted.id = repo.new_resource_id().await.unwrap();
    deleted.headers.deletion_requested_at = Some(Utc::now());
    deleted.headers.deleted_at = Some(Utc::now());
    deleted.status = Some(status_with_phase(ResourcePhase::Deleted));
    repo.create_resource(&deleted).await.unwrap();

    let mut other_account = make_test_snapshot(&other_account_handle, &KIND_A, "other-account");
    other_account.id = repo.new_resource_id().await.unwrap();
    other_account.status = Some(status_with_phase(ResourcePhase::Reconciling));
    repo.create_resource(&other_account).await.unwrap();

    let summary = repo.summarize_resources(account_handle.did).await.unwrap();

    assert_eq!(
        summary,
        vec![
            ResourceSummaryRow {
                schema: "KindA".to_string(),
                total_count: 2,
                phase_counts: ResourcePhaseCounts {
                    pending: 1,
                    reconciling: 0,
                    ready: 1,
                    degraded: 0,
                    failed: 0,
                    deleting: 0,
                    deleted: 0,
                },
            },
            ResourceSummaryRow {
                schema: "KindA-v2".to_string(),
                total_count: 1,
                phase_counts: ResourcePhaseCounts {
                    pending: 1,
                    reconciling: 0,
                    ready: 0,
                    degraded: 0,
                    failed: 0,
                    deleting: 0,
                    deleted: 0,
                },
            },
            ResourceSummaryRow {
                schema: "KindB".to_string(),
                total_count: 4,
                phase_counts: ResourcePhaseCounts {
                    pending: 1,
                    reconciling: 0,
                    ready: 0,
                    degraded: 0,
                    failed: 1,
                    deleting: 1,
                    deleted: 1,
                },
            },
        ]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_resource_in_deletion_round_trips(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    // Whole seconds: storages keep timestamps at different precisions
    let requested_at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let deleted_at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 1, 0).unwrap();
    let scope = ResourceScope::one_type(TEST_KIND.clone(), None);

    // An account per case, so that its listings see its own resource only
    for (account_name, deleted_at, visibility, phase) in [
        (
            "deleting-account",
            None,
            ResourceVisibility::IncludeDeleting,
            ResourcePhase::Deleting,
        ),
        (
            "deleted-account",
            Some(deleted_at),
            ResourceVisibility::DeletedOnly,
            ResourcePhase::Deleted,
        ),
    ] {
        let account_handle = odf::ResourceOwnerHandle::new_user_seeded(account_name);
        let snapshot = create_test_resource(repo.as_ref(), &account_handle, "doomed").await;
        let snapshot = match deleted_at {
            Some(deleted_at) => {
                delete_test_resource(repo.as_ref(), snapshot, requested_at, deleted_at).await
            }
            None => request_test_resource_deletion(repo.as_ref(), snapshot, requested_at).await,
        };

        for (read, found) in
            read_test_snapshot_every_way(repo.as_ref(), &snapshot, &scope, visibility).await
        {
            assert_eq!(found.len(), 1, "{phase:?}, {read}");
            let headers = &found[0].headers;
            assert_eq!(headers.name.as_str(), "doomed", "{phase:?}, {read}");
            assert_eq!(
                headers.deletion_requested_at,
                Some(requested_at),
                "{phase:?}, {read}"
            );
            assert_eq!(headers.deleted_at, deleted_at, "{phase:?}, {read}");
            assert_eq!(
                found[0].status.as_ref().unwrap().phase,
                phase,
                "{phase:?}, {read}"
            );
        }

        let by_ids = repo
            .find_resource_handles_by_ids(Some(&account_handle.did), &[snapshot.id])
            .await
            .unwrap();
        let searched = repo
            .search_resource_handles(
                &account_handle.did,
                &scope,
                visibility,
                &ResourceSearchFilter::default(),
                PaginationOpts::from_max_results(10),
            )
            .await
            .unwrap();
        for (read, found) in [("by ids", by_ids), ("searched", searched)] {
            assert_eq!(found.len(), 1, "{phase:?}, {read}");
            assert_eq!(
                found[0].deletion_requested_at,
                Some(requested_at),
                "{phase:?}, {read}"
            );
            assert_eq!(found[0].deleted_at, deleted_at, "{phase:?}, {read}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_visibility_by_deletion_state(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();
    let create = |name| {
        create_labelled_test_resource(
            repo.as_ref(),
            projection_repo.as_ref(),
            &account_handle,
            name,
            ("env", "prod"),
        )
    };
    let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let live = create("live").await;
    let deleting = create("deleting").await;
    let deleting =
        request_test_resource_deletion(repo.as_ref(), deleting, t0 + TimeDelta::minutes(5)).await;
    let deleted = create("deleted").await;
    let deleted = delete_test_resource(repo.as_ref(), deleted, t0, t0).await;

    let names: Vec<ResourceName> = ["live", "deleting", "deleted"]
        .map(|name| name.parse().unwrap())
        .to_vec();
    let scopes = [
        (
            "unfiltered",
            ResourceScope::one_type(TEST_KIND.clone(), None),
        ),
        (
            "label-filtered",
            one_type_scope_with_labels(label_pairs_of(&[("env", "prod")])),
        ),
    ];

    for (name, expected) in names.iter().zip([Some(live.id), None, None]) {
        assert_eq!(
            repo.find_resource_id_by_name(&account_handle.did, &TEST_KIND, name)
                .await
                .unwrap(),
            expected,
            "only a live resource holds its name"
        );
    }
    assert_eq!(
        repo.find_resource_ids_by_schema_and_label(&account_handle.did, &TEST_KIND, "env", "prod")
            .await
            .unwrap(),
        vec![live.id]
    );
    assert_eq!(
        repo.find_resource_ids_by_schema_and_label_any_account(&TEST_KIND, "env", "prod")
            .await
            .unwrap(),
        vec![live.id]
    );

    for (visibility, expected) in [
        (ResourceVisibility::Active, vec![live.id]),
        (
            ResourceVisibility::IncludeDeleting,
            vec![live.id, deleting.id],
        ),
        (
            ResourceVisibility::IncludeDeleted,
            vec![live.id, deleting.id, deleted.id],
        ),
        (
            ResourceVisibility::DeletedOnly,
            vec![deleting.id, deleted.id],
        ),
    ] {
        let resolved = repo
            .resolve_resource_ids_by_names(&account_handle.did, &TEST_KIND, &names, visibility)
            .await
            .unwrap();
        assert_eq!(
            resolved.into_iter().map(|(_, id)| id).collect::<Vec<_>>(),
            expected,
            "resolve with {visibility:?}"
        );

        for (scope_name, scope) in &scopes {
            let reads = run_listing_reads(
                repo.as_ref(),
                &account_handle.did,
                scope,
                visibility,
                &ResourceSearchFilter::default(),
                PaginationOpts::from_max_results(10),
            )
            .await;
            assert_eq!(
                reads.searched_ids(),
                expected,
                "search with {visibility:?}, {scope_name}"
            );
            assert_eq!(
                reads.count,
                expected.len(),
                "count with {visibility:?}, {scope_name}"
            );
            assert_eq!(
                reads.listed_ids(),
                expected,
                "list with {visibility:?}, {scope_name}"
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_deleted_resources_share_name_with_live_one(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let name: ResourceName = "shared".parse().unwrap();

    // Deletions complete, and are requested, opposite to creation, so the order
    // below cannot come from creation time or ID
    let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let minutes = |minutes| t0 + TimeDelta::minutes(minutes);
    let create = || create_test_resource(repo.as_ref(), &account_handle, "shared");

    let newest_deleted = create().await;
    let newest_deleted =
        delete_test_resource(repo.as_ref(), newest_deleted, minutes(1), minutes(4)).await;
    let oldest_deleted = create().await;
    let oldest_deleted =
        delete_test_resource(repo.as_ref(), oldest_deleted, minutes(2), minutes(3)).await;
    let newest_deleting = create().await;
    let newest_deleting =
        request_test_resource_deletion(repo.as_ref(), newest_deleting, minutes(6)).await;
    let oldest_deleting = create().await;
    let oldest_deleting =
        request_test_resource_deletion(repo.as_ref(), oldest_deleting, minutes(5)).await;
    let live = create().await;

    // Writes to a deleted resource or one being deleted do not take the name back
    update_test_resource(repo.as_ref(), &newest_deleted, |_| {}).await;
    update_test_resource(repo.as_ref(), &oldest_deleting, |update| {
        update.status = Some(status_with_phase(ResourcePhase::Deleting));
    })
    .await;

    assert_eq!(
        repo.find_resource_id_by_name(&account_handle.did, &TEST_KIND, &name)
            .await
            .unwrap(),
        Some(live.id)
    );

    let deleting = vec![oldest_deleting.id, newest_deleting.id];
    let deleted = vec![newest_deleted.id, oldest_deleted.id];
    for (visibility, expected) in [
        (ResourceVisibility::Active, vec![live.id]),
        (
            ResourceVisibility::IncludeDeleting,
            [vec![live.id], deleting.clone()].concat(),
        ),
        (
            ResourceVisibility::IncludeDeleted,
            [vec![live.id], deleting.clone(), deleted.clone()].concat(),
        ),
        (
            ResourceVisibility::DeletedOnly,
            [deleting, deleted].concat(),
        ),
    ] {
        let resolved = repo
            .resolve_resource_ids_by_names(
                &account_handle.did,
                &TEST_KIND,
                slice::from_ref(&name),
                visibility,
            )
            .await
            .unwrap();
        assert_eq!(
            resolved.into_iter().map(|(_, id)| id).collect::<Vec<_>>(),
            expected,
            "resolve with {visibility:?}"
        );
    }

    let differently_cased_name: ResourceName = "SHARED".parse().unwrap();
    let resolved = repo
        .resolve_resource_ids_by_names(
            &account_handle.did,
            &TEST_KIND,
            slice::from_ref(&differently_cased_name),
            ResourceVisibility::IncludeDeleting,
        )
        .await
        .unwrap();
    assert_eq!(
        resolved.into_iter().map(|(_, id)| id).collect::<Vec<_>>(),
        vec![live.id, oldest_deleting.id, newest_deleting.id],
        "names resolve ignoring case"
    );

    // Last: on Postgres the failed insert aborts the transaction
    let mut duplicate = make_test_snapshot(&account_handle, &TEST_KIND, "shared");
    duplicate.id = repo.new_resource_id().await.unwrap();
    assert_matches!(
        repo.create_resource(&duplicate).await,
        Err(CreateResourceError::Duplicate(_)),
        "a live resource still holds its name"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_listings_with_deleted_resources_run_newest_deletion_first(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let t0 = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let minutes = |minutes| t0 + TimeDelta::minutes(minutes);
    let create = |name| create_test_resource(repo.as_ref(), &account_handle, name);

    // Deletions are requested, and so last updated, in another order than they
    // complete
    let completed_last = create("completed-last").await;
    let completed_last =
        delete_test_resource(repo.as_ref(), completed_last, minutes(1), minutes(9)).await;
    let completed_first = create("completed-first").await;
    let completed_first =
        delete_test_resource(repo.as_ref(), completed_first, minutes(3), minutes(4)).await;
    let deleting = create("deleting").await;
    let deleting = request_test_resource_deletion(repo.as_ref(), deleting, minutes(6)).await;

    // Last updated among the others, yet listed before them
    let older_live = create("older-live").await;
    let newer_live = create("newer-live").await;
    for (live, updated_at) in [(&older_live, minutes(5)), (&newer_live, minutes(7))] {
        update_test_resource(repo.as_ref(), live, |update| {
            update.headers.updated_at = updated_at;
        })
        .await;
    }

    let live = vec![newer_live.id, older_live.id];
    let deleted = vec![completed_last.id, deleting.id, completed_first.id];
    for (visibility, expected) in [
        (
            ResourceVisibility::IncludeDeleted,
            [live, deleted.clone()].concat(),
        ),
        (ResourceVisibility::DeletedOnly, deleted),
    ] {
        let scope = ResourceScope::one_type(TEST_KIND.clone(), None);
        let mut searched = Vec::new();
        let mut listed = Vec::new();
        for offset in (0..expected.len()).step_by(2) {
            let page = PaginationOpts { limit: 2, offset };
            let reads = run_listing_reads(
                repo.as_ref(),
                &account_handle.did,
                &scope,
                visibility,
                &ResourceSearchFilter::default(),
                page,
            )
            .await;
            searched.extend(reads.searched_ids());
            listed.extend(reads.listed_ids());
        }

        assert_eq!(searched, expected, "search with {visibility:?}");
        assert_eq!(listed, expected, "list with {visibility:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_resources_due_for_purge(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let alice = odf::ResourceOwnerHandle::new_user_seeded("alice");
    let bob = odf::ResourceOwnerHandle::new_user_seeded("bob");
    // Whole seconds: storages keep timestamps at different precisions
    let at = |hour| Utc.with_ymd_and_hms(2026, 1, 1, hour, 0, 0).unwrap();

    let mut deleted = Vec::new();
    for (account, schema, name) in [
        (&alice, &*TEST_KIND, "first"),
        (&bob, &*OTHER_KIND, "second"),
        (&alice, &*OTHER_KIND, "third"),
        (&bob, &*TEST_KIND, "kept-forever"),
    ] {
        let snapshot = create_test_resource_of(repo.as_ref(), account, schema, name).await;
        deleted.push(delete_test_resource(repo.as_ref(), snapshot, at(0), at(1)).await);
    }
    create_test_resource(repo.as_ref(), &alice, "live").await;

    // Set out of order, to check the ordering of the due query
    repo.set_purge_deadlines(&[
        ResourcePurgeDeadline {
            id: deleted[2].id,
            purge_at: at(4),
        },
        ResourcePurgeDeadline {
            id: deleted[0].id,
            purge_at: at(2),
        },
        ResourcePurgeDeadline {
            id: deleted[1].id,
            purge_at: at(3),
        },
    ])
    .await
    .unwrap();

    let due = |now, limit| {
        let repo = repo.clone();
        async move {
            repo.find_resources_due_for_purge(now, limit)
                .await
                .unwrap()
                .into_iter()
                .map(|resource| (resource.id, resource.schema, resource.purge_at))
                .collect::<Vec<_>>()
        }
    };

    assert_eq!(due(at(1), 10).await, []);
    assert_eq!(
        due(at(3), 10).await,
        [
            (deleted[0].id, TEST_KIND.clone(), at(2)),
            (deleted[1].id, OTHER_KIND.clone(), at(3)),
        ]
    );
    assert_eq!(
        due(at(5), 1).await,
        [(deleted[0].id, TEST_KIND.clone(), at(2))]
    );
    assert_eq!(due(at(5), 10).await.len(), 3);

    for (now, count) in [(at(1), 0), (at(2), 1), (at(3), 2), (at(5), 3)] {
        assert_eq!(
            repo.count_resources_due_for_purge(now).await.unwrap(),
            count,
            "now={now}"
        );
    }

    for (now, nearest) in [
        (at(1), Some(at(2))),
        (at(2), Some(at(3))),
        (at(3), Some(at(4))),
        (at(4), None),
    ] {
        assert_eq!(
            repo.find_nearest_purge_at(now).await.unwrap(),
            nearest,
            "now={now}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_purge_deadline_is_kept_apart_from_snapshot(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let at = |hour| Utc.with_ymd_and_hms(2026, 1, 1, hour, 0, 0).unwrap();

    let snapshot = create_test_resource(repo.as_ref(), &account_handle, "deleted").await;
    let deleted = delete_test_resource(repo.as_ref(), snapshot, at(0), at(1)).await;

    repo.set_purge_deadlines(&[
        ResourcePurgeDeadline {
            id: deleted.id,
            purge_at: at(2),
        },
        ResourcePurgeDeadline {
            id: ResourceID::new(uuid::Uuid::new_v4()),
            purge_at: at(2),
        },
    ])
    .await
    .unwrap();

    update_test_resource(repo.as_ref(), &deleted, |updated| {
        updated.headers.updated_at = at(3);
    })
    .await;

    let due = repo.find_resources_due_for_purge(at(5), 10).await.unwrap();
    assert_eq!(
        due.iter()
            .map(|resource| (resource.id, resource.purge_at))
            .collect::<Vec<_>>(),
        [(deleted.id, at(2))],
        "the update leaves the deadline, and a missing resource gets none"
    );

    repo.set_purge_deadlines(&[ResourcePurgeDeadline {
        id: deleted.id,
        purge_at: at(4),
    }])
    .await
    .unwrap();
    assert_eq!(
        repo.find_nearest_purge_at(at(2)).await.unwrap(),
        Some(at(4))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_purge_resources(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let labels = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();
    let owners = catalog
        .get_one::<dyn ResourceOwnerProjectionRepository>()
        .unwrap();
    let targets = catalog
        .get_one::<dyn ResourceTargetProjectionRepository>()
        .unwrap();
    let target = odf::DatasetID::new_seeded_ed25519(b"target");
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let at = |hour| Utc.with_ymd_and_hms(2026, 1, 1, hour, 0, 0).unwrap();

    let live = create_test_resource(repo.as_ref(), &account_handle, "live").await;
    let mut deleted = Vec::new();
    for name in ["due", "also-due", "not-yet-due"] {
        let snapshot = create_labelled_test_resource(
            repo.as_ref(),
            labels.as_ref(),
            &account_handle,
            name,
            ("team", "a"),
        )
        .await;
        owners
            .replace_owners(&snapshot.id, &[live.id])
            .await
            .unwrap();
        targets
            .replace_target(&snapshot.id, Some(&target))
            .await
            .unwrap();
        deleted.push(delete_test_resource(repo.as_ref(), snapshot, at(0), at(1)).await);
    }
    repo.set_purge_deadlines(&[
        ResourcePurgeDeadline {
            id: deleted[0].id,
            purge_at: at(2),
        },
        ResourcePurgeDeadline {
            id: deleted[1].id,
            purge_at: at(2),
        },
        ResourcePurgeDeadline {
            id: deleted[2].id,
            purge_at: at(4),
        },
    ])
    .await
    .unwrap();

    let mut claimed = repo
        .claim_resources_for_purge(
            &[
                deleted[0].id,
                deleted[1].id,
                deleted[2].id,
                live.id,
                ResourceID::new(uuid::Uuid::new_v4()),
            ],
            at(3),
        )
        .await
        .unwrap();
    claimed.sort();
    let mut expected = vec![deleted[0].id, deleted[1].id];
    expected.sort();
    assert_eq!(claimed, expected, "only resources past their deadline");
    assert_eq!(
        repo.claim_resources_for_purge(&expected, at(5))
            .await
            .unwrap(),
        [],
        "a claimed resource is not claimed again"
    );
    assert_eq!(repo.count_resources_due_for_purge(at(3)).await.unwrap(), 0);

    repo.purge_resources(&claimed).await.unwrap();

    for (resource, is_purged) in [
        (&deleted[0], true),
        (&deleted[1], true),
        (&deleted[2], false),
        (&live, false),
    ] {
        let query = ResourceRawEventQuery {
            schema: resource.schema.clone(),
            id: resource.id,
        };
        assert_eq!(
            repo.find_resource_snapshot(&query).await.unwrap().is_none(),
            is_purged,
            "{}",
            resource.headers.name
        );
    }
    for (resource, is_purged) in [(&deleted[0], true), (&deleted[2], false)] {
        assert_eq!(
            labels.find_entries(&resource.id).await.unwrap().is_empty(),
            is_purged,
            "labels of {}",
            resource.headers.name
        );
        assert_eq!(
            owners.find_owners(&resource.id).await.unwrap().is_empty(),
            is_purged,
            "owners of {}",
            resource.headers.name
        );
        assert_eq!(
            targets.find_target(&resource.id).await.unwrap().is_none(),
            is_purged,
            "target of {}",
            resource.headers.name
        );
    }

    assert_eq!(
        repo.find_nearest_purge_at(at(3)).await.unwrap(),
        Some(at(4))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_purging_an_owner_keeps_owner_rows_of_owned_resources(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let owners = catalog
        .get_one::<dyn ResourceOwnerProjectionRepository>()
        .unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let at = |hour| Utc.with_ymd_and_hms(2026, 1, 1, hour, 0, 0).unwrap();

    let owner = create_test_resource(repo.as_ref(), &account_handle, "owner").await;
    let owner_handle = ResourceHandle {
        id: owner.id,
        ..make_owner_handle(&account_handle, "owner")
    };
    let owned = create_owned_resource(
        catalog,
        &account_handle,
        &TEST_KIND,
        "owned",
        &[&owner_handle],
        Utc::now(),
        OwnedResourceDeletion::None,
    )
    .await;

    let owner = delete_test_resource(repo.as_ref(), owner, at(0), at(1)).await;
    repo.set_purge_deadlines(&[ResourcePurgeDeadline {
        id: owner.id,
        purge_at: at(2),
    }])
    .await
    .unwrap();
    let claimed = repo
        .claim_resources_for_purge(&[owner.id], at(3))
        .await
        .unwrap();
    assert_eq!(claimed, [owner.id]);
    repo.purge_resources(&claimed).await.unwrap();

    assert_eq!(owners.find_owners(&owned.id).await.unwrap(), [owner.id]);
    let reads = run_listing_reads(
        repo.as_ref(),
        &account_handle.did,
        &ResourceScope::any_type(),
        ResourceVisibility::Active,
        &owned_by(owner.id),
        PaginationOpts::from_max_results(10),
    )
    .await;
    assert_eq!(reads.searched_ids(), [owned.id]);
    assert_eq!(reads.listed_ids(), [owned.id]);
    assert_eq!(reads.count, 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn create_test_resource(
    repo: &dyn ResourceRepository,
    account_handle: &odf::ResourceOwnerHandle,
    name: &str,
) -> ResourceSnapshot {
    create_test_resource_of(repo, account_handle, &TEST_KIND, name).await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn create_test_resource_of(
    repo: &dyn ResourceRepository,
    account_handle: &odf::ResourceOwnerHandle,
    schema: &TypeUri,
    name: &str,
) -> ResourceSnapshot {
    let mut snapshot = make_test_snapshot(account_handle, schema, name);
    snapshot.id = repo.new_resource_id().await.unwrap();
    snapshot.status = Some(new_pending_resource_status());
    snapshot.last_event_id = Some(EventID::new(1));
    repo.create_resource(&snapshot).await.unwrap();
    snapshot
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn create_labelled_test_resource(
    repo: &dyn ResourceRepository,
    projection_repo: &dyn ResourceLabelProjectionRepository,
    account_handle: &odf::ResourceOwnerHandle,
    name: &str,
    (label_key, label_value): (&str, &str),
) -> ResourceSnapshot {
    let mut snapshot = make_test_snapshot(account_handle, &TEST_KIND, name);
    snapshot.id = repo.new_resource_id().await.unwrap();
    snapshot.headers.id = snapshot.id;
    snapshot.status = Some(new_pending_resource_status());
    snapshot.last_event_id = Some(EventID::new(1));
    snapshot.headers.labels.entries.insert(
        label_key.parse().unwrap(),
        serde_json::json!(label_value).into(),
    );
    repo.create_resource(&snapshot).await.unwrap();
    projection_repo
        .replace_entries(
            &snapshot.id,
            &[(label_key.to_string(), label_value.to_string())],
        )
        .await
        .unwrap();
    snapshot
}

/// Writes `snapshot` as it is once its deletion was requested.
async fn request_test_resource_deletion(
    repo: &dyn ResourceRepository,
    snapshot: ResourceSnapshot,
    requested_at: DateTime<Utc>,
) -> ResourceSnapshot {
    update_test_resource(repo, &snapshot, |deleting| {
        deleting.headers.deletion_requested_at = Some(requested_at);
        deleting.headers.updated_at = requested_at;
        deleting.status = Some(status_with_phase(ResourcePhase::Deleting));
    })
    .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A resource as apply creates it: its first generation, not reconciled yet
async fn create_pending_test_resource(
    repo: &dyn ResourceRepository,
    account_handle: &odf::ResourceOwnerHandle,
    name: &str,
) -> ResourceSnapshot {
    let mut snapshot = make_test_snapshot(account_handle, &TEST_KIND, name);
    snapshot.id = repo.new_resource_id().await.unwrap();
    snapshot.headers.generation = 1;
    snapshot.status = Some(new_pending_resource_status());
    snapshot.last_event_id = Some(EventID::new(1));
    repo.create_resource(&snapshot).await.unwrap();
    snapshot
}

/// Writes `snapshot` as it is once its current generation was reconciled.
async fn mark_test_resource_reconciled(
    repo: &dyn ResourceRepository,
    snapshot: ResourceSnapshot,
) -> ResourceSnapshot {
    let mut reconciled = snapshot.clone();
    let mut status = status_with_phase(ResourcePhase::Ready);
    status.reconciled_generation = Some(snapshot.headers.generation);
    reconciled.status = Some(status);
    reconciled.last_event_id = Some(EventID::new(
        snapshot.last_event_id.unwrap().into_inner() + 1,
    ));
    repo.update_resource(&reconciled, snapshot.last_event_id)
        .await
        .unwrap();
    reconciled
}

/// Writes `snapshot` with its next generation, as an apply of a changed spec
/// does, keeping the status of the earlier one.
async fn bump_test_resource_generation(repo: &dyn ResourceRepository, snapshot: &ResourceSnapshot) {
    let mut updated = snapshot.clone();
    updated.headers.generation += 1;
    updated.last_event_id = Some(EventID::new(
        snapshot.last_event_id.unwrap().into_inner() + 1,
    ));
    repo.update_resource(&updated, snapshot.last_event_id)
        .await
        .unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Writes `snapshot` as it is once its deletion was requested, then completed.
async fn delete_test_resource(
    repo: &dyn ResourceRepository,
    snapshot: ResourceSnapshot,
    requested_at: DateTime<Utc>,
    deleted_at: DateTime<Utc>,
) -> ResourceSnapshot {
    let deleting = request_test_resource_deletion(repo, snapshot, requested_at).await;

    update_test_resource(repo, &deleting, |deleted| {
        deleted.headers.deleted_at = Some(deleted_at);
        deleted.status = Some(status_with_phase(ResourcePhase::Deleted));
    })
    .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Writes `snapshot` with `change` applied, as the event after its last one.
async fn update_test_resource(
    repo: &dyn ResourceRepository,
    snapshot: &ResourceSnapshot,
    change: impl FnOnce(&mut ResourceSnapshot),
) -> ResourceSnapshot {
    let mut updated = snapshot.clone();
    change(&mut updated);
    updated.last_event_id = Some(EventID::new(
        snapshot.last_event_id.unwrap().into_inner() + 1,
    ));
    repo.update_resource(&updated, snapshot.last_event_id)
        .await
        .unwrap();
    updated
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reads `snapshot` back through every read that returns snapshots, each result
/// labelled by its read. The listing runs over `scope` with `visibility`.
async fn read_test_snapshot_every_way(
    repo: &dyn ResourceRepository,
    snapshot: &ResourceSnapshot,
    scope: &ResourceScope,
    visibility: ResourceVisibility,
) -> [(&'static str, Vec<ResourceSnapshot>); 5] {
    let account_id = &snapshot.headers.account.did;
    let ids = [snapshot.id];

    [
        (
            "by schema and id",
            repo.find_resource_snapshot(&ResourceRawEventQuery {
                schema: snapshot.schema.clone(),
                id: snapshot.id,
            })
            .await
            .unwrap()
            .into_iter()
            .collect(),
        ),
        (
            "by id",
            repo.find_resource_snapshot_by_id(&snapshot.id)
                .await
                .unwrap()
                .into_iter()
                .collect(),
        ),
        (
            "by schema and ids",
            repo.find_resource_snapshots_by_schema_and_ids(&snapshot.schema, &ids)
                .await
                .unwrap(),
        ),
        (
            "by ids",
            repo.find_resource_snapshots_by_ids(account_id, &ids)
                .await
                .unwrap(),
        ),
        (
            "listed",
            repo.list_resource_snapshots(
                account_id,
                scope,
                visibility,
                &ResourceSearchFilter::default(),
                PaginationOpts::from_max_results(10),
            )
            .try_collect()
            .await
            .unwrap(),
        ),
    ]
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// One query's results through each read that runs it
struct ListingReads {
    searched: Vec<ResourceHandleRow>,
    count: usize,
    listed: Vec<ResourceSnapshot>,
}

impl ListingReads {
    fn searched_ids(&self) -> Vec<ResourceID> {
        self.searched
            .iter()
            .map(|row| ResourceID::new(row.id))
            .collect()
    }

    fn listed_ids(&self) -> Vec<ResourceID> {
        self.listed.iter().map(|snapshot| snapshot.id).collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs one query through `search_resource_handles`,
/// `count_search_resource_handles` and `list_resource_snapshots`
async fn run_listing_reads(
    repo: &dyn ResourceRepository,
    account_id: &odf::AccountID,
    scope: &ResourceScope,
    visibility: ResourceVisibility,
    filter: &ResourceSearchFilter,
    pagination: PaginationOpts,
) -> ListingReads {
    ListingReads {
        searched: repo
            .search_resource_handles(account_id, scope, visibility, filter, pagination)
            .await
            .unwrap(),
        count: repo
            .count_search_resource_handles(account_id, scope, visibility, filter)
            .await
            .unwrap(),
        listed: repo
            .list_resource_snapshots(account_id, scope, visibility, filter, pagination)
            .try_collect()
            .await
            .unwrap(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn make_test_account(handle: &odf::ResourceOwnerHandle) -> Account {
    let name = handle.name.as_str();
    Account {
        id: handle.did.clone(),
        resource_id: handle.id,
        account_name: handle.name.clone(),
        email: email_utils::Email::parse(&format!("{name}@example.com")).unwrap(),
        display_name: name.to_string(),
        account_type: AccountType::User,
        avatar_url: None,
        registered_at: Utc::now(),
        provider: "unit-test-provider".to_string(),
        provider_identity_key: name.to_string(),
    }
}

/// Pins the JOIN-on-read design's key correctness property: because the
/// owning account's name is never denormalized into the `resources`
/// row/snapshot, an account rename is reflected **immediately** on the next
/// read — no stale name, no backfill required. This is the reason a JOIN
/// (or, for the inmem backend, a live account-repo lookup) was chosen over
/// copying the name at write time.
pub async fn test_account_rename_reflected_immediately_in_headers(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();

    let original_handle = odf::ResourceOwnerHandle::new_user_seeded("rename-me");
    let original_account = make_test_account(&original_handle);
    account_repo.save_account(&original_account).await.unwrap();

    let mut snapshot = make_test_snapshot(&original_handle, &TEST_KIND, "owned-resource");
    snapshot.id = repo.new_resource_id().await.unwrap();
    snapshot.headers.owner_references = Some(vec![make_owner_handle(&original_handle, "owner")]);
    let id = snapshot.id;
    repo.create_resource(&snapshot).await.unwrap();

    let before_rename = repo
        .find_resource_snapshot_by_id(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before_rename.headers.account.did, original_account.id);
    assert_eq!(before_rename.headers.account.name, original_handle.name);

    let new_name = odf::AccountName::new_unchecked("renamed");
    let renamed_account = Account {
        account_name: new_name.clone(),
        ..original_account
    };
    account_repo.update_account(&renamed_account).await.unwrap();

    let after_rename = repo
        .find_resource_snapshot_by_id(&id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_rename.headers.account.did, original_handle.did);
    assert_eq!(
        after_rename.headers.account.name, new_name,
        "account rename must be reflected immediately on re-read, without any resource-side update"
    );

    for owner in after_rename.headers.owner_references.iter().flatten() {
        assert_eq!(owner.account, after_rename.headers.account);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `resources.account_id` has no FK-cascade tie to the `accounts` table
/// (different bounded context; cleanup of a deleted account's resources is
/// async, via outbox handlers), so a resource can transiently reference an
/// account that no longer exists. Reads must not fail in that window — they
/// fall back to a sentinel account name instead of erroring or panicking.
pub async fn test_deleted_account_falls_back_to_sentinel_name(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    // Deliberately do NOT seed an `accounts` row for this id — simulates the
    // account having been deleted (or never synced) while its resources
    // still exist.
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("no-such-account");

    let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "orphaned-resource");
    snapshot.id = repo.new_resource_id().await.unwrap();
    let id = snapshot.id;
    repo.create_resource(&snapshot).await.unwrap();

    let found = repo
        .find_resource_snapshot_by_id(&id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(found.headers.account.did, account_handle.did);
    assert_eq!(
        found.headers.account.name,
        deleted_account_name_sentinel(),
        "reads for a resource whose account is gone must fall back to the sentinel name, not fail"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Seeds one labelled resource with an explicit `created_at`, so ordering
/// assertions do not depend on wall-clock spacing between inserts.
async fn seed_labelled_resource_created_at(
    repo: &dyn ResourceRepository,
    projection_repo: &dyn ResourceLabelProjectionRepository,
    account_handle: &odf::ResourceOwnerHandle,
    schema: &TypeUri,
    name: &str,
    created_at: DateTime<Utc>,
    labels: &[(&str, &str)],
) -> ResourceID {
    let mut snapshot = make_test_snapshot(account_handle, schema, name);
    snapshot.id = repo.new_resource_id().await.unwrap();
    snapshot.headers.id = snapshot.id;
    snapshot.headers.created_at = created_at;
    snapshot.headers.updated_at = created_at;
    snapshot.headers.labels.entries = labels
        .iter()
        .map(|(k, v)| ((*k).parse().unwrap(), serde_json::json!(v).into()))
        .collect();

    repo.create_resource(&snapshot).await.unwrap();

    let entries = labels
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect::<Vec<_>>();
    projection_repo
        .replace_entries(&snapshot.id, &entries)
        .await
        .unwrap();

    snapshot.id
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_unsettled_resource_ids_selects_by_lifecycle(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let pending = create_pending_test_resource(repo.as_ref(), &account_handle, "pending").await;

    let reconciled =
        create_pending_test_resource(repo.as_ref(), &account_handle, "reconciled").await;
    mark_test_resource_reconciled(repo.as_ref(), reconciled).await;

    let updated = create_pending_test_resource(repo.as_ref(), &account_handle, "updated").await;
    let updated = mark_test_resource_reconciled(repo.as_ref(), updated).await;
    bump_test_resource_generation(repo.as_ref(), &updated).await;

    let deleting = create_pending_test_resource(repo.as_ref(), &account_handle, "deleting").await;
    let deleting = request_test_resource_deletion(repo.as_ref(), deleting, Utc::now()).await;

    let deleted = create_pending_test_resource(repo.as_ref(), &account_handle, "deleted").await;
    let deleted = request_test_resource_deletion(repo.as_ref(), deleted, Utc::now()).await;
    let mut completed = deleted.clone();
    completed.headers.deleted_at = Some(Utc::now());
    completed.last_event_id = Some(EventID::new(
        deleted.last_event_id.unwrap().into_inner() + 1,
    ));
    repo.update_resource(&completed, deleted.last_event_id)
        .await
        .unwrap();

    let mut other_kind = make_test_snapshot(&account_handle, &OTHER_KIND, "other-kind");
    other_kind.id = repo.new_resource_id().await.unwrap();
    other_kind.headers.generation = 1;
    other_kind.status = Some(new_pending_resource_status());
    repo.create_resource(&other_kind).await.unwrap();

    let ids = repo
        .find_unsettled_resource_ids(&TEST_KIND, None, 10)
        .await
        .unwrap();

    let mut expected = vec![pending.id, updated.id, deleting.id];
    expected.sort();
    assert_eq!(ids, expected);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_unsettled_resource_ids_pages_in_id_order(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    let mut all = Vec::new();
    for name in ["res-a", "res-b", "res-c"] {
        all.push(
            create_pending_test_resource(repo.as_ref(), &account_handle, name)
                .await
                .id,
        );
    }
    all.sort();

    let first_page = repo
        .find_unsettled_resource_ids(&TEST_KIND, None, 2)
        .await
        .unwrap();
    let second_page = repo
        .find_unsettled_resource_ids(&TEST_KIND, first_page.last(), 2)
        .await
        .unwrap();

    assert_eq!(first_page, all[..2]);
    assert_eq!(second_page, all[2..]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_resource_ids_by_schema_and_label_returns_nothing_initially(
    catalog: &Catalog,
) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();

    let ids = repo
        .find_resource_ids_by_schema_and_label(
            &odf::ResourceOwnerHandle::new_user_seeded("test-account").did,
            &TEST_KIND,
            "environment",
            "prod",
        )
        .await
        .unwrap();

    assert_eq!(ids, []);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Ordering is by `created_at`, ascending — the property that replaces an
/// explicit ordering column. Seeded out of chronological order so a backend
/// that returns insertion order fails.
pub async fn test_find_resource_ids_by_schema_and_label_orders_by_created_at(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let base = Utc::now() - chrono::Duration::days(3);

    let middle = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_handle,
        &TEST_KIND,
        "middle",
        base + chrono::Duration::hours(2),
        &[("environment", "prod")],
    )
    .await;
    let oldest = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_handle,
        &TEST_KIND,
        "oldest",
        base,
        &[("environment", "prod")],
    )
    .await;
    let newest = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_handle,
        &TEST_KIND,
        "newest",
        base + chrono::Duration::hours(4),
        &[("environment", "prod")],
    )
    .await;

    let ids = repo
        .find_resource_ids_by_schema_and_label(
            &account_handle.did,
            &TEST_KIND,
            "environment",
            "prod",
        )
        .await
        .unwrap();

    assert_eq!(
        ids,
        vec![oldest, middle, newest],
        "expected oldest-first ordering by created_at"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The label pair must match on both halves, and the schema must match too:
/// an identical label on another type is a different association entirely.
pub async fn test_find_resource_ids_by_schema_and_label_discriminates_schema_and_value(
    catalog: &Catalog,
) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let now = Utc::now();

    let wanted = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_handle,
        &KIND_A,
        "wanted",
        now,
        &[("environment", "prod")],
    )
    .await;
    // Same label, different schema.
    seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_handle,
        &KIND_B,
        "other-schema",
        now,
        &[("environment", "prod")],
    )
    .await;
    // Same schema and key, different value.
    seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_handle,
        &KIND_A,
        "other-value",
        now,
        &[("environment", "staging")],
    )
    .await;
    // Same schema and value, different key.
    seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_handle,
        &KIND_A,
        "other-key",
        now,
        &[("team", "prod")],
    )
    .await;

    let ids = repo
        .find_resource_ids_by_schema_and_label(&account_handle.did, &KIND_A, "environment", "prod")
        .await
        .unwrap();

    assert_eq!(ids, vec![wanted]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The account filter is a security boundary: label values are unvalidated
/// caller data, so without it one account's resource would be picked up by
/// another account's lookup purely by carrying the same label value.
pub async fn test_find_resource_ids_by_schema_and_label_excludes_other_accounts(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let now = Utc::now();

    let first = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &odf::ResourceOwnerHandle::new_user_seeded("account-one"),
        &TEST_KIND,
        "owned-by-one",
        now,
        &[("environment", "prod")],
    )
    .await;
    let second = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &odf::ResourceOwnerHandle::new_user_seeded("account-two"),
        &TEST_KIND,
        "owned-by-two",
        now + chrono::Duration::hours(1),
        &[("environment", "prod")],
    )
    .await;

    let ids = repo
        .find_resource_ids_by_schema_and_label(
            &odf::ResourceOwnerHandle::new_user_seeded("account-one").did,
            &TEST_KIND,
            "environment",
            "prod",
        )
        .await
        .unwrap();

    assert_eq!(
        ids,
        vec![first],
        "only the querying account's resource may match; `second` carries the same label but \
         belongs to another account"
    );

    // And the other account sees only its own, so this is a filter rather than
    // a blanket restriction to one privileged account.
    let ids = repo
        .find_resource_ids_by_schema_and_label(
            &odf::ResourceOwnerHandle::new_user_seeded("account-two").did,
            &TEST_KIND,
            "environment",
            "prod",
        )
        .await
        .unwrap();

    assert_eq!(ids, vec![second]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_resource_ids_by_schema_and_label_any_account_spans_accounts(
    catalog: &Catalog,
) {
    // The defining property of the account-free variant: it reaches across
    // accounts, in global `created_at` order rather than grouped by owner.
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let now = Utc::now();

    let first = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &odf::ResourceOwnerHandle::new_user_seeded("account-one"),
        &TEST_KIND,
        "owned-by-one",
        now,
        &[("environment", "prod")],
    )
    .await;
    let second = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &odf::ResourceOwnerHandle::new_user_seeded("account-two"),
        &TEST_KIND,
        "owned-by-two",
        now + chrono::Duration::hours(1),
        &[("environment", "prod")],
    )
    .await;

    let ids = repo
        .find_resource_ids_by_schema_and_label_any_account(&TEST_KIND, "environment", "prod")
        .await
        .unwrap();

    assert_eq!(
        ids,
        vec![first, second],
        "both accounts' resources must match, ordered by `created_at` across the account boundary"
    );

    // The scoped variant must be unaffected by the new one's existence.
    let scoped = repo
        .find_resource_ids_by_schema_and_label(
            &odf::ResourceOwnerHandle::new_user_seeded("account-one").did,
            &TEST_KIND,
            "environment",
            "prod",
        )
        .await
        .unwrap();

    assert_eq!(
        scoped,
        vec![first],
        "the account-scoped variant must still see only its own account"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_resource_ids_by_schema_and_label_any_account_discriminates(
    catalog: &Catalog,
) {
    // Reaching across accounts must not weaken the other three filters the
    // scoped variant enforces: liveness, schema, and the exact label pair.
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let projection_repo = catalog
        .get_one::<dyn ResourceLabelProjectionRepository>()
        .unwrap();

    let account_one = odf::ResourceOwnerHandle::new_user_seeded("account-one");
    let account_two = odf::ResourceOwnerHandle::new_user_seeded("account-two");
    let now = Utc::now();

    let wanted = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_one,
        &TEST_KIND,
        "wanted",
        now,
        &[("environment", "prod")],
    )
    .await;

    // Wrong label value
    seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_two,
        &TEST_KIND,
        "wrong-value",
        now + chrono::Duration::hours(1),
        &[("environment", "staging")],
    )
    .await;

    // Wrong label key
    seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_two,
        &TEST_KIND,
        "wrong-key",
        now + chrono::Duration::hours(2),
        &[("team", "prod")],
    )
    .await;

    // Right label, but soft-deleted
    let doomed = seed_labelled_resource_created_at(
        repo.as_ref(),
        projection_repo.as_ref(),
        &account_two,
        &TEST_KIND,
        "doomed",
        now + chrono::Duration::hours(3),
        &[("environment", "prod")],
    )
    .await;

    let mut snapshot = repo
        .find_resource_snapshot_by_id(&doomed)
        .await
        .unwrap()
        .unwrap();
    snapshot.headers.deletion_requested_at = Some(Utc::now());
    snapshot.headers.deleted_at = Some(Utc::now());
    repo.update_resource(&snapshot, snapshot.last_event_id)
        .await
        .unwrap();

    let ids = repo
        .find_resource_ids_by_schema_and_label_any_account(&TEST_KIND, "environment", "prod")
        .await
        .unwrap();

    assert_eq!(
        ids,
        vec![wanted],
        "spanning accounts must not relax the liveness or label-pair filters"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_rolled_back_create_leaves_no_resource(catalog: &Catalog) {
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "rolled-back");
    let id = snapshot.id;

    in_rolled_back_transaction(catalog, |catalog| async move {
        let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
        repo.create_resource(&snapshot).await.unwrap();
    })
    .await;

    let (found, found_id) = in_committed_transaction(catalog, |catalog| async move {
        let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
        let found = repo.find_resource_snapshot_by_id(&id).await.unwrap();
        let found_id = repo
            .find_resource_id_by_name(
                &account_handle.did,
                &TEST_KIND,
                &"rolled-back".parse().unwrap(),
            )
            .await
            .unwrap();
        (found, found_id)
    })
    .await;
    assert_eq!(found, None);
    assert_eq!(found_id, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_update_resource_in_concurrent_transactions(catalog: &Catalog) {
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "racing-resource");
    in_committed_transaction(catalog, {
        let snapshot = snapshot.clone();
        |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            repo.create_resource(&snapshot).await.unwrap();
        }
    })
    .await;

    // Both transactions update the snapshot expecting its current last event
    let expected_last_event_id = snapshot.last_event_id;
    let first_update = ResourceSnapshot {
        last_event_id: Some(EventID::new(1)),
        ..snapshot.clone()
    };
    let second_update = ResourceSnapshot {
        last_event_id: Some(EventID::new(2)),
        ..snapshot
    };

    let outcome = race_transactions(
        catalog,
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            repo.update_resource(&first_update, expected_last_event_id)
                .await
                .unwrap();
        },
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            repo.update_resource(&second_update, expected_last_event_id)
                .await
        },
    )
    .await;

    assert_matches!(
        outcome,
        RacingTransactionOutcome::FailedAtWrite(UpdateResourceError::ConcurrentModification(_))
            | RacingTransactionOutcome::FailedAtCommit(_)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_create_same_name_in_concurrent_transactions(catalog: &Catalog) {
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let first = make_test_snapshot(&account_handle, &TEST_KIND, "contested");
    let second = make_test_snapshot(&account_handle, &TEST_KIND, "contested");
    let first_id = first.id;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            repo.create_resource(&first).await.unwrap();
        },
        {
            let account_handle = account_handle.clone();
            move |catalog| async move {
                let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
                let result = repo.create_resource(&second).await;
                if result.is_err() {
                    // Where the write fails, the transaction sees the winner
                    let found_id = repo
                        .find_resource_id_by_name(
                            &account_handle.did,
                            &TEST_KIND,
                            &second.headers.name,
                        )
                        .await
                        .unwrap();
                    assert_eq!(found_id, Some(first_id));
                }
                result
            }
        },
    )
    .await;

    assert_matches!(
        outcome,
        RacingTransactionOutcome::FailedAtWrite(CreateResourceError::Duplicate(_))
            | RacingTransactionOutcome::FailedAtCommit(_)
    );
    let committed_id = in_committed_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn ResourceRepository>()
            .unwrap()
            .find_resource_id_by_name(
                &account_handle.did,
                &TEST_KIND,
                &"contested".parse().unwrap(),
            )
            .await
            .unwrap()
    })
    .await;
    assert_eq!(committed_id, Some(first_id));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_create_name_freed_by_concurrent_deletion_request(catalog: &Catalog) {
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let holder = make_test_snapshot(&account_handle, &TEST_KIND, "contested");
    let successor = make_test_snapshot(&account_handle, &TEST_KIND, "contested");
    let (holder_id, successor_id) = (holder.id, successor.id);

    in_committed_transaction(catalog, |catalog| async move {
        let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
        repo.create_resource(&holder).await.unwrap();
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            let mut snapshot = repo
                .find_resource_snapshot_by_id(&holder_id)
                .await
                .unwrap()
                .unwrap();
            snapshot.headers.deletion_requested_at = Some(Utc::now());
            repo.update_resource(&snapshot, snapshot.last_event_id)
                .await
                .unwrap();
        },
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            repo.create_resource(&successor).await
        },
    )
    .await;

    assert_matches!(outcome, RacingTransactionOutcome::Committed);
    let committed_id = in_committed_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn ResourceRepository>()
            .unwrap()
            .find_resource_id_by_name(
                &account_handle.did,
                &TEST_KIND,
                &"contested".parse().unwrap(),
            )
            .await
            .unwrap()
    })
    .await;
    assert_eq!(committed_id, Some(successor_id));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_create_name_twice_while_concurrent_deletion_request_frees_it(catalog: &Catalog) {
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let holder = make_test_snapshot(&account_handle, &TEST_KIND, "contested");
    let first_successor = make_test_snapshot(&account_handle, &TEST_KIND, "contested");
    let second_successor = make_test_snapshot(&account_handle, &TEST_KIND, "contested");
    let (holder_id, second_successor_id) = (holder.id, second_successor.id);

    in_committed_transaction(catalog, |catalog| async move {
        let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
        repo.create_resource(&holder).await.unwrap();
    })
    .await;

    let outcome = race_transactions(
        catalog,
        |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            let mut snapshot = repo
                .find_resource_snapshot_by_id(&holder_id)
                .await
                .unwrap()
                .unwrap();
            snapshot.headers.deletion_requested_at = Some(Utc::now());
            repo.update_resource(&snapshot, snapshot.last_event_id)
                .await
                .unwrap();
        },
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            repo.create_resource(&first_successor).await.unwrap();
            repo.create_resource(&second_successor).await
        },
    )
    .await;

    assert_matches!(
        outcome,
        RacingTransactionOutcome::FailedAtWrite(CreateResourceError::Duplicate(_))
    );
    let second_successor_found = in_committed_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn ResourceRepository>()
            .unwrap()
            .find_resource_snapshot_by_id(&second_successor_id)
            .await
            .unwrap()
    })
    .await;
    assert_eq!(second_successor_found, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Wired for Postgres only: the in-memory manager fails the second commit
/// instead.
pub async fn test_second_of_concurrent_purgers_claims_nothing(catalog: &Catalog) {
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let now = Utc::now();
    let snapshots =
        ["first", "second"].map(|name| make_test_snapshot(&account_handle, &TEST_KIND, name));
    let mut due_ids = snapshots
        .iter()
        .map(|snapshot| snapshot.id)
        .collect::<Vec<_>>();
    due_ids.sort();

    in_committed_transaction(catalog, |catalog| async move {
        let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
        for snapshot in &snapshots {
            repo.create_resource(snapshot).await.unwrap();
        }
        let deadlines = snapshots
            .iter()
            .map(|snapshot| ResourcePurgeDeadline {
                id: snapshot.id,
                purge_at: now - TimeDelta::hours(1),
            })
            .collect::<Vec<_>>();
        repo.set_purge_deadlines(&deadlines).await.unwrap();
    })
    .await;

    let second_due_ids = due_ids.clone();
    let outcome = race_transactions(
        catalog,
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            let mut claimed = repo.claim_resources_for_purge(&due_ids, now).await.unwrap();
            claimed.sort();
            assert_eq!(claimed, due_ids);
        },
        move |catalog| async move {
            let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
            let claimed = repo
                .claim_resources_for_purge(&second_due_ids, now)
                .await
                .unwrap();
            assert_eq!(claimed, [], "the deadline the first purger cleared");
            Ok::<(), InternalError>(())
        },
    )
    .await;

    assert_matches!(outcome, RacingTransactionOutcome::Committed);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn make_owner_handle(account_handle: &odf::ResourceOwnerHandle, name: &str) -> ResourceHandle {
    ResourceHandle {
        account: account_handle.clone(),
        r#type: TEST_KIND.clone(),
        id: ResourceID::new(uuid::Uuid::new_v4()),
        did: None,
        name: name.parse().unwrap(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_owner_references_round_trip(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    catalog
        .get_one::<dyn AccountRepository>()
        .unwrap()
        .save_account(&make_test_account(&account_handle))
        .await
        .unwrap();

    let mut snapshot = make_test_snapshot(&account_handle, &TEST_KIND, "owned");
    snapshot.headers.owner_references = Some(vec![
        make_owner_handle(&account_handle, "first"),
        make_owner_handle(&account_handle, "second"),
    ]);
    repo.create_resource(&snapshot).await.unwrap();
    assert_owner_references(repo.as_ref(), &snapshot).await;

    snapshot.headers.owner_references = None;
    repo.update_resource(&snapshot, None).await.unwrap();
    assert_owner_references(repo.as_ref(), &snapshot).await;

    snapshot.headers.owner_references = Some(vec![make_owner_handle(&account_handle, "third")]);
    repo.update_resource(&snapshot, None).await.unwrap();
    assert_owner_references(repo.as_ref(), &snapshot).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checks every read that returns snapshots
async fn assert_owner_references(repo: &dyn ResourceRepository, expected: &ResourceSnapshot) {
    for (read, found) in read_test_snapshot_every_way(
        repo,
        expected,
        &ResourceScope::default(),
        ResourceVisibility::Active,
    )
    .await
    {
        let found = found
            .into_iter()
            .map(|snapshot| snapshot.headers.owner_references)
            .collect::<Vec<_>>();
        assert_eq!(
            found,
            vec![expected.headers.owner_references.clone()],
            "{read}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_search_by_owner(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let account = odf::ResourceOwnerHandle::new_user_seeded("test-account");
    let other_account = odf::ResourceOwnerHandle::new_user_seeded("other-account");
    let at = |hour| Utc.with_ymd_and_hms(2026, 1, 1, hour, 0, 0).unwrap();

    let first = make_owner_handle(&account, "first");
    let second = make_owner_handle(&account, "second");

    // Deletion runs opposite to the last update, so that the order of
    // resources being deleted shows which of the two the listing sorts by
    use OwnedResourceDeletion as D;
    for (account, schema, name, owners, updated_at, deletion) in [
        (
            &account,
            &*TEST_KIND,
            "of-first",
            vec![&first],
            at(1),
            D::None,
        ),
        (
            &account,
            &*OTHER_KIND,
            "of-both",
            vec![&first, &second],
            at(3),
            D::None,
        ),
        (
            &account,
            &*TEST_KIND,
            "of-second",
            vec![&second],
            at(2),
            D::None,
        ),
        (&account, &*TEST_KIND, "of-none", vec![], at(4), D::None),
        (
            &account,
            &*TEST_KIND,
            "deleting-of-first",
            vec![&first],
            at(2),
            D::Requested(at(8)),
        ),
        (
            &account,
            &*TEST_KIND,
            "deleted-of-first",
            vec![&first],
            at(5),
            D::Completed(at(7)),
        ),
        (
            &other_account,
            &*TEST_KIND,
            "of-other-account",
            vec![&first],
            at(1),
            D::None,
        ),
    ] {
        create_owned_resource(
            catalog, account, schema, name, &owners, updated_at, deletion,
        )
        .await;
    }

    // In the order of `list_resource_snapshots`: by last update, newest first.
    // Only when deleted resources are visible do the ones whose deletion was
    // requested follow the live ones, by deletion time
    use ResourceVisibility as V;
    let any_type = ResourceScope::any_type();
    let one_type = ResourceScope::one_type(TEST_KIND.clone(), None);
    let unknown = ResourceID::new(uuid::Uuid::new_v4());
    for (owner_id, scope, visibility, expected) in [
        (first.id, &any_type, V::Active, vec!["of-both", "of-first"]),
        (first.id, &one_type, V::Active, vec!["of-first"]),
        (
            first.id,
            &one_type,
            V::IncludeDeleting,
            vec!["deleting-of-first", "of-first"],
        ),
        (
            first.id,
            &one_type,
            V::IncludeDeleted,
            vec!["of-first", "deleting-of-first", "deleted-of-first"],
        ),
        (
            first.id,
            &any_type,
            V::DeletedOnly,
            vec!["deleting-of-first", "deleted-of-first"],
        ),
        (
            second.id,
            &any_type,
            V::Active,
            vec!["of-both", "of-second"],
        ),
        (unknown, &any_type, V::IncludeDeleted, vec![]),
    ] {
        let reads = run_listing_reads(
            repo.as_ref(),
            &account.did,
            scope,
            visibility,
            &owned_by(owner_id),
            PaginationOpts::from_max_results(10),
        )
        .await;

        let searched = reads
            .searched
            .into_iter()
            .map(|row| row.name)
            .collect::<Vec<_>>();
        assert_eq!(searched, expected, "{visibility:?}");

        let listed = reads
            .listed
            .into_iter()
            .map(|snapshot| snapshot.headers.name.to_string())
            .collect::<Vec<_>>();
        assert_eq!(listed, expected, "{visibility:?}");

        assert_eq!(reads.count, expected.len(), "{visibility:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_search_by_target(catalog: &Catalog) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let targets = catalog
        .get_one::<dyn ResourceTargetProjectionRepository>()
        .unwrap();
    let account = odf::ResourceOwnerHandle::new_test("test-account");
    let other_account = odf::ResourceOwnerHandle::new_test("other-account");
    let owner = make_owner_handle(&account, "owner");
    let first = odf::DatasetID::new_seeded_ed25519(b"first");
    let second = odf::DatasetID::new_seeded_ed25519(b"second");
    let unknown = odf::DatasetID::new_seeded_ed25519(b"unknown");
    let at = |hour| Utc.with_ymd_and_hms(2026, 1, 1, hour, 0, 0).unwrap();

    use OwnedResourceDeletion as D;
    for (account, name, target, owners, updated_at, deletion) in [
        (
            &account,
            "first-old",
            Some(&first),
            vec![&owner],
            at(1),
            D::None,
        ),
        (&account, "first-new", Some(&first), vec![], at(3), D::None),
        (
            &account,
            "second",
            Some(&second),
            vec![&owner],
            at(2),
            D::None,
        ),
        (&account, "untargeted", None, vec![&owner], at(4), D::None),
        (
            &account,
            "first-deleted",
            Some(&first),
            vec![],
            at(5),
            D::Completed(at(6)),
        ),
        (
            &other_account,
            "first-elsewhere",
            Some(&first),
            vec![],
            at(1),
            D::None,
        ),
    ] {
        let snapshot = create_owned_resource(
            catalog, account, &TEST_KIND, name, &owners, updated_at, deletion,
        )
        .await;
        targets.replace_target(&snapshot.id, target).await.unwrap();
    }

    use ResourceVisibility as V;
    let page = |offset, limit| PaginationOpts { offset, limit };
    for (targets, owner_id, visibility, page, total, expected) in [
        (
            vec![&first],
            None,
            V::Active,
            page(0, 10),
            2,
            vec!["first-new", "first-old"],
        ),
        (
            vec![&first],
            None,
            V::Active,
            page(1, 1),
            2,
            vec!["first-old"],
        ),
        (
            vec![&first],
            None,
            V::IncludeDeleted,
            page(0, 10),
            3,
            vec!["first-new", "first-old", "first-deleted"],
        ),
        (
            vec![&first],
            None,
            V::DeletedOnly,
            page(0, 10),
            1,
            vec!["first-deleted"],
        ),
        (
            vec![&first],
            Some(owner.id),
            V::IncludeDeleted,
            page(0, 10),
            1,
            vec!["first-old"],
        ),
        (
            vec![&second],
            None,
            V::Active,
            page(0, 10),
            1,
            vec!["second"],
        ),
        (
            vec![&first, &second, &unknown],
            None,
            V::Active,
            page(0, 10),
            3,
            vec!["first-new", "second", "first-old"],
        ),
        (
            vec![&unknown],
            None,
            V::IncludeDeleted,
            page(0, 10),
            0,
            vec![],
        ),
        (vec![], None, V::IncludeDeleted, page(0, 10), 0, vec![]),
    ] {
        let reads = run_listing_reads(
            repo.as_ref(),
            &account.did,
            &ResourceScope::one_type(TEST_KIND.clone(), None),
            visibility,
            &ResourceSearchFilter {
                owner_id,
                target_dataset_ids: Some(targets.iter().copied().cloned().collect()),
            },
            page,
        )
        .await;

        let case = format!("{targets:?} {owner_id:?} {visibility:?}");
        let searched = reads
            .searched
            .iter()
            .map(|row| row.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(searched, expected, "{case}");
        assert_eq!(reads.listed_ids(), reads.searched_ids(), "{case}");
        assert_eq!(reads.count, total, "{case}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How far the deletion of a resource made by [`create_owned_resource`] went
#[derive(Debug, Clone, Copy)]
enum OwnedResourceDeletion {
    None,
    Requested(DateTime<Utc>),
    Completed(DateTime<Utc>),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn create_owned_resource(
    catalog: &Catalog,
    account: &odf::ResourceOwnerHandle,
    schema: &TypeUri,
    name: &str,
    owners: &[&ResourceHandle],
    updated_at: DateTime<Utc>,
    deletion: OwnedResourceDeletion,
) -> ResourceSnapshot {
    let mut snapshot = make_test_snapshot(account, schema, name);
    let headers = &mut snapshot.headers;
    headers.owner_references =
        (!owners.is_empty()).then(|| owners.iter().copied().cloned().collect());
    headers.updated_at = updated_at;
    match deletion {
        OwnedResourceDeletion::None => {}
        OwnedResourceDeletion::Requested(requested_at) => {
            headers.deletion_requested_at = Some(requested_at);
        }
        OwnedResourceDeletion::Completed(deleted_at) => {
            headers.deletion_requested_at = Some(deleted_at);
            headers.deleted_at = Some(deleted_at);
        }
    }

    catalog
        .get_one::<dyn ResourceRepository>()
        .unwrap()
        .create_resource(&snapshot)
        .await
        .unwrap();
    catalog
        .get_one::<dyn ResourceOwnerProjectionRepository>()
        .unwrap()
        .replace_owners(
            &snapshot.id,
            &owner_ids(snapshot.headers.owner_references.as_ref()),
        )
        .await
        .unwrap();
    snapshot
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn owned_by(owner_id: ResourceID) -> ResourceSearchFilter {
    ResourceSearchFilter {
        owner_id: Some(owner_id),
        ..Default::default()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

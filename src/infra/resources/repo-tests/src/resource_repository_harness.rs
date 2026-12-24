// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use chrono::{DateTime, TimeDelta, Utc};
use database_common::PaginationOpts;
use database_common::testing::{
    RacingTransactionOutcome,
    in_committed_transaction,
    race_transactions,
};
use dill::Catalog;
use email_utils::Email;
use event_sourcing::EventID;
use futures::TryStreamExt;
use internal_error::InternalError;
use kamu_accounts::{Account, AccountRepository, AccountType};
use kamu_resources::*;
use uuid::Uuid;

use crate::ResourceProjectionHarness;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) static TEST_KIND: LazyLock<TypeUri> =
    LazyLock::new(|| TypeUri::new_unchecked("TestKind"));
pub(crate) static OTHER_KIND: LazyLock<TypeUri> =
    LazyLock::new(|| TypeUri::new_unchecked("OtherKind"));
pub(crate) static KIND_A: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("KindA"));
pub(crate) static KIND_A_V2: LazyLock<TypeUri> =
    LazyLock::new(|| TypeUri::new_unchecked("KindA-v2"));
pub(crate) static KIND_B: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("KindB"));
pub(crate) static KIND_C: LazyLock<TypeUri> = LazyLock::new(|| TypeUri::new_unchecked("KindC"));

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The resources of one account and their projections, in the transaction of the
/// catalog
pub(crate) struct ResourceRepositoryHarness<'a> {
    catalog: &'a Catalog,
    pub repo: Arc<dyn ResourceRepository>,
    pub account: odf::ResourceOwnerHandle,
    pub projections: ResourceProjectionHarness<'a>,
}

impl<'a> ResourceRepositoryHarness<'a> {
    pub fn new(catalog: &'a Catalog) -> Self {
        Self::of_account(catalog, "test-account")
    }

    pub fn of_account(catalog: &'a Catalog, account_name: &str) -> Self {
        Self::of_owner(
            catalog,
            odf::ResourceOwnerHandle::new_user_seeded(account_name),
        )
    }

    pub fn of_owner(catalog: &'a Catalog, account: odf::ResourceOwnerHandle) -> Self {
        Self {
            catalog,
            repo: catalog.get_one().unwrap(),
            account,
            projections: ResourceProjectionHarness::new(catalog),
        }
    }

    /// A resource not yet created
    pub fn snapshot_of(
        account: &odf::ResourceOwnerHandle,
        schema: &TypeUri,
        name: &str,
    ) -> ResourceSnapshot {
        let id = ResourceID::new(Uuid::new_v4());

        ResourceSnapshot {
            id,
            schema: schema.clone(),
            headers: ResourceHeaders::simple(Utc::now(), id, account.clone(), name),
            spec: serde_json::json!({"key": "value"}),
            status: None,
            last_event_id: None,
        }
    }

    /// A resource of the account, not yet created
    pub fn snapshot(&self, schema: &TypeUri, name: &str) -> ResourceSnapshot {
        Self::snapshot_of(&self.account, schema, name)
    }

    pub fn status(phase: ResourcePhase) -> ResourceStatus {
        let mut status = new_pending_resource_status();
        status.phase = phase;
        status
    }

    /// A reference to an owner in the account, which need not exist
    pub fn owner_handle(&self, name: &str) -> ResourceHandle {
        ResourceHandle {
            account: self.account.clone(),
            r#type: TEST_KIND.clone(),
            id: ResourceID::new(Uuid::new_v4()),
            did: None,
            name: name.parse().unwrap(),
        }
    }

    /// The resolved `(key, value)` pairs a scope row carries
    pub fn label_pairs(pairs: &[(&str, &str)]) -> Vec<ResourceLabelPair> {
        pairs
            .iter()
            .map(|(key, value)| (TypeRef::Name((*key).parse().unwrap()), (*value).to_string()))
            .collect()
    }

    /// One type, unnarrowed by name, filtered by labels
    pub fn scope_with_labels(labels: &[(&str, &str)]) -> ResourceScope {
        ResourceScope::Types(vec![ResourceTypeQuery {
            schema: TEST_KIND.clone(),
            query: None,
            account_id: None,
            label_pairs: Self::label_pairs(labels),
        }])
    }

    /// Resources of [`TEST_KIND`] that `query` finds
    pub fn scope_of(query: ResourceQuery) -> ResourceScope {
        ResourceScope::one_type(TEST_KIND.clone(), Some(query))
    }

    /// Resources of [`TEST_KIND`] and of [`OTHER_KIND`] that `query` finds
    pub fn scope_of_both_kinds(query: &ResourceQuery) -> ResourceScope {
        ResourceScope::types(
            [&*TEST_KIND, &*OTHER_KIND]
                .into_iter()
                .map(|schema| ResourceTypeQuery {
                    schema: schema.clone(),
                    query: Some(query.clone()),
                    account_id: None,
                    label_pairs: Vec::new(),
                })
                .collect(),
        )
    }

    pub fn name_pattern(pattern: &str) -> ResourceQuery {
        ResourceQuery::NamePattern(pattern.to_string())
    }

    pub fn exact_names(names: &[&str]) -> ResourceQuery {
        ResourceQuery::ExactNames(names.iter().map(|name| name.parse().unwrap()).collect())
    }

    pub fn owned_by(owner_id: ResourceID) -> ResourceSearchFilter {
        ResourceSearchFilter {
            owner_id: Some(owner_id),
            ..Default::default()
        }
    }

    /// Creates the account the resources belong to
    pub async fn save_account(&self) -> Account {
        let name = self.account.name.as_str();
        let account = Account {
            id: self.account.did.clone(),
            resource_id: self.account.id,
            account_name: self.account.name.clone(),
            email: Email::parse(&format!("{name}@example.com")).unwrap(),
            display_name: name.to_string(),
            account_type: AccountType::User,
            avatar_url: None,
            registered_at: Utc::now(),
            provider: "unit-test-provider".to_string(),
            provider_identity_key: name.to_string(),
        };
        self.catalog
            .get_one::<dyn AccountRepository>()
            .unwrap()
            .save_account(&account)
            .await
            .unwrap();
        account
    }

    pub async fn rename_account(&self, account: Account, new_name: &odf::AccountName) {
        self.catalog
            .get_one::<dyn AccountRepository>()
            .unwrap()
            .update_account(&Account {
                account_name: new_name.clone(),
                ..account
            })
            .await
            .unwrap();
    }

    pub async fn create(&self, name: &str) -> ResourceSnapshot {
        self.create_of(&TEST_KIND, name).await
    }

    pub async fn create_of(&self, schema: &TypeUri, name: &str) -> ResourceSnapshot {
        self.create_with(schema, name, |_| {}).await
    }

    /// A resource as apply creates it: its first generation, not reconciled yet
    pub async fn create_pending(&self, name: &str) -> ResourceSnapshot {
        self.create_with(&TEST_KIND, name, |snapshot| {
            snapshot.headers.generation = 1;
        })
        .await
    }

    pub async fn create_labelled(
        &self,
        schema: &TypeUri,
        name: &str,
        labels: &[(&str, &str)],
    ) -> ResourceSnapshot {
        self.create_labelled_at(schema, name, Utc::now(), labels)
            .await
    }

    /// Takes the creation time, so ordering assertions do not depend on
    /// wall-clock spacing between inserts
    pub async fn create_labelled_at(
        &self,
        schema: &TypeUri,
        name: &str,
        created_at: DateTime<Utc>,
        labels: &[(&str, &str)],
    ) -> ResourceSnapshot {
        let snapshot = self
            .create_with(schema, name, |snapshot| {
                snapshot.headers.created_at = created_at;
                snapshot.headers.updated_at = created_at;
                snapshot.headers.labels.entries = labels
                    .iter()
                    .map(|(k, v)| ((*k).parse().unwrap(), serde_json::json!(v).into()))
                    .collect();
            })
            .await;
        self.projections.replace_labels(snapshot.id, labels).await;
        snapshot
    }

    /// Resources for the tests that filter by labels
    pub async fn create_label_filtered(&self) {
        for (name, labels) in [
            ("prod-data", [("environment", "prod"), ("team", "data")]),
            ("prod-infra", [("environment", "prod"), ("team", "infra")]),
            (
                "staging-data",
                [("environment", "staging"), ("team", "data")],
            ),
        ] {
            self.create_labelled(&TEST_KIND, name, &labels).await;
        }
    }

    /// Resources of two types and two accounts for the tests of searches
    pub async fn create_searched(&self) -> SearchedIds {
        let other_account_handle = odf::ResourceOwnerHandle::new_user_seeded("other-account");

        let mut ids = HashMap::new();
        // Results are ordered `updated_at DESC, resource_id DESC`. Seeding with a
        // bare `Utc::now()` per row lets two rows share a timestamp, which drops
        // the tiebreak onto a random v4 UUID and makes order assertions flip. Stagger
        // the timestamps so `updated_at` alone decides, newest last in this list.
        let base = Utc::now() - TimeDelta::seconds(60);
        for (index, (kind, name, account)) in [
            (&*TEST_KIND, "app-alpha", self.account.clone()),
            (&*TEST_KIND, "app-beta", self.account.clone()),
            (&*TEST_KIND, "db-alpha", self.account.clone()),
            (&*OTHER_KIND, "app-gamma", self.account.clone()),
            (&*OTHER_KIND, "app-delta", self.account.clone()),
            (&*TEST_KIND, "app-other-account", other_account_handle),
        ]
        .into_iter()
        .enumerate()
        {
            let mut snapshot = Self::snapshot_of(&account, kind, name);
            snapshot.id = self.repo.new_resource_id().await.unwrap();
            snapshot.headers = ResourceHeaders::simple(
                base + TimeDelta::seconds(i64::try_from(index).unwrap()),
                snapshot.id,
                account.clone(),
                name,
            );
            ids.insert(name, snapshot.id);
            self.repo.create_resource(&snapshot).await.unwrap();
        }

        SearchedIds {
            app_alpha: ids["app-alpha"],
            db_alpha: ids["db-alpha"],
            app_gamma: ids["app-gamma"],
            other_account: ids["app-other-account"],
        }
    }

    pub async fn create_owned(
        &self,
        schema: &TypeUri,
        name: &str,
        owners: &[&ResourceHandle],
        updated_at: DateTime<Utc>,
        deletion: OwnedResourceDeletion,
    ) -> ResourceSnapshot {
        let mut snapshot = self.snapshot(schema, name);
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

        self.repo.create_resource(&snapshot).await.unwrap();
        self.projections
            .replace_owners(
                snapshot.id,
                &owner_ids(snapshot.headers.owner_references.as_ref()),
            )
            .await;
        snapshot
    }

    async fn create_with(
        &self,
        schema: &TypeUri,
        name: &str,
        change: impl FnOnce(&mut ResourceSnapshot),
    ) -> ResourceSnapshot {
        let mut snapshot = self.snapshot(schema, name);
        snapshot.status = Some(new_pending_resource_status());
        snapshot.last_event_id = Some(EventID::new(1));
        change(&mut snapshot);
        self.repo.create_resource(&snapshot).await.unwrap();
        snapshot
    }

    /// Writes `snapshot` with `change` applied, as the event after its last one
    pub async fn update(
        &self,
        snapshot: &ResourceSnapshot,
        change: impl FnOnce(&mut ResourceSnapshot),
    ) -> ResourceSnapshot {
        let mut updated = snapshot.clone();
        change(&mut updated);
        updated.last_event_id = Some(EventID::new(
            snapshot.last_event_id.unwrap().into_inner() + 1,
        ));
        self.repo
            .update_resource(&updated, snapshot.last_event_id)
            .await
            .unwrap();
        updated
    }

    /// Writes `snapshot` as it is once its current generation was reconciled
    pub async fn mark_reconciled(&self, snapshot: &ResourceSnapshot) -> ResourceSnapshot {
        self.update(snapshot, |reconciled| {
            let mut status = Self::status(ResourcePhase::Ready);
            status.reconciled_generation = Some(snapshot.headers.generation);
            reconciled.status = Some(status);
        })
        .await
    }

    /// Writes `snapshot` with its next generation, as an apply of a changed spec
    /// does, keeping the status of the earlier one
    pub async fn bump_generation(&self, snapshot: &ResourceSnapshot) {
        self.update(snapshot, |updated| updated.headers.generation += 1)
            .await;
    }

    /// Writes `snapshot` as it is once its deletion was requested
    pub async fn request_deletion(
        &self,
        snapshot: &ResourceSnapshot,
        requested_at: DateTime<Utc>,
    ) -> ResourceSnapshot {
        self.update(snapshot, |deleting| {
            deleting.headers.deletion_requested_at = Some(requested_at);
            deleting.headers.updated_at = requested_at;
            deleting.status = Some(Self::status(ResourcePhase::Deleting));
        })
        .await
    }

    /// Writes `snapshot` as it is once its deletion was requested, then completed
    pub async fn delete(
        &self,
        snapshot: &ResourceSnapshot,
        requested_at: DateTime<Utc>,
        deleted_at: DateTime<Utc>,
    ) -> ResourceSnapshot {
        let deleting = self.request_deletion(snapshot, requested_at).await;
        self.update(&deleting, |deleted| {
            deleted.headers.deleted_at = Some(deleted_at);
            deleted.status = Some(Self::status(ResourcePhase::Deleted));
        })
        .await
    }

    /// Marks the deletion requested, and completed if `deleted_at` is given
    pub async fn try_request_deletion(
        &self,
        snapshot: &ResourceSnapshot,
        deleted_at: Option<DateTime<Utc>>,
    ) -> Result<(), UpdateResourceError> {
        let mut snapshot = snapshot.clone();
        snapshot.headers.deletion_requested_at = Some(Utc::now());
        snapshot.headers.deleted_at = deleted_at;
        self.repo
            .update_resource(&snapshot, snapshot.last_event_id)
            .await
    }

    /// Searches the active resources of the account, with no filter
    pub async fn search(&self, scope: &ResourceScope) -> Vec<ResourceHandleRow> {
        self.repo
            .search_resource_handles(
                &self.account.did,
                scope,
                ResourceVisibility::Active,
                &ResourceSearchFilter::default(),
                PaginationOpts::from_max_results(100),
            )
            .await
            .unwrap()
    }

    /// The names [`Self::search`] finds, in the order of the results
    pub async fn search_names(&self, scope: &ResourceScope) -> Vec<String> {
        self.search(scope)
            .await
            .into_iter()
            .map(|row| row.name)
            .collect()
    }

    pub async fn count(&self, scope: &ResourceScope) -> usize {
        self.repo
            .count_search_resource_handles(
                &self.account.did,
                scope,
                ResourceVisibility::Active,
                &ResourceSearchFilter::default(),
            )
            .await
            .unwrap()
    }

    pub async fn list(&self, scope: &ResourceScope) -> Vec<ResourceSnapshot> {
        self.repo
            .list_resource_snapshots(
                &self.account.did,
                scope,
                ResourceVisibility::Active,
                &ResourceSearchFilter::default(),
                PaginationOpts::from_max_results(100),
            )
            .try_collect()
            .await
            .unwrap()
    }

    /// The sorted names of the active resources with the labels
    pub async fn list_names_with_labels(&self, labels: &[(&str, &str)]) -> Vec<String> {
        let mut names = self
            .list(&Self::scope_with_labels(labels))
            .await
            .into_iter()
            .map(|snapshot| snapshot.headers.name.to_string())
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    /// Runs one query through `search_resource_handles`,
    /// `count_search_resource_handles` and `list_resource_snapshots`
    pub async fn run_listing(
        &self,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
        pagination: PaginationOpts,
    ) -> ListingReads {
        let account_id = &self.account.did;
        ListingReads {
            searched: self
                .repo
                .search_resource_handles(account_id, scope, visibility, filter, pagination)
                .await
                .unwrap(),
            count: self
                .repo
                .count_search_resource_handles(account_id, scope, visibility, filter)
                .await
                .unwrap(),
            listed: self
                .repo
                .list_resource_snapshots(account_id, scope, visibility, filter, pagination)
                .try_collect()
                .await
                .unwrap(),
        }
    }

    /// Reads `snapshot` back through every read that returns snapshots, each result
    /// labelled by its read. The listing runs over `scope` with `visibility`
    pub async fn read_every_way(
        &self,
        snapshot: &ResourceSnapshot,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
    ) -> [(&'static str, Vec<ResourceSnapshot>); 5] {
        let account_id = &snapshot.headers.account.did;
        let ids = [snapshot.id];

        [
            (
                "by schema and id",
                self.repo
                    .find_resource_snapshot(&ResourceRawEventQuery {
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
                self.repo
                    .find_resource_snapshot_by_id(&snapshot.id)
                    .await
                    .unwrap()
                    .into_iter()
                    .collect(),
            ),
            (
                "by schema and ids",
                self.repo
                    .find_resource_snapshots_by_schema_and_ids(&snapshot.schema, &ids)
                    .await
                    .unwrap(),
            ),
            (
                "by ids",
                self.repo
                    .find_resource_snapshots_by_ids(account_id, &ids)
                    .await
                    .unwrap(),
            ),
            (
                "listed",
                self.repo
                    .list_resource_snapshots(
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

    /// Checks every read that returns snapshots
    pub async fn assert_owner_references(&self, expected: &ResourceSnapshot) {
        for (read, found) in self
            .read_every_way(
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

    /// Two purgers claim the same due resources in concurrent transactions.
    /// Returns the outcome of the second one and what it claimed
    pub async fn race_purgers(
        catalog: &Catalog,
    ) -> (RacingTransactionOutcome<InternalError>, Vec<ResourceID>) {
        let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");
        let now = Utc::now();
        let snapshots =
            ["first", "second"].map(|name| Self::snapshot_of(&account_handle, &TEST_KIND, name));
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
        let second_claimed = Arc::new(Mutex::new(Vec::new()));
        let second_claimed_in_race = second_claimed.clone();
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
                *second_claimed_in_race.lock().unwrap() = claimed;
                Ok::<(), InternalError>(())
            },
        )
        .await;

        let second_claimed = second_claimed.lock().unwrap().clone();
        (outcome, second_claimed)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// One query's results through each read that runs it
pub(crate) struct ListingReads {
    pub searched: Vec<ResourceHandleRow>,
    pub count: usize,
    pub listed: Vec<ResourceSnapshot>,
}

impl ListingReads {
    pub fn searched_ids(&self) -> Vec<ResourceID> {
        self.searched
            .iter()
            .map(|row| ResourceID::new(row.id))
            .collect()
    }

    pub fn listed_ids(&self) -> Vec<ResourceID> {
        self.listed.iter().map(|snapshot| snapshot.id).collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The resources of [`ResourceRepositoryHarness::create_searched`] that tests
/// name by ID
pub(crate) struct SearchedIds {
    pub app_alpha: ResourceID,
    pub db_alpha: ResourceID,
    pub app_gamma: ResourceID,
    pub other_account: ResourceID,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How far the deletion of a resource made by [`ResourceRepositoryHarness::create_owned`] went
#[derive(Debug, Clone, Copy)]
pub(crate) enum OwnedResourceDeletion {
    None,
    Requested(DateTime<Utc>),
    Completed(DateTime<Utc>),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

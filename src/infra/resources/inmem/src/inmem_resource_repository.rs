// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::{InMemoryMapWrite, PaginationOpts, TransactionId, TransactionRef};
use dill::*;
use event_sourcing::EventID;
use futures::StreamExt;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::AccountRepository;
use kamu_resources::{
    CreateResourceError,
    NODE_RESOURCE_OWNER,
    ResourceDueForPurge,
    ResourceDuplicateError,
    ResourceHandleRow,
    ResourceHeadersExt,
    ResourceID,
    ResourceLabelPair,
    ResourceName,
    ResourcePhase,
    ResourcePhaseCounts,
    ResourcePurgeDeadline,
    ResourceQuery,
    ResourceRawEventQuery,
    ResourceRepository,
    ResourceScope,
    ResourceSearchFilter,
    ResourceSnapshot,
    ResourceSnapshotStream,
    ResourceSnapshotUpdate,
    ResourceSummaryRow,
    ResourceVisibility,
    TypeUri,
    UpdateResourceError,
    deleted_account_name_sentinel,
    deleted_account_resource_id_sentinel,
    owner_ids,
    string_label_entries,
};

use crate::{InMemoryResourceState, ResourceLookupKey, ResourceRemovalListener, ResourceStateView};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct InMemoryResourceRepository {
    state: Arc<InMemoryResourceState>,
    // The in-memory projections register as listeners in place of the cascade
    // of the SQL backends
    removal_listeners: Vec<Arc<dyn ResourceRemovalListener>>,
    transaction_id: Option<TransactionId>,
    // Resolved lazily per call rather than injected: `AccountRepository` may
    // be a transaction-scoped component (whenever it is paired with a
    // database-backed implementation), and a component holding this
    // repository for longer would pin that transaction and trip the
    // leaked-transaction guard
    catalog: CatalogWeakRef,
}

#[component(pub)]
#[interface(dyn ResourceRepository)]
impl InMemoryResourceRepository {
    pub fn new(
        state: Arc<InMemoryResourceState>,
        removal_listeners: Vec<Arc<dyn ResourceRemovalListener>>,
        transaction_ref: Option<TransactionRef>,
        catalog: CatalogWeakRef,
    ) -> Self {
        Self {
            state,
            removal_listeners,
            transaction_id: transaction_ref.map(|transaction_ref| transaction_ref.id()),
            catalog,
        }
    }

    /// Resolves the account repository from the current (possibly
    /// transaction-scoped) catalog. See the note on [`Self::catalog`].
    fn account_repository(&self) -> Option<Arc<dyn AccountRepository>> {
        self.catalog
            .upgrade()
            .get_one::<dyn AccountRepository>()
            .ok()
    }

    /// Re-resolves the owning account's current resource id + name, live on
    /// every read — mirroring the postgres/sqlite backends' `LEFT JOIN
    /// accounts`. The stored snapshot only carries `account.did` as the durable
    /// identity; `account.id` (the account-resource id) and `account.name` are
    /// always refreshed here so account renames are reflected immediately and
    /// deletions never surface stale values. The account DID has no FK-cascade
    /// tie to the `accounts` table (different bounded context, async
    /// outbox-driven cleanup), so a missing account falls back to sentinels
    /// instead of failing the read.
    async fn resolve_snapshot(&self, mut snapshot: ResourceSnapshot) -> ResourceSnapshot {
        let (id, name) = self
            .resolve_account_identity(&snapshot.headers.account.did)
            .await;
        set_account_identity(&mut snapshot, id, name);
        snapshot
    }

    /// Batched twin of [`Self::resolve_snapshot`] — resolves every snapshot's
    /// account name with a single `get_accounts_by_ids` call instead of one
    /// lookup per snapshot, mirroring the SQL backends' set-based `LEFT JOIN`
    /// (no N+1 across a multi-row read). An id missing from the batch result
    /// (deleted account) falls back to the sentinels per-snapshot, same as
    /// [`Self::resolve_account_identity`]. A hard `Internal` error from the
    /// lookup itself (no I/O in the inmem backend, so effectively
    /// unreachable in practice) is treated the same way rather than failing
    /// the whole read, to keep this method infallible like its single-item
    /// counterpart.
    async fn resolve_snapshots(&self, snapshots: Vec<ResourceSnapshot>) -> Vec<ResourceSnapshot> {
        let account_ids: Vec<&odf::AccountID> = snapshots
            .iter()
            .map(|snapshot| &snapshot.headers.account.did)
            .collect();

        let accounts = match self.account_repository() {
            Some(account_repository) => account_repository.get_accounts_by_ids(&account_ids).await,
            None => Ok(Vec::new()),
        };

        let identity_by_did: HashMap<odf::AccountID, (odf::ResourceID, odf::AccountName)> =
            accounts
                .map(|accounts| {
                    accounts
                        .into_iter()
                        .map(|account| (account.id, (account.resource_id, account.account_name)))
                        .collect()
                })
                .unwrap_or_default();

        snapshots
            .into_iter()
            .map(|mut snapshot| {
                let (resource_id, name) = identity_by_did
                    .get(&snapshot.headers.account.did)
                    .cloned()
                    .unwrap_or_else(|| identity_without_account(&snapshot.headers.account.did));
                set_account_identity(&mut snapshot, resource_id, name);
                snapshot
            })
            .collect()
    }

    /// Re-resolves the owning account's current resource id + name from the
    /// account repository, mirroring the SQL backends' `LEFT JOIN accounts`. A
    /// missing account (deleted, racing async cleanup) falls back to the
    /// sentinels rather than failing the read.
    async fn resolve_account_identity(
        &self,
        account_did: &odf::AccountID,
    ) -> (odf::ResourceID, odf::AccountName) {
        let account = match self.account_repository() {
            Some(account_repository) => {
                account_repository.get_account_by_id(account_did).await.ok()
            }
            None => None,
        };

        account
            .map(|account| (account.resource_id, account.account_name))
            .unwrap_or_else(|| identity_without_account(account_did))
    }

    /// Resources of `schema` carrying the label, oldest first, of one account
    /// or of any. Resources whose deletion was requested are left out.
    fn ids_by_schema_and_label(
        &self,
        account_id: Option<&odf::AccountID>,
        schema: &TypeUri,
        label_key: &str,
        label_value: &str,
    ) -> Vec<ResourceID> {
        let mut matched = self.state.read(self.transaction_id, |state| {
            state
                .snapshots()
                .filter(|snapshot| {
                    account_id.is_none_or(|account_id| snapshot.headers.account.did == *account_id)
                })
                .filter(|snapshot| snapshot.schema == *schema)
                .filter(|snapshot| snapshot.headers.deletion_requested_at.is_none())
                .filter(|snapshot| {
                    // Reads labels off the snapshot rather than a projection, the
                    // same way `snapshot_matches_label_pairs` does, so the two
                    // cannot disagree about what is indexed.
                    string_label_entries(&snapshot.headers.labels)
                        .iter()
                        .any(|(key, value)| key == label_key && value == label_value)
                })
                .map(|snapshot| (snapshot.headers.created_at, snapshot.headers.id))
                .collect::<Vec<_>>()
        });

        matched.sort();

        matched.into_iter().map(|(_, id)| id).collect()
    }

    /// The predicates of the partial indexes the database repositories scan
    fn is_unsettled(snapshot: &ResourceSnapshot) -> bool {
        let headers = &snapshot.headers;
        let reconciled_generation = snapshot
            .status
            .as_ref()
            .and_then(|status| status.reconciled_generation)
            .unwrap_or(0);

        let not_reconciled =
            headers.deletion_requested_at.is_none() && reconciled_generation < headers.generation;
        let deletion_pending =
            headers.deletion_requested_at.is_some() && headers.deleted_at.is_none();

        not_reconciled || deletion_pending
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ResourceRepository for InMemoryResourceRepository {
    async fn new_resource_id(&self) -> Result<ResourceID, InternalError> {
        Ok(ResourceID::new(uuid::Uuid::new_v4()))
    }

    async fn create_resource(
        &self,
        resource_snapshot: &ResourceSnapshot,
    ) -> Result<(), CreateResourceError> {
        let lookup_key = ResourceLookupKey::of(resource_snapshot);
        let holds_name = resource_snapshot.headers.deletion_requested_at.is_none();

        self.state
            .write(self.transaction_id, |snapshots_by_id, ids_by_lookup_key| {
                if holds_name && name_is_taken(ids_by_lookup_key, &lookup_key, None) {
                    return Err(CreateResourceError::Duplicate(ResourceDuplicateError {
                        account_id: resource_snapshot.headers.account.did.clone(),
                        schema: resource_snapshot.schema.clone(),
                        name: resource_snapshot.headers.name.clone(),
                    }));
                }

                if snapshots_by_id.view().contains_key(&resource_snapshot.id) {
                    return Err(CreateResourceError::Internal(InternalError::new(format!(
                        "Resource {} already exists",
                        resource_snapshot.id
                    ))));
                }

                if holds_name {
                    ids_by_lookup_key.claim(lookup_key, resource_snapshot.id);
                }
                snapshots_by_id.put(resource_snapshot.id, resource_snapshot.clone());

                Ok(())
            })
    }

    async fn update_resource(
        &self,
        resource_snapshot: &ResourceSnapshot,
        expected_last_event_id: Option<EventID>,
    ) -> Result<(), UpdateResourceError> {
        let resource_update = ResourceSnapshotUpdate {
            snapshot: resource_snapshot.clone(),
            expected_last_event_id,
        };

        self.update_resources(std::slice::from_ref(&resource_update))
            .await
    }

    async fn update_resources(
        &self,
        resource_updates: &[ResourceSnapshotUpdate],
    ) -> Result<(), UpdateResourceError> {
        self.state
            .write(self.transaction_id, |snapshots_by_id, ids_by_lookup_key| {
                let mut prepared_updates = Vec::with_capacity(resource_updates.len());

                for resource_update in resource_updates {
                    let resource_snapshot = &resource_update.snapshot;
                    let previous_snapshot = snapshots_by_id
                        .view()
                        .get(&resource_snapshot.id)
                        .cloned()
                        .ok_or_else(UpdateResourceError::concurrent_modification)?;

                    if previous_snapshot.last_event_id != resource_update.expected_last_event_id {
                        return Err(UpdateResourceError::concurrent_modification());
                    }

                    let previous_lookup_key = ResourceLookupKey::of(&previous_snapshot);
                    let next_lookup_key = ResourceLookupKey::of(resource_snapshot);

                    // Mirrors the partial unique index of the SQL backends: only
                    // resources whose deletion was not requested hold their name
                    let holds_name = resource_snapshot.headers.deletion_requested_at.is_none();

                    if holds_name
                        && name_is_taken(
                            ids_by_lookup_key,
                            &next_lookup_key,
                            Some(&resource_snapshot.id),
                        )
                    {
                        return Err(UpdateResourceError::Duplicate(ResourceDuplicateError {
                            account_id: resource_snapshot.headers.account.did.clone(),
                            schema: resource_snapshot.schema.clone(),
                            name: resource_snapshot.headers.name.clone(),
                        }));
                    }

                    prepared_updates.push((
                        resource_snapshot.clone(),
                        previous_lookup_key,
                        holds_name.then_some(next_lookup_key),
                    ));
                }

                for (resource_snapshot, previous_lookup_key, next_lookup_key) in prepared_updates {
                    // A newer resource may hold the name this one gave up
                    let held_previous = ids_by_lookup_key.view().get(&previous_lookup_key)
                        == Some(&resource_snapshot.id);
                    let keeps_previous = next_lookup_key.as_ref() == Some(&previous_lookup_key);
                    if held_previous && !keeps_previous {
                        ids_by_lookup_key.delete(previous_lookup_key);
                    }
                    if let Some(next_lookup_key) = next_lookup_key
                        && !(held_previous && keeps_previous)
                    {
                        ids_by_lookup_key.claim(next_lookup_key, resource_snapshot.id);
                    }
                    snapshots_by_id.put(resource_snapshot.id, resource_snapshot);
                }

                Ok(())
            })
    }

    async fn find_resource_id_by_name(
        &self,
        account_id: &odf::AccountID,
        schema: &TypeUri,
        name: &ResourceName,
    ) -> Result<Option<ResourceID>, InternalError> {
        let lookup_key = ResourceLookupKey {
            account_id: account_id.clone(),
            schema: schema.clone(),
            name: name.clone(),
        };

        Ok(self.state.read(self.transaction_id, |state| {
            state
                .live_snapshot_by_name(&lookup_key)
                .map(|snapshot| snapshot.id)
        }))
    }

    async fn find_resource_handles_by_ids(
        &self,
        account_id: Option<&odf::AccountID>,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceHandleRow>, InternalError> {
        Ok(self.state.read(self.transaction_id, |state| {
            ids.iter()
                .filter_map(|id| state.snapshot(id))
                .filter(|snapshot| {
                    account_id.is_none_or(|account_id| snapshot.headers.account.did == *account_id)
                })
                .map(ResourceHandleRow::from)
                .collect()
        }))
    }

    async fn touch_live_resources(
        &self,
        account_id: &odf::AccountID,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceID>, InternalError> {
        Ok(self
            .state
            .write(self.transaction_id, |snapshots_by_id, _| {
                let live_ids = ids
                    .iter()
                    .copied()
                    .filter(|id| {
                        snapshots_by_id.view().get(id).is_some_and(|snapshot| {
                            snapshot.headers.account.did == *account_id
                                && snapshot.headers.deletion_requested_at.is_none()
                        })
                    })
                    .collect::<HashSet<_>>();
                for id in &live_ids {
                    snapshots_by_id.touch(*id);
                }
                live_ids
            })
            .into_iter()
            .collect())
    }

    async fn resolve_resource_ids_by_names(
        &self,
        account_id: &odf::AccountID,
        schema: &TypeUri,
        names: &[ResourceName],
        visibility: ResourceVisibility,
    ) -> Result<Vec<(ResourceName, ResourceID)>, InternalError> {
        Ok(self.state.read(self.transaction_id, |state| {
            let mut resolved = Vec::new();
            for name in names {
                let mut matching = state
                    .snapshots()
                    .filter(|snapshot| {
                        snapshot.headers.account.did == *account_id
                            && snapshot.schema == *schema
                            && snapshot.headers.name == *name
                            && visibility.includes(
                                snapshot.headers.deletion_requested_at,
                                snapshot.headers.deleted_at,
                            )
                    })
                    .collect::<Vec<_>>();
                matching.sort_by_key(|snapshot| {
                    let headers = &snapshot.headers;
                    (
                        headers.deleted_at.is_some(),
                        Reverse(headers.deleted_at),
                        headers.deletion_requested_at,
                        snapshot.id,
                    )
                });
                resolved.extend(
                    matching
                        .into_iter()
                        .map(|snapshot| (snapshot.headers.name.clone(), snapshot.id)),
                );
            }

            resolved
        }))
    }

    async fn search_resource_handles(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
        pagination: PaginationOpts,
    ) -> Result<Vec<ResourceHandleRow>, InternalError> {
        if scope.is_vacuous() {
            return Ok(Vec::new());
        }

        let mut snapshots = {
            self.state.read(self.transaction_id, |state| {
                filter_scoped_snapshots(state, account_id, scope, visibility, filter)
            })
        };

        sort_snapshots(&mut snapshots, visibility);

        Ok(snapshots
            .into_iter()
            .skip(pagination.offset)
            .take(pagination.limit)
            .map(|snapshot| ResourceHandleRow::from(&snapshot))
            .collect())
    }

    async fn count_search_resource_handles(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
    ) -> Result<usize, InternalError> {
        if scope.is_vacuous() {
            return Ok(0);
        }

        Ok(self.state.read(self.transaction_id, |state| {
            filter_scoped_snapshots(state, account_id, scope, visibility, filter).len()
        }))
    }

    async fn find_resource_snapshot(
        &self,
        query: &ResourceRawEventQuery,
    ) -> Result<Option<ResourceSnapshot>, InternalError> {
        let maybe_snapshot = {
            self.state.read(self.transaction_id, |state| {
                state
                    .snapshot(&query.id)
                    .filter(|snapshot| snapshot.schema == query.schema)
                    .cloned()
            })
        };

        match maybe_snapshot {
            Some(snapshot) => Ok(Some(self.resolve_snapshot(snapshot).await)),
            None => Ok(None),
        }
    }

    async fn find_resource_ids_by_schema_and_label(
        &self,
        account_id: &odf::AccountID,
        schema: &TypeUri,
        label_key: &str,
        label_value: &str,
    ) -> Result<Vec<ResourceID>, InternalError> {
        Ok(self.ids_by_schema_and_label(Some(account_id), schema, label_key, label_value))
    }

    async fn find_resource_ids_by_schema_and_label_any_account(
        &self,
        schema: &TypeUri,
        label_key: &str,
        label_value: &str,
    ) -> Result<Vec<ResourceID>, InternalError> {
        Ok(self.ids_by_schema_and_label(None, schema, label_key, label_value))
    }

    async fn find_unsettled_resource_ids(
        &self,
        schema: &TypeUri,
        after: Option<&ResourceID>,
        limit: usize,
    ) -> Result<Vec<ResourceID>, InternalError> {
        let mut resource_ids: Vec<ResourceID> = self.state.read(self.transaction_id, |state| {
            state
                .snapshots()
                .filter(|snapshot| snapshot.schema == *schema)
                .filter(|snapshot| after.is_none_or(|after| snapshot.id > *after))
                .filter(|snapshot| Self::is_unsettled(snapshot))
                .map(|snapshot| snapshot.id)
                .collect()
        });
        resource_ids.sort();
        resource_ids.truncate(limit);

        Ok(resource_ids)
    }

    async fn find_resource_snapshots_by_schema_and_ids(
        &self,
        schema: &TypeUri,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceSnapshot>, InternalError> {
        let snapshots = {
            self.state.read(self.transaction_id, |state| {
                ids.iter()
                    .filter_map(|id| state.snapshot(id))
                    .filter(|snapshot| snapshot.schema == *schema)
                    .cloned()
                    .collect::<Vec<_>>()
            })
        };

        Ok(self.resolve_snapshots(snapshots).await)
    }

    async fn find_resource_snapshot_by_id(
        &self,
        id: &ResourceID,
    ) -> Result<Option<ResourceSnapshot>, InternalError> {
        let maybe_snapshot = {
            self.state
                .read(self.transaction_id, |state| state.snapshot(id).cloned())
        };

        match maybe_snapshot {
            Some(snapshot) => Ok(Some(self.resolve_snapshot(snapshot).await)),
            None => Ok(None),
        }
    }

    async fn find_resource_snapshots_by_ids(
        &self,
        account_id: &odf::AccountID,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceSnapshot>, InternalError> {
        let snapshots = {
            self.state.read(self.transaction_id, |state| {
                ids.iter()
                    .filter_map(|id| state.snapshot(id))
                    .filter(|snapshot| snapshot.headers.account.did == *account_id)
                    .cloned()
                    .collect::<Vec<_>>()
            })
        };

        Ok(self.resolve_snapshots(snapshots).await)
    }

    fn list_resource_snapshots(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
        pagination: PaginationOpts,
    ) -> ResourceSnapshotStream<'_> {
        let account_id = account_id.clone();
        let scope = scope.clone();
        let filter = filter.clone();

        let stream = futures::stream::once(async move {
            let mut snapshots_page: Vec<_> = {
                self.state.read(self.transaction_id, |state| {
                    filter_scoped_snapshots(state, &account_id, &scope, visibility, &filter)
                })
            };

            sort_snapshots(&mut snapshots_page, visibility);

            let snapshots_page: Vec<_> = snapshots_page
                .into_iter()
                .skip(pagination.offset)
                .take(pagination.limit)
                .collect();

            Ok(self.resolve_snapshots(snapshots_page).await)
        })
        .flat_map(|snapshots: Result<Vec<_>, InternalError>| match snapshots {
            Ok(snapshots) => {
                futures::stream::iter(snapshots.into_iter().map(Ok).collect::<Vec<_>>())
            }
            Err(err) => futures::stream::iter(vec![Err(err)]),
        });

        Box::pin(stream)
    }

    async fn summarize_resources(
        &self,
        account_id: odf::AccountID,
    ) -> Result<Vec<ResourceSummaryRow>, InternalError> {
        let snapshots = self.state.read(self.transaction_id, |state| {
            state
                .snapshots()
                .filter(|snapshot| snapshot.headers.account.did == account_id)
                .cloned()
                .collect::<Vec<_>>()
        });

        let mut rows_by_key = HashMap::<TypeUri, ResourceSummaryRow>::new();

        for snapshot in &snapshots {
            let row = rows_by_key
                .entry(snapshot.schema.clone())
                .or_insert_with(|| ResourceSummaryRow {
                    schema: snapshot.schema.to_string(),
                    total_count: 0,
                    phase_counts: ResourcePhaseCounts::default(),
                });

            row.total_count += 1;

            match snapshot.status.as_ref().map(|status| status.phase) {
                Some(ResourcePhase::Pending) | None => row.phase_counts.increment_pending(),
                Some(ResourcePhase::Reconciling) => row.phase_counts.increment_reconciling(),
                Some(ResourcePhase::Ready) => row.phase_counts.increment_ready(),
                Some(ResourcePhase::Degraded) => row.phase_counts.increment_degraded(),
                Some(ResourcePhase::Failed) => row.phase_counts.increment_failed(),
                Some(ResourcePhase::Deleting) => row.phase_counts.increment_deleting(),
                Some(ResourcePhase::Deleted) => row.phase_counts.increment_deleted(),
            }
        }

        let mut rows = rows_by_key.into_values().collect::<Vec<_>>();
        rows.sort_by(|lhs, rhs| lhs.schema.cmp(&rhs.schema));

        Ok(rows)
    }

    async fn set_purge_deadlines(
        &self,
        deadlines: &[ResourcePurgeDeadline],
    ) -> Result<(), InternalError> {
        let existing = self.state.read(self.transaction_id, |view| {
            deadlines
                .iter()
                .filter(|deadline| view.snapshot(&deadline.id).is_some())
                .copied()
                .collect::<Vec<_>>()
        });

        self.state
            .write_purge_deadlines(self.transaction_id, |purge_deadlines_by_id| {
                for deadline in existing {
                    purge_deadlines_by_id.overwrite(deadline.id, deadline.purge_at);
                }
            });

        Ok(())
    }

    async fn find_resources_due_for_purge(
        &self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ResourceDueForPurge>, InternalError> {
        let mut due = self.state.read(self.transaction_id, |view| {
            view.due_for_purge(now)
                .into_iter()
                .map(|(snapshot, purge_at)| ResourceDueForPurge {
                    id: snapshot.id,
                    schema: snapshot.schema.clone(),
                    purge_at,
                })
                .collect::<Vec<_>>()
        });

        due.sort_by_key(|resource| (resource.purge_at, *resource.id.as_ref()));
        due.truncate(limit);
        Ok(due)
    }

    async fn count_resources_due_for_purge(
        &self,
        now: DateTime<Utc>,
    ) -> Result<u64, InternalError> {
        let count = self
            .state
            .read(self.transaction_id, |view| view.due_for_purge(now).len());
        u64::try_from(count).int_err()
    }

    /// Claims by deleting the deadlines: a concurrent claim of the same
    /// resources fails at commit, on the deleted keys
    async fn claim_resources_for_purge(
        &self,
        ids: &[ResourceID],
        now: DateTime<Utc>,
    ) -> Result<Vec<ResourceID>, InternalError> {
        let claimed_ids: Vec<ResourceID> = self.state.read(self.transaction_id, |view| {
            view.due_for_purge(now)
                .into_iter()
                .filter(|(snapshot, _)| ids.contains(&snapshot.id))
                .map(|(snapshot, _)| snapshot.id)
                .collect()
        });

        self.state
            .write_purge_deadlines(self.transaction_id, |purge_deadlines_by_id| {
                for id in &claimed_ids {
                    purge_deadlines_by_id.delete(*id);
                }
            });
        Ok(claimed_ids)
    }

    async fn purge_resources(&self, ids: &[ResourceID]) -> Result<(), InternalError> {
        for listener in &self.removal_listeners {
            listener.on_resources_removed(ids).await?;
        }

        self.state
            .write(self.transaction_id, |snapshots_by_id, ids_by_lookup_key| {
                for id in ids {
                    if let Some(snapshot) = snapshots_by_id.view().get(id).cloned() {
                        let lookup_key = ResourceLookupKey::of(&snapshot);
                        if ids_by_lookup_key.view().get(&lookup_key) == Some(id) {
                            ids_by_lookup_key.delete(lookup_key);
                        }
                        snapshots_by_id.delete(*id);
                    }
                }
            });
        self.state
            .write_target_datasets(self.transaction_id, |target_dataset_ids_by_id| {
                target_dataset_ids_by_id.delete_where(|id| ids.contains(id));
            });

        Ok(())
    }

    async fn find_nearest_purge_at(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, InternalError> {
        Ok(self.state.read(self.transaction_id, |view| {
            view.purge_deadlines()
                .into_iter()
                .map(|(_, purge_at)| purge_at)
                .filter(|purge_at| *purge_at > now)
                .min()
        }))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The single place query semantics are decided, so `list` and `search` cannot
/// drift apart.
fn snapshot_matches_query(snapshot: &ResourceSnapshot, query: &ResourceQuery) -> bool {
    match query {
        ResourceQuery::ExactNames(names) => names.contains(&snapshot.headers.name),
        ResourceQuery::ExactIds(ids) => ids.contains(&snapshot.id),
        ResourceQuery::NamePattern(pattern) => {
            resource_name_matches_pattern(&snapshot.headers.name, pattern)
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A snapshot passes when its schema is in scope *and* that schema's own query
/// matches — each type carries its own query, so the checks cannot be split.
/// Mirrors the SQL backends: the account is matched *inside* the scope, per
/// row, so a row naming its own account is checked against that one and every
/// other row against the default.
/// Mirrors the SQL backends: the label pairs are evaluated *inside* each scope
/// row, so rows carrying different pairs filter independently and the whole is
/// still a disjunction over rows.
fn snapshot_matches_scope(
    snapshot: &ResourceSnapshot,
    scope: &ResourceScope,
    default_account_id: &odf::AccountID,
) -> bool {
    match scope {
        ResourceScope::AnyType {
            query,
            account_id,
            label_pairs,
        } => {
            snapshot.headers.account.did == *account_id.as_ref().unwrap_or(default_account_id)
                && query
                    .as_ref()
                    .is_none_or(|query| snapshot_matches_query(snapshot, query))
                && snapshot_matches_label_pairs(snapshot, label_pairs)
        }
        ResourceScope::Types(types) => types.iter().any(|entry| {
            snapshot.schema == entry.schema
                && snapshot.headers.account.did == *entry.effective_account_id(default_account_id)
                && entry
                    .query
                    .as_ref()
                    .is_none_or(|query| snapshot_matches_query(snapshot, query))
                && snapshot_matches_label_pairs(snapshot, &entry.label_pairs)
        }),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn resource_name_matches_pattern(name: &str, pattern: &str) -> bool {
    // Resource names are compared case-insensitively, so we fold both sides to
    // lowercase before matching to mirror Postgres ILIKE / SQLite
    // LIKE ... COLLATE NOCASE behavior.
    let name_lc = name.to_ascii_lowercase();
    let pattern_lc = pattern.to_ascii_lowercase();
    let name = name_lc.as_str();
    let pattern = pattern_lc.as_str();

    let mut parts = pattern.split('%').peekable();
    let mut remaining_name = name;

    if !pattern.starts_with('%') {
        let Some(prefix) = parts.next() else {
            return name.is_empty();
        };

        if !remaining_name.starts_with(prefix) {
            return false;
        }

        remaining_name = &remaining_name[prefix.len()..];
    }

    while let Some(part) = parts.next() {
        if part.is_empty() {
            continue;
        }

        if parts.peek().is_none() && !pattern.ends_with('%') {
            return remaining_name.ends_with(part);
        }

        let Some(index) = remaining_name.find(part) else {
            return false;
        };
        remaining_name = &remaining_name[index + part.len()..];
    }

    pattern.ends_with('%') || remaining_name.is_empty()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The identity of an owner without an account: the node, or else an account
/// deleted meanwhile
fn identity_without_account(did: &odf::AccountID) -> (odf::ResourceID, odf::AccountName) {
    let node = &*NODE_RESOURCE_OWNER;
    if *did == node.did {
        (node.id, node.name.clone())
    } else {
        (
            deleted_account_resource_id_sentinel(),
            deleted_account_name_sentinel(),
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn set_account_identity(
    snapshot: &mut ResourceSnapshot,
    id: odf::ResourceID,
    name: odf::AccountName,
) {
    let account = odf::ResourceOwnerHandle {
        id,
        name,
        ..snapshot.headers.account.clone()
    };
    snapshot.headers.set_account(account);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn filter_scoped_snapshots(
    state: &ResourceStateView<'_, '_>,
    account_id: &odf::AccountID,
    scope: &ResourceScope,
    visibility: ResourceVisibility,
    filter: &ResourceSearchFilter,
) -> Vec<ResourceSnapshot> {
    state
        .snapshots()
        .filter(|snapshot| {
            visibility.includes(
                snapshot.headers.deletion_requested_at,
                snapshot.headers.deleted_at,
            )
        })
        // Account and labels are both matched inside the scope, not here: a row
        // may name its own account and carry its own label pairs, and
        // `account_id` is only the default for rows that do not.
        .filter(|snapshot| snapshot_matches_scope(snapshot, scope, account_id))
        .filter(|snapshot| {
            filter.owner_id.is_none_or(|owner_id| {
                owner_ids(snapshot.headers.owner_references.as_ref()).contains(&owner_id)
            })
        })
        .filter(|snapshot| {
            filter.target_dataset_ids.as_ref().is_none_or(|targets| {
                state
                    .target_dataset_id(&snapshot.id)
                    .is_some_and(|target| targets.contains(target))
            })
        })
        .cloned()
        .collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The order of listings and searches, see
/// [`ResourceRepository::list_resource_snapshots`]
fn sort_snapshots(snapshots: &mut [ResourceSnapshot], visibility: ResourceVisibility) {
    snapshots.sort_by_key(|snapshot| {
        let headers = &snapshot.headers;
        let deletion_time = if visibility.includes_deleted() {
            headers.deleted_at.or(headers.deletion_requested_at)
        } else {
            None
        };
        (
            deletion_time.is_some(),
            Reverse((deletion_time, headers.updated_at, snapshot.id)),
        )
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Mirrors the SQL backends' correlated-`EXISTS` semantics: every `(key,
/// value)` pair must be present among the snapshot's *string-valued* labels,
/// compared case-sensitively.
///
/// Reads the labels straight off the snapshot rather than consulting
/// `ResourceLabelProjectionRepository`, which lives in a separate DI singleton.
/// [`string_label_entries`] is the very same projection function that
/// maintains that index, so the two cannot disagree.
fn snapshot_matches_label_pairs(
    snapshot: &ResourceSnapshot,
    label_pairs: &[ResourceLabelPair],
) -> bool {
    if label_pairs.is_empty() {
        return true;
    }

    let entries = string_label_entries(&snapshot.headers.labels);

    label_pairs.iter().all(|(key, value)| {
        let key = key.to_string();
        entries
            .iter()
            .any(|(entry_key, entry_value)| *entry_key == key && entry_value == value)
    })
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Whether another resource than `holder` holds the name. A name that another
/// open transaction frees counts as free, as a database unique index makes the
/// writer wait for that transaction: [`InMemoryMapWrite::claim`] then fails
/// the commit unless the name was freed by then
fn name_is_taken(
    ids_by_lookup_key: &InMemoryMapWrite<'_, ResourceLookupKey, ResourceID>,
    lookup_key: &ResourceLookupKey,
    holder: Option<&ResourceID>,
) -> bool {
    ids_by_lookup_key
        .view()
        .get(lookup_key)
        .is_some_and(|existing_id| Some(existing_id) != holder)
        && !ids_by_lookup_key.is_deleted_by_another_transaction(lookup_key)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

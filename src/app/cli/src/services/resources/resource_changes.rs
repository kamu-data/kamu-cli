// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use database_common::PaginationOpts;
use kamu_resources::{ResourceID, ResourceSummaryView, ResourceVisibility};
use kamu_resources_facade::{
    ListResourcesError,
    ResourceFacade,
    ResourceSearchTargets,
    SearchResourcesRequest,
};

use crate::resources::ResourceUpdateTimes;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Finds what changed in a search since it was last read, without reading all
/// of it.
///
/// Searches return live resources by the time of their last update, and deleted
/// ones by the time of their deletion, newest first. So each reading takes the
/// first page of both, and more only until it reaches what it has seen.
///
/// Deletions are always found, whatever the visibility of the search, and so is
/// a resource created and deleted between two readings. A resource that stops
/// matching the search is not reported.
pub(crate) struct ResourceChanges {
    request: SearchResourcesRequest,
    seen: HashMap<ResourceID, ResourceSummaryView>,
    times: ResourceUpdateTimes,
}

impl ResourceChanges {
    const PAGE_SIZE: usize = 25;

    /// Call before the first listing of `request`, so that no change falls in
    /// between, and pass that listing to [`Self::start`]
    pub async fn prepare(
        resource_facade: &dyn ResourceFacade,
        request: SearchResourcesRequest,
    ) -> Result<Self, ListResourcesError> {
        // Shown or not, what is there already is no change when found later
        let is_live_read = request.visibility != ResourceVisibility::DeletedOnly;
        let mut resources = Vec::new();
        for request in request.clone().split_by_target_access() {
            if is_live_read {
                resources.extend(
                    Self::read_first(resource_facade, &request, ResourceVisibility::Active).await?,
                );
            }
            resources.extend(
                Self::read_first(resource_facade, &request, ResourceVisibility::DeletedOnly)
                    .await?,
            );
        }

        let mut changes = Self {
            request,
            seen: HashMap::new(),
            times: ResourceUpdateTimes::starting_with(is_live_read, &resources),
        };
        changes.start(&resources);
        Ok(changes)
    }

    /// Takes what the caller has shown already, which is not a change
    pub fn start(&mut self, resources: &[ResourceSummaryView]) {
        self.times.see(resources);
        for resource in resources {
            self.see(resource);
        }
    }

    /// Reads what may have changed, for [`Self::accept`]. `targets` are the
    /// datasets of the search as they can be read now
    pub async fn read(
        &self,
        resource_facade: &dyn ResourceFacade,
        targets: Option<ResourceSearchTargets>,
    ) -> Result<Vec<ResourceSummaryView>, ListResourcesError> {
        let request = SearchResourcesRequest {
            targets,
            ..self.request.clone()
        };
        let mut latest = Vec::new();
        for request in request.split_by_target_access() {
            latest.extend(self.read_since_seen(resource_facade, &request).await?);
        }
        Ok(latest)
    }

    /// Keeps what did change, the oldest change first
    pub fn accept(&mut self, mut latest: Vec<ResourceSummaryView>) -> Vec<ResourceSummaryView> {
        self.times.see_reading(&latest);
        // Stable: a resource deleted while being read is first found live
        latest.sort_by_key(|resource| resource.updated_at);
        latest.retain(|resource| {
            let is_change = match self.seen.get(&resource.id) {
                Some(seen) => seen != resource && seen.updated_at <= resource.updated_at,
                None => self.times.is_new(resource),
            };
            if is_change {
                self.seen.insert(resource.id, resource.clone());
            }
            is_change
        });
        latest
    }

    /// Reads what was updated or deleted since the last reading, and some before
    async fn read_since_seen(
        &self,
        resource_facade: &dyn ResourceFacade,
        request: &SearchResourcesRequest,
    ) -> Result<Vec<ResourceSummaryView>, ListResourcesError> {
        let mut resources = Vec::new();
        if self.times.is_live_read() {
            resources.extend(
                Self::read_latest(
                    resource_facade,
                    request,
                    ResourceVisibility::Active,
                    self.times.live_read_until(),
                )
                .await?,
            );
        }
        resources.extend(
            Self::read_latest(
                resource_facade,
                request,
                ResourceVisibility::DeletedOnly,
                self.times.deleted_read_until(),
            )
            .await?,
        );
        Ok(resources)
    }

    /// Reads the newest resources and those within the commit lag of them
    async fn read_first(
        resource_facade: &dyn ResourceFacade,
        request: &SearchResourcesRequest,
        visibility: ResourceVisibility,
    ) -> Result<Vec<ResourceSummaryView>, ListResourcesError> {
        let newest_page = Self::read_page(resource_facade, request, visibility, 0).await?;
        let Some(newest) = newest_page.first() else {
            return Ok(Vec::new());
        };
        Self::read_latest(
            resource_facade,
            request,
            visibility,
            Some(ResourceUpdateTimes::before_commit_lag(newest.updated_at)),
        )
        .await
    }

    /// Reads until it gets past the given time, or else everything
    async fn read_latest(
        resource_facade: &dyn ResourceFacade,
        request: &SearchResourcesRequest,
        visibility: ResourceVisibility,
        read_until: Option<DateTime<Utc>>,
    ) -> Result<Vec<ResourceSummaryView>, ListResourcesError> {
        let mut resources = Vec::new();
        for page in 0.. {
            let items = Self::read_page(resource_facade, request, visibility, page).await?;
            let is_last = items.len() < Self::PAGE_SIZE
                || items
                    .last()
                    .is_some_and(|oldest| read_until.is_some_and(|time| oldest.updated_at < time));
            resources.extend(items);
            if is_last {
                break;
            }
        }
        Ok(resources)
    }

    async fn read_page(
        resource_facade: &dyn ResourceFacade,
        request: &SearchResourcesRequest,
        visibility: ResourceVisibility,
        page: usize,
    ) -> Result<Vec<ResourceSummaryView>, ListResourcesError> {
        let response = resource_facade
            .search(SearchResourcesRequest {
                visibility,
                pagination: PaginationOpts::from_page(page, Self::PAGE_SIZE),
                with_total_count: false,
                ..request.clone()
            })
            .await?;
        Ok(response.items)
    }

    fn see(&mut self, resource: &ResourceSummaryView) {
        self.seen.insert(resource.id, resource.clone());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::cmp::Reverse;
    use std::mem::take;
    use std::sync::{Arc, Mutex};

    use kamu_resources::ResourcePhase;
    use kamu_resources_facade::{MockResourceFacade, SearchResourcesResponse};
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::resources::task_summary_view;

    #[tokio::test]
    async fn test_reports_what_appears_changes_and_gets_deleted() {
        let mut server = Server::with([("a", 1), ("b", 2)]);
        let mut changes = server.watch(None).await;
        assert_eq!(server.read_changes(&mut changes).await, [""; 0]);

        server.put("a", 3, ResourcePhase::Failed);
        server.put("new", 4, ResourcePhase::Pending);
        assert_eq!(
            server.read_changes(&mut changes).await,
            ["a Failed", "new Pending"]
        );

        server.put("b", 5, ResourcePhase::Deleting);
        assert_eq!(server.read_changes(&mut changes).await, ["b Deleting"]);
        server.put("b", 6, ResourcePhase::Deleted);
        server.put("short-lived", 7, ResourcePhase::Deleted);
        assert_eq!(
            server.read_changes(&mut changes).await,
            ["b Deleted", "short-lived Deleted"]
        );
        assert_eq!(server.read_changes(&mut changes).await, [""; 0]);
    }

    #[tokio::test]
    async fn test_ignores_history_and_what_the_first_listing_left_out() {
        let mut server = Server::with([("left-out", 1), ("listed", 2)]);
        server.put("history", 3, ResourcePhase::Deleted);
        let mut changes = server.watch(Some(1)).await;
        assert_eq!(server.read_changes(&mut changes).await, [""; 0]);

        server.put("left-out", 4, ResourcePhase::Deleted);
        assert_eq!(
            server.read_changes(&mut changes).await,
            ["left-out Deleted"]
        );
    }

    #[tokio::test]
    async fn test_reports_everything_after_an_empty_listing() {
        let mut server = Server::default();
        let mut changes = server.watch(None).await;

        server.put("a", 1, ResourcePhase::Ready);
        server.put("b", 2, ResourcePhase::Deleted);
        assert_eq!(
            server.read_changes(&mut changes).await,
            ["a Ready", "b Deleted"]
        );
    }

    #[tokio::test]
    async fn test_reports_what_is_committed_late() {
        let mut server = Server::with([("left-out", 98), ("listed", 100)]);
        server.put("history", 100, ResourcePhase::Deleted);
        let mut changes = server.watch(Some(1)).await;

        // With a time before the newest of those seen at the start
        server.put("late", 99, ResourcePhase::Ready);
        server.put("late-deleted", 95, ResourcePhase::Deleted);
        assert_eq!(
            server.read_changes(&mut changes).await,
            ["late-deleted Deleted", "late Ready"]
        );
        assert_eq!(server.read_changes(&mut changes).await, [""; 0]);
    }

    #[tokio::test]
    async fn test_follows_a_target_that_loses_and_regains_access() {
        let mut server = Server::with([("a/task", 1), ("b/task", 2)]);
        server.put("b/history", 3, ResourcePhase::Deleted);
        let both = || Server::targets(&["a", "b"], &[]);
        let only_a = || Server::targets(&["a"], &["b"]);

        for start in [both(), only_a()] {
            let mut server = server.clone();
            let mut changes = server.watch_targets(start).await;
            assert_eq!(server.read_targets(&mut changes, only_a()).await, [""; 0]);

            // Searched for in the caller's own account, as a deleted dataset is
            server.put("a/task", 4, ResourcePhase::Failed);
            server.put("b/task", 5, ResourcePhase::Deleted);
            assert_eq!(
                server.read_targets(&mut changes, only_a()).await,
                ["a/task Failed", "b/task Deleted"]
            );

            server.put("b/new", 6, ResourcePhase::Ready);
            assert_eq!(
                server.read_targets(&mut changes, both()).await,
                ["b/new Ready"]
            );
        }
    }

    #[tokio::test]
    async fn test_reads_only_the_pages_with_changes() {
        // A minute apart, so that the commit lag does not add a page
        let names = (0..500).map(|i| format!("r{i}")).collect::<Vec<_>>();
        let mut server = Server::with(
            (1..)
                .map(|i| i * 60)
                .zip(&names)
                .map(|(t, n)| (n.as_str(), t)),
        );
        let mut changes = server.watch(None).await;

        server.take_request_count();
        assert_eq!(server.read_changes(&mut changes).await, [""; 0]);
        assert_eq!(server.take_request_count(), 2);

        for (i, name) in (1000..).zip(&names[..60]) {
            server.put(name, i * 60, ResourcePhase::Failed);
        }
        assert_eq!(server.read_changes(&mut changes).await.len(), 60);
        // Three pages of live resources, and the one without deleted ones
        assert_eq!(server.take_request_count(), 4);
    }

    #[tokio::test]
    async fn test_stops_reading_a_past_change_of_many_resources() {
        let names = (0..100).map(|i| format!("r{i}")).collect::<Vec<_>>();
        let mut server = Server::with(names.iter().map(|name| (name.as_str(), 100)));
        let mut changes = server.watch(None).await;

        // Some may still be about to be committed
        assert_eq!(server.read_changes(&mut changes).await, [""; 0]);
        server.put("late", 95, ResourcePhase::Ready);
        assert_eq!(server.read_changes(&mut changes).await, ["late Ready"]);
        for _ in 0..8 {
            assert_eq!(server.read_changes(&mut changes).await, [""; 0]);
        }

        server.take_request_count();
        server.put("r1", 101, ResourcePhase::Failed);
        assert_eq!(server.read_changes(&mut changes).await, ["r1 Failed"]);
        assert_eq!(server.take_request_count(), 2);
    }

    /// Answers searches in the order a server does
    #[derive(Clone, Default)]
    struct Server {
        resources: HashMap<String, ResourceSummaryView>,
        request_count: Arc<Mutex<usize>>,
    }

    impl Server {
        fn with<'a>(resources: impl IntoIterator<Item = (&'a str, i64)>) -> Self {
            let mut server = Self::default();
            for (name, updated_at) in resources {
                server.put(name, updated_at, ResourcePhase::Ready);
            }
            server
        }

        /// `name` may be preceded by a target
        fn put(&mut self, name: &str, updated_at: i64, phase: ResourcePhase) {
            let (target, resource_name) = match name.split_once('/') {
                Some((target, resource_name)) => (Some(target.to_owned()), resource_name),
                None => (None, name),
            };
            let mut resource = task_summary_view(resource_name, updated_at, phase);
            resource.description = target;
            if let Some(previous) = self.resources.get(name) {
                resource.id = previous.id;
            }
            self.resources.insert(name.to_owned(), resource);
        }

        fn facade(&self) -> MockResourceFacade {
            let mut resources = self.resources.values().cloned().collect::<Vec<_>>();
            resources.sort_by_key(|resource| Reverse(resource.updated_at));
            let request_count = self.request_count.clone();

            let mut facade = MockResourceFacade::new();
            facade.expect_search().returning(move |request| {
                assert!(!request.with_total_count);
                *request_count.lock().unwrap() += 1;
                let only_deleted = request.visibility == ResourceVisibility::DeletedOnly;
                let matching = resources
                    .iter()
                    .filter(|resource| resource.is_deletion_requested() == only_deleted)
                    .filter(|resource| Self::has_target(resource, request.targets.as_ref()))
                    .cloned()
                    .collect::<Vec<_>>();
                Ok(SearchResourcesResponse {
                    total_count: None,
                    items: matching
                        .into_iter()
                        .skip(request.pagination.offset)
                        .take(request.pagination.limit)
                        .collect(),
                })
            });
            facade
        }

        async fn watch(&self, max_results: Option<usize>) -> ResourceChanges {
            let facade = self.facade();
            let request = SearchResourcesRequest {
                with_total_count: false,
                ..SearchResourcesRequest::new(
                    Vec::new(),
                    PaginationOpts::from_max_results(max_results.unwrap_or(1000)),
                )
            };
            let mut changes = ResourceChanges::prepare(&facade, request.clone())
                .await
                .unwrap();
            changes.start(&facade.search(request).await.unwrap().items);
            changes
        }

        async fn watch_targets(&self, targets: ResourceSearchTargets) -> ResourceChanges {
            let request = SearchResourcesRequest {
                targets: Some(targets),
                ..SearchResourcesRequest::new(Vec::new(), PaginationOpts::from_max_results(1000))
            };
            ResourceChanges::prepare(&self.facade(), request)
                .await
                .unwrap()
        }

        fn dataset_id(name: &str) -> odf::DatasetID {
            odf::DatasetID::new_seeded_ed25519(name.as_bytes())
        }

        fn targets(readable: &[&str], unreadable: &[&str]) -> ResourceSearchTargets {
            ResourceSearchTargets {
                readable: readable
                    .iter()
                    .map(|name| {
                        odf::DatasetHandle::new(
                            Self::dataset_id(name),
                            odf::DatasetAlias::new(None, name.parse().unwrap()),
                            odf::DatasetKind::Root,
                        )
                    })
                    .collect(),
                unreadable_ids: unreadable
                    .iter()
                    .map(|name| Self::dataset_id(name))
                    .collect(),
            }
        }

        /// The description of a resource names its target
        fn has_target(
            resource: &ResourceSummaryView,
            targets: Option<&ResourceSearchTargets>,
        ) -> bool {
            targets.is_none_or(|targets| {
                // The access rules refuse such a search in another account
                assert!(targets.readable.is_empty() || targets.unreadable_ids.is_empty());
                let id = resource.description.as_deref().map(Self::dataset_id);
                targets
                    .dataset_ids()
                    .any(|target| Some(target) == id.as_ref())
            })
        }

        /// Name and phase of each change
        async fn read_changes(&self, changes: &mut ResourceChanges) -> Vec<String> {
            self.read(changes, None).await
        }

        async fn read_targets(
            &self,
            changes: &mut ResourceChanges,
            targets: ResourceSearchTargets,
        ) -> Vec<String> {
            self.read(changes, Some(targets)).await
        }

        async fn read(
            &self,
            changes: &mut ResourceChanges,
            targets: Option<ResourceSearchTargets>,
        ) -> Vec<String> {
            let reading = changes.read(&self.facade(), targets).await.unwrap();
            changes
                .accept(reading)
                .into_iter()
                .map(|resource| {
                    let phase = resource.status.unwrap().phase.unwrap();
                    match resource.description {
                        Some(target) => format!("{target}/{} {phase}", resource.name),
                        None => format!("{} {phase}", resource.name),
                    }
                })
                .collect()
        }

        fn take_request_count(&self) -> usize {
            take(&mut self.request_count.lock().unwrap())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

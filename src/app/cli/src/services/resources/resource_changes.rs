// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use database_common::PaginationOpts;
use kamu_resources::{ResourceID, ResourceSummaryView, ResourceVisibility};
use kamu_resources_facade::{ListResourcesError, ResourceFacade, SearchResourcesRequest};

use crate::resources::{CurrentTargets, ResourceUpdateTimes};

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
/// matching the search is not reported. One that starts matching along with its
/// target dataset is, though it did not change itself.
pub(crate) struct ResourceChanges {
    request: SearchResourcesRequest,
    seen: HashMap<ResourceID, ResourceSummaryView>,
    times: ResourceUpdateTimes,
    /// The target datasets that the last reading could read
    known_targets: HashSet<odf::DatasetID>,
    joining: Option<JoiningTargets>,
}

impl ResourceChanges {
    const PAGE_SIZE: usize = 25;

    /// Call before the first listing of `request`, so that no change falls in
    /// between, and pass that listing to [`Self::start`]
    pub async fn prepare(
        resource_facade: &dyn ResourceFacade,
        request: SearchResourcesRequest,
        current_targets: Option<&CurrentTargets>,
    ) -> Result<Self, ListResourcesError> {
        // Shown or not, what is there already is no change when found later
        let is_live_read = request.visibility != ResourceVisibility::DeletedOnly;
        let mut resources = Vec::new();
        for request in CurrentTargets::searches(current_targets, &request) {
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
            known_targets: current_targets
                .map(CurrentTargets::readable_ids)
                .unwrap_or_default(),
            joining: None,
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

    /// Reads what may have changed, for [`Self::accept`]. `current_targets` are
    /// there if the search has targets
    pub async fn read(
        &self,
        resource_facade: &dyn ResourceFacade,
        current_targets: Option<CurrentTargets>,
    ) -> Result<ResourceChangesReading, ListResourcesError> {
        let added_ids = current_targets
            .as_ref()
            .map(|targets| &targets.readable_ids() - &self.known_targets)
            .unwrap_or_default();
        let is_joining = |id: &odf::DatasetID| {
            self.joining
                .as_ref()
                .is_some_and(|joining| joining.ids.contains(id))
        };

        let requests = match &current_targets {
            // Even then one search is sent: a caller whose token expired finds
            // no target, and only the search tells them why
            Some(targets) if targets.is_empty() => {
                CurrentTargets::searches(Some(targets), &self.request)
            }
            Some(_) | None => self.requests(current_targets.as_ref(), |id| {
                !is_joining(id) && !added_ids.contains(id)
            }),
        };
        let mut latest = Vec::new();
        for request in requests {
            latest.extend(Self::read_since(resource_facade, &request, &self.times).await?);
        }

        let mut joining = Vec::new();
        if let (Some(targets), Some(JoiningTargets { times, .. })) =
            (&current_targets, &self.joining)
        {
            for request in self.requests(Some(targets), is_joining) {
                joining.extend(Self::read_since(resource_facade, &request, times).await?);
            }
        }

        let mut added = Vec::new();
        let mut added_deletions = Vec::new();
        if !added_ids.is_empty() {
            for request in self.requests(current_targets.as_ref(), |id| added_ids.contains(id)) {
                // Deletions first, as before the first listing
                added_deletions.extend(
                    Self::read_first(resource_facade, &request, ResourceVisibility::DeletedOnly)
                        .await?,
                );
                added.extend(
                    Self::read_latest(resource_facade, &request, request.visibility, None).await?,
                );
            }
        }

        Ok(ResourceChangesReading {
            latest,
            joining,
            added,
            added_deletions,
            added_ids,
            current_targets,
        })
    }

    /// Keeps what did change, the oldest change first
    pub fn accept(&mut self, reading: ResourceChangesReading) -> Vec<ResourceSummaryView> {
        let ResourceChangesReading {
            latest,
            joining,
            added,
            added_deletions,
            added_ids,
            current_targets,
        } = reading;

        let mut changed = Vec::new();
        for (is_new, resource) in Self::take_reading(&mut self.times, latest) {
            self.accept_if(is_new, resource, &mut changed);
        }

        if let Some(JoiningTargets { mut times, .. }) = self.joining.take() {
            for (is_new, resource) in Self::take_reading(&mut times, joining) {
                self.accept_if(is_new, resource, &mut changed);
            }
            self.times.merge(times);
        }

        if !added_ids.is_empty() {
            self.joining = Some(JoiningTargets {
                ids: added_ids,
                times: ResourceUpdateTimes::starting_with(
                    self.times.is_live_read(),
                    added.iter().chain(&added_deletions),
                ),
            });
        }
        for resource in added {
            self.accept_if(true, resource, &mut changed);
        }
        // What was deleted before its target was added is history, unless it was
        // seen live
        for resource in added_deletions {
            if self.seen.contains_key(&resource.id) {
                self.accept_if(false, resource, &mut changed);
            } else {
                self.see(&resource);
            }
        }

        self.known_targets = current_targets
            .as_ref()
            .map(CurrentTargets::readable_ids)
            .unwrap_or_default();
        changed.sort_by_key(|resource| resource.updated_at);
        changed
    }

    /// The searches for the resources of the selected targets, or the only one
    /// if the search has no targets
    fn requests(
        &self,
        current_targets: Option<&CurrentTargets>,
        is_selected: impl Fn(&odf::DatasetID) -> bool,
    ) -> Vec<SearchResourcesRequest> {
        match current_targets {
            Some(targets) => targets.narrow(&self.request, is_selected),
            None => vec![self.request.clone()],
        }
    }

    /// Takes a resource that differs from what was seen of it, or is seen for
    /// the first time and `is_new`
    fn accept_if(
        &mut self,
        is_new: bool,
        resource: ResourceSummaryView,
        changed: &mut Vec<ResourceSummaryView>,
    ) {
        let is_change = match self.seen.get(&resource.id) {
            Some(seen) => *seen != resource && seen.updated_at <= resource.updated_at,
            None => is_new,
        };
        if is_change {
            self.see(&resource);
            changed.push(resource);
        }
    }

    /// Orders what a reading found, and tells whether each would be new if it was
    /// not seen yet
    fn take_reading(
        times: &mut ResourceUpdateTimes,
        mut latest: Vec<ResourceSummaryView>,
    ) -> Vec<(bool, ResourceSummaryView)> {
        times.see_reading(&latest);
        // Stable: a resource deleted while being read is first found live
        latest.sort_by_key(|resource| resource.updated_at);
        latest
            .into_iter()
            .map(|resource| (times.is_new(&resource), resource))
            .collect()
    }

    /// Reads what was updated or deleted since `times`, and some before
    async fn read_since(
        resource_facade: &dyn ResourceFacade,
        request: &SearchResourcesRequest,
        times: &ResourceUpdateTimes,
    ) -> Result<Vec<ResourceSummaryView>, ListResourcesError> {
        let mut resources = Vec::new();
        if times.is_live_read() {
            resources.extend(
                Self::read_latest(
                    resource_facade,
                    request,
                    ResourceVisibility::Active,
                    times.live_read_until(),
                )
                .await?,
            );
        }
        resources.extend(
            Self::read_latest(
                resource_facade,
                request,
                ResourceVisibility::DeletedOnly,
                times.deleted_read_until(),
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

/// Target datasets that started matching with the last reading.
///
/// Their history may be newer than what that reading found of the other
/// targets, so they keep their own times until the others are read once more.
struct JoiningTargets {
    ids: HashSet<odf::DatasetID>,
    times: ResourceUpdateTimes,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What one reading found, changed or not
pub(crate) struct ResourceChangesReading {
    /// Of a search without targets, or of the targets neither `joining` nor
    /// `added`
    latest: Vec<ResourceSummaryView>,
    /// Of the targets added by the reading before
    joining: Vec<ResourceSummaryView>,
    /// The listing of the targets added since
    added: Vec<ResourceSummaryView>,
    /// The latest deletions of the targets added since
    added_deletions: Vec<ResourceSummaryView>,
    added_ids: HashSet<odf::DatasetID>,
    current_targets: Option<CurrentTargets>,
}

impl ResourceChangesReading {
    /// The targets given by name that could not be found
    pub fn missing_targets(&self) -> &[odf::DatasetRef] {
        self.current_targets
            .as_ref()
            .map_or(&[], CurrentTargets::missing)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::cmp::Reverse;
    use std::mem::take;
    use std::sync::{Arc, Mutex};

    use kamu::UnreadableDatasets;
    use kamu_resources::ResourcePhase;
    use kamu_resources_facade::{
        MockResourceFacade,
        ResourceSearchTargets,
        SearchResourcesResponse,
    };
    use pretty_assertions::{assert_eq, assert_ne};

    use super::*;
    use crate::resources::{ReadableTargets, task_summary_view};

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
    async fn test_reports_what_an_added_target_brings_in() {
        let mut server = Server::with([("a/task", 1000)]);
        server.put("b/old", 1, ResourcePhase::Ready);
        server.put("b/history", 2000, ResourcePhase::Deleted);
        let mut changes = server.watch_targets(&["a"]).await;
        assert_eq!(server.read_targets(&mut changes, &["a"]).await, [""; 0]);

        // Found despite its time, and its deleted resources are no news
        server.put("a/new", 2001, ResourcePhase::Ready);
        assert_eq!(
            server.read_targets(&mut changes, &["a", "b"]).await,
            ["b/old Ready", "a/new Ready"]
        );
        assert_eq!(
            server.read_targets(&mut changes, &["a", "b"]).await,
            [""; 0]
        );

        // What happens to a lost target shows once it is back
        server.put("b/old", 2002, ResourcePhase::Deleted);
        server.put("a/new", 2003, ResourcePhase::Failed);
        assert_eq!(
            server.read_targets(&mut changes, &["a"]).await,
            ["a/new Failed"]
        );
        assert_eq!(
            server.read_targets(&mut changes, &["a", "b"]).await,
            ["b/old Deleted"]
        );
    }

    #[tokio::test]
    async fn test_an_added_target_hides_no_deletions_of_others() {
        let mut server = Server::with([("a/task", 100)]);
        server.put("a/history", 100, ResourcePhase::Deleted);
        for i in 0..30 {
            server.put(&format!("b/{i}"), 2000 + i * 60, ResourcePhase::Deleted);
        }
        let mut changes = server.watch_targets(&["a"]).await;
        assert_eq!(
            server.read_targets(&mut changes, &["a", "b"]).await,
            [""; 0]
        );

        // Committed after the reading got to `a`, and before it got to `b`
        server.put("a/missed", 1000, ResourcePhase::Deleted);
        server.put("b/new", 4000, ResourcePhase::Deleted);
        assert_eq!(
            server.read_targets(&mut changes, &["a", "b"]).await,
            ["a/missed Deleted", "b/new Deleted"]
        );
        for _ in 0..2 {
            assert_eq!(
                server.read_targets(&mut changes, &["a", "b"]).await,
                [""; 0]
            );
        }
    }

    #[tokio::test]
    async fn test_reads_on_when_a_target_given_by_id_gets_unreadable() {
        let mut server = Server::with([("a/task", 1), ("b/task", 2)]);
        let mut changes = server.watch_targets(&["a", "b"]).await;

        server.put("a/task", 3, ResourcePhase::Failed);
        server.put("b/task", 4, ResourcePhase::Deleted);
        let targets = Server::targets(&["a"], &["b"]);
        assert_eq!(
            server.read(&mut changes, Some(targets)).await,
            ["a/task Failed", "b/task Deleted"]
        );
    }

    #[tokio::test]
    async fn test_starts_with_a_target_given_by_id_unreadable() {
        let mut server = Server::with([("a/task", 1), ("b/task", 2)]);
        server.put("b/history", 3, ResourcePhase::Deleted);
        let targets = || Some(Server::targets(&["a"], &["b"]));
        let mut changes = server.watch_current(targets().unwrap()).await;
        assert_eq!(server.read(&mut changes, targets()).await, [""; 0]);

        server.put("a/task", 4, ResourcePhase::Failed);
        server.put("b/task", 5, ResourcePhase::Deleted);
        assert_eq!(
            server.read(&mut changes, targets()).await,
            ["a/task Failed", "b/task Deleted"]
        );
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

    #[tokio::test]
    async fn test_asks_the_server_even_when_no_target_is_found() {
        let server = Server::with([("a/task", 1)]);
        let mut changes = server.watch_targets(&["a"]).await;

        server.take_request_count();
        assert_eq!(server.read_targets(&mut changes, &[]).await, [""; 0]);
        assert_ne!(server.take_request_count(), 0);
    }

    /// Answers searches in the order a server does
    #[derive(Default)]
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
            let mut changes = ResourceChanges::prepare(&facade, request.clone(), None)
                .await
                .unwrap();
            changes.start(&facade.search(request).await.unwrap().items);
            changes
        }

        async fn watch_targets(&self, datasets: &[&str]) -> ResourceChanges {
            self.watch_current(Self::targets(datasets, &[])).await
        }

        async fn watch_current(&self, targets: CurrentTargets) -> ResourceChanges {
            let request =
                SearchResourcesRequest::new(Vec::new(), PaginationOpts::from_max_results(1000));
            ResourceChanges::prepare(&self.facade(), request, Some(&targets))
                .await
                .unwrap()
        }

        fn dataset_id(name: &str) -> odf::DatasetID {
            odf::DatasetID::new_seeded_ed25519(name.as_bytes())
        }

        fn targets(readable: &[&str], unreadable: &[&str]) -> CurrentTargets {
            let handles = readable
                .iter()
                .map(|name| {
                    odf::DatasetHandle::new(
                        Self::dataset_id(name),
                        odf::DatasetAlias::new(None, name.parse().unwrap()),
                        odf::DatasetKind::Root,
                    )
                })
                .collect();
            CurrentTargets::new(
                ReadableTargets::Local(handles),
                UnreadableDatasets {
                    ids: unreadable
                        .iter()
                        .map(|name| Self::dataset_id(name))
                        .collect(),
                    missing: Vec::new(),
                },
            )
        }

        /// The description of a resource names its target
        fn has_target(
            resource: &ResourceSummaryView,
            targets: Option<&ResourceSearchTargets>,
        ) -> bool {
            match targets {
                None => true,
                Some(ResourceSearchTargets::Resolved {
                    readable,
                    unreadable_ids,
                }) => {
                    // The access rules refuse such a search in another account
                    assert!(readable.is_empty() || unreadable_ids.is_empty());
                    let id = resource.description.as_deref().map(Self::dataset_id);
                    readable
                        .iter()
                        .map(|handle| &handle.id)
                        .chain(unreadable_ids)
                        .any(|target_id| Some(target_id) == id.as_ref())
                }
                Some(ResourceSearchTargets::Remote(_)) => unreachable!(),
            }
        }

        /// Name and phase of each change
        async fn read_changes(&self, changes: &mut ResourceChanges) -> Vec<String> {
            self.read(changes, None).await
        }

        async fn read_targets(
            &self,
            changes: &mut ResourceChanges,
            datasets: &[&str],
        ) -> Vec<String> {
            self.read(changes, Some(Self::targets(datasets, &[]))).await
        }

        async fn read(
            &self,
            changes: &mut ResourceChanges,
            targets: Option<CurrentTargets>,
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

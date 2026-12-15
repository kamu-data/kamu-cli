// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use chrono::{DateTime, TimeDelta, Utc};
use database_common::PaginationOpts;
use kamu_resources::{ResourceID, ResourceSummaryView, ResourceVisibility};
use kamu_resources_facade::{ListResourcesError, ResourceFacade, SearchResourcesRequest};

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
pub struct ResourceChanges {
    request: SearchResourcesRequest,
    seen: HashMap<ResourceID, ResourceSummaryView>,
    live: UpdateTimes,
    deleted: UpdateTimes,
}

impl ResourceChanges {
    const PAGE_SIZE: usize = 25;

    /// An update is committed some time after the time it carries, so a later
    /// reading may find one older than the newest seen
    const COMMIT_LAG: TimeDelta = TimeDelta::seconds(10);

    /// Call before the first listing of `request`, so that no deletion falls in
    /// between, and pass that listing to [`Self::start`]
    pub async fn prepare(
        resource_facade: &dyn ResourceFacade,
        request: SearchResourcesRequest,
    ) -> Result<Self, ListResourcesError> {
        let mut changes = Self {
            request,
            seen: HashMap::new(),
            live: UpdateTimes::default(),
            deleted: UpdateTimes::default(),
        };
        let latest_deletions = changes
            .read_page(resource_facade, ResourceVisibility::DeletedOnly, 0)
            .await?;
        changes.start(&latest_deletions);
        Ok(changes)
    }

    /// Takes what the caller has shown already, which is not a change
    pub fn start(&mut self, resources: &[ResourceSummaryView]) {
        for resource in resources {
            self.see(resource);
        }
        self.live.start();
        self.deleted.start();
    }

    /// Reads what may have changed, for [`Self::accept`]
    pub async fn read(
        &self,
        resource_facade: &dyn ResourceFacade,
    ) -> Result<Vec<ResourceSummaryView>, ListResourcesError> {
        let mut resources = Vec::new();
        if self.request.visibility != ResourceVisibility::DeletedOnly {
            self.read_latest(
                resource_facade,
                ResourceVisibility::Active,
                self.live.newest,
                &mut resources,
            )
            .await?;
        }
        self.read_latest(
            resource_facade,
            ResourceVisibility::DeletedOnly,
            self.deleted.newest,
            &mut resources,
        )
        .await?;
        Ok(resources)
    }

    /// Keeps what did change, the oldest change first
    pub fn accept(&mut self, mut resources: Vec<ResourceSummaryView>) -> Vec<ResourceSummaryView> {
        // Stable: a resource deleted while being read is first found live
        resources.sort_by_key(|resource| resource.updated_at);
        resources.retain(|resource| {
            let is_change = match self.seen.get(&resource.id) {
                Some(seen) => seen != resource && seen.updated_at <= resource.updated_at,
                // One updated before the start was left out of the first listing
                None => self
                    .times_of(resource)
                    .started_at
                    .is_none_or(|started_at| resource.updated_at > started_at),
            };
            if is_change {
                self.see(resource);
            }
            is_change
        });
        resources
    }

    async fn read_latest(
        &self,
        resource_facade: &dyn ResourceFacade,
        visibility: ResourceVisibility,
        newest_seen: Option<DateTime<Utc>>,
        resources: &mut Vec<ResourceSummaryView>,
    ) -> Result<(), ListResourcesError> {
        for page in 0.. {
            let items = self.read_page(resource_facade, visibility, page).await?;
            let reached_seen = items.len() < Self::PAGE_SIZE
                || items.last().is_some_and(|oldest| {
                    newest_seen.is_some_and(|seen| oldest.updated_at < seen - Self::COMMIT_LAG)
                });
            resources.extend(items);
            if reached_seen {
                break;
            }
        }
        Ok(())
    }

    async fn read_page(
        &self,
        resource_facade: &dyn ResourceFacade,
        visibility: ResourceVisibility,
        page: usize,
    ) -> Result<Vec<ResourceSummaryView>, ListResourcesError> {
        let response = resource_facade
            .search(SearchResourcesRequest {
                visibility,
                pagination: PaginationOpts::from_page(page, Self::PAGE_SIZE),
                ..self.request.clone()
            })
            .await?;
        Ok(response.items)
    }

    fn see(&mut self, resource: &ResourceSummaryView) {
        let times = if resource.is_deletion_requested() {
            &mut self.deleted
        } else {
            &mut self.live
        };
        times.newest = times.newest.max(Some(resource.updated_at));
        self.seen.insert(resource.id, resource.clone());
    }

    fn times_of(&self, resource: &ResourceSummaryView) -> &UpdateTimes {
        if resource.is_deletion_requested() {
            &self.deleted
        } else {
            &self.live
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// All by the server's clock
#[derive(Default)]
struct UpdateTimes {
    newest: Option<DateTime<Utc>>,
    /// The newest one when the watch started; `None` if there was nothing
    started_at: Option<DateTime<Utc>>,
}

impl UpdateTimes {
    fn start(&mut self) {
        self.started_at = self.newest;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::cmp::Reverse;
    use std::mem::take;
    use std::sync::{Arc, Mutex};

    use kamu_resources::{ResourcePhase, ResourceStatusSummaryView};
    use kamu_resources_facade::{MockResourceFacade, SearchResourcesResponse};
    use pretty_assertions::assert_eq;

    use super::*;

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

        fn put(&mut self, name: &str, updated_at: i64, phase: ResourcePhase) {
            let updated_at = DateTime::from_timestamp(updated_at, 0).unwrap();
            let id = self.resources.get(name).map_or_else(
                || ResourceID::new(uuid::Uuid::new_v4()),
                |resource| resource.id,
            );
            self.resources.insert(
                name.to_owned(),
                ResourceSummaryView {
                    schema: odf::metadata::tasks::Task::type_uri().clone(),
                    id,
                    name: name.parse().unwrap(),
                    description: None,
                    generation: 1,
                    created_at: updated_at,
                    updated_at,
                    status: Some(ResourceStatusSummaryView {
                        phase: Some(phase),
                        observed_generation: None,
                        observed_at: None,
                        reconciled_generation: None,
                        reconciled_at: None,
                    }),
                    list_values: Vec::new(),
                },
            );
        }

        fn facade(&self) -> MockResourceFacade {
            let mut resources = self.resources.values().cloned().collect::<Vec<_>>();
            resources.sort_by_key(|resource| Reverse(resource.updated_at));
            let request_count = self.request_count.clone();

            let mut facade = MockResourceFacade::new();
            facade.expect_search().returning(move |request| {
                *request_count.lock().unwrap() += 1;
                let only_deleted = request.visibility == ResourceVisibility::DeletedOnly;
                let matching = resources
                    .iter()
                    .filter(|resource| resource.is_deletion_requested() == only_deleted)
                    .cloned()
                    .collect::<Vec<_>>();
                Ok(SearchResourcesResponse {
                    total_count: matching.len(),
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
            let request = SearchResourcesRequest::new(
                Vec::new(),
                PaginationOpts::from_max_results(max_results.unwrap_or(1000)),
            );
            let mut changes = ResourceChanges::prepare(&facade, request.clone())
                .await
                .unwrap();
            changes.start(&facade.search(request).await.unwrap().items);
            changes
        }

        /// Name and phase of each change
        async fn read_changes(&self, changes: &mut ResourceChanges) -> Vec<String> {
            let resources = changes.read(&self.facade()).await.unwrap();
            changes
                .accept(resources)
                .into_iter()
                .map(|resource| {
                    let phase = resource.status.unwrap().phase.unwrap();
                    format!("{} {phase}", resource.name)
                })
                .collect()
        }

        fn take_request_count(&self) -> usize {
            take(&mut self.request_count.lock().unwrap())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::{Ordering, Reverse};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::{PaginationOpts, collect_all_pages};
use kamu_resources::{
    ResourceID,
    ResourcePhase,
    ResourceRef,
    ResourceSummaryView,
    ResourceVisibility,
};
use kamu_resources_facade::{ResourceFacade, SearchResourcesRequest, SpecViewOpts};

use crate::CLIError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct ResourceListing {
    resource_facade: Arc<dyn ResourceFacade>,
    visibility: ResourceVisibility,
    max_results: Option<NonZeroUsize>,
}

impl ResourceListing {
    pub const PAGE_SIZE: usize = 100;

    pub fn new(
        resource_facade: Arc<dyn ResourceFacade>,
        visibility: ResourceVisibility,
        max_results: Option<NonZeroUsize>,
    ) -> Self {
        Self {
            resource_facade,
            visibility,
            max_results,
        }
    }

    /// Loads what the searches of one request find, as a single search would
    /// return it, but with the live resources by name
    pub async fn load(
        &self,
        searches: &[SearchResourcesRequest],
    ) -> Result<Vec<ResourceSummaryView>, CLIError> {
        let mut resources = Vec::new();
        for request in searches {
            resources.extend(self.load_search(request).await?);
        }
        if searches.len() > 1 {
            self.sort_as_one_search(&mut resources).await?;
            if let Some(max_results) = self.max_results {
                resources.truncate(max_results.get());
            }
        }

        // A listing of deleted resources runs newest deletion first, so only
        // the live ones, which precede them, are sorted by name.
        let sorted_count = if self.visibility.includes_deleted() {
            resources
                .iter()
                .take_while(|resource| !resource.is_deletion_requested())
                .count()
        } else {
            resources.len()
        };

        resources[..sorted_count].sort_by(Self::compare_by_name);
        Ok(resources)
    }

    /// By name, then type; under one name the live resource comes before those
    /// being deleted.
    fn compare_by_name(lhs: &ResourceSummaryView, rhs: &ResourceSummaryView) -> Ordering {
        lhs.name
            .cmp(&rhs.name)
            .then_with(|| lhs.schema.cmp(&rhs.schema))
            .then_with(|| {
                lhs.is_deletion_requested()
                    .cmp(&rhs.is_deletion_requested())
            })
            .then_with(|| lhs.id.to_string().cmp(&rhs.id.to_string()))
    }

    async fn load_search(
        &self,
        request: &SearchResourcesRequest,
    ) -> Result<Vec<ResourceSummaryView>, CLIError> {
        let search = async |pagination| {
            let response = self
                .resource_facade
                .search(SearchResourcesRequest {
                    pagination,
                    ..request.clone()
                })
                .await?;
            Ok::<_, CLIError>(response.items)
        };

        if let Some(max_results) = self.max_results {
            search(PaginationOpts::from_max_results(max_results.get())).await
        } else {
            collect_all_pages(Self::PAGE_SIZE, search).await
        }
    }

    /// Sorts merged results the way the server sorts those of one search:
    /// deleted resources, if included, go last by the time of their deletion, or
    /// of its request while it is in progress
    async fn sort_as_one_search(
        &self,
        resources: &mut [ResourceSummaryView],
    ) -> Result<(), CLIError> {
        let includes_deleted = self.visibility.includes_deleted();
        let request_times = if includes_deleted {
            self.find_deletion_request_times(resources).await?
        } else {
            HashMap::new()
        };

        resources.sort_by_key(|resource| {
            // Completing a deletion is the last update of a resource
            let deletion_time = (includes_deleted && resource.is_deletion_requested()).then(|| {
                request_times
                    .get(&resource.id)
                    .copied()
                    .unwrap_or(resource.updated_at)
            });
            (
                deletion_time.map(Reverse),
                Reverse(resource.updated_at),
                Reverse(resource.id),
            )
        });
        Ok(())
    }

    /// Covers the resources still being deleted. One that can no longer be read
    /// is left out: the times only order a listing
    async fn find_deletion_request_times(
        &self,
        resources: &[ResourceSummaryView],
    ) -> Result<HashMap<ResourceID, DateTime<Utc>>, CLIError> {
        let deleting_refs = resources
            .iter()
            .filter(|resource| {
                resource.status.as_ref().and_then(|status| status.phase)
                    == Some(ResourcePhase::Deleting)
            })
            .map(|resource| ResourceRef {
                id: Some(resource.id),
                r#type: Some(resource.schema.clone().into()),
                ..Default::default()
            })
            .collect::<Vec<_>>();

        let mut request_times = HashMap::new();
        for refs in deleting_refs.chunks(Self::PAGE_SIZE) {
            let response = self
                .resource_facade
                .get(
                    refs.to_vec(),
                    SpecViewOpts::ENCRYPTED,
                    ResourceVisibility::DeletedOnly,
                )
                .await?;
            request_times.extend(response.successes.into_iter().filter_map(|success| {
                let headers = success.item.headers;
                Some((headers.id, headers.deletion_requested_at?))
            }));
        }
        Ok(request_times)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use kamu_resources::{
        Resource,
        ResourceHeaders,
        ResourceHeadersExt,
        ResourceIDNotFoundError,
        new_pending_resource_status,
    };
    use kamu_resources_facade::{
        BatchResourceProblem,
        BatchResourceResponse,
        BatchResourceSuccess,
        MockResourceFacade,
        SearchResourcesResponse,
    };
    use pretty_assertions::assert_eq;
    use uuid::Uuid;

    use super::*;
    use crate::resources::task_summary_view;

    #[tokio::test]
    async fn test_merged_searches_are_cut_off_as_a_single_one() {
        use ResourceVisibility::{DeletedOnly, IncludeDeleted, IncludeDeleting};

        // The deletion of one was requested long before its last update
        let deletion_requested_at = Some(20);
        for (visibility, deletion_requested_at, expected) in [
            (IncludeDeleted, deletion_requested_at, ["live", "deleted"]),
            (DeletedOnly, deletion_requested_at, ["deleted", "deleting"]),
            // By the last update, as the time of the request is not known
            (IncludeDeleted, None, ["live", "deleting"]),
            (IncludeDeleting, None, ["deleting", "fresh"]),
        ] {
            let searches = match visibility {
                IncludeDeleted => [
                    vec![
                        task_summary_view("live", 10, ResourcePhase::Ready),
                        ListingHarness::deleting(),
                    ],
                    vec![task_summary_view("deleted", 50, ResourcePhase::Deleted)],
                ],
                DeletedOnly => [
                    vec![ListingHarness::deleting()],
                    vec![task_summary_view("deleted", 50, ResourcePhase::Deleted)],
                ],
                IncludeDeleting | ResourceVisibility::Active => [
                    vec![
                        ListingHarness::deleting(),
                        task_summary_view("live", 10, ResourcePhase::Ready),
                    ],
                    vec![task_summary_view("fresh", 50, ResourcePhase::Ready)],
                ],
            };
            let names = ListingHarness::new(searches, deletion_requested_at)
                .load(visibility)
                .await;
            assert_eq!(names, expected, "{visibility:?} {deletion_requested_at:?}");
        }
    }

    #[test]
    fn test_live_resource_is_listed_before_those_being_deleted_under_its_name() {
        // The ids would order them the other way round
        let with_id = |id, view| ResourceSummaryView {
            id: ResourceID::new(Uuid::from_u128(id)),
            ..view
        };
        let mut resources = [
            with_id(1, task_summary_view("b", 0, ResourcePhase::Deleting)),
            with_id(2, task_summary_view("b", 0, ResourcePhase::Ready)),
            with_id(3, task_summary_view("a", 0, ResourcePhase::Deleting)),
        ];

        resources.sort_by(ResourceListing::compare_by_name);

        assert_eq!(
            resources
                .iter()
                .map(|resource| (
                    resource.name.as_str(),
                    resource.status.as_ref().unwrap().phase.unwrap()
                ))
                .collect::<Vec<_>>(),
            [
                ("a", ResourcePhase::Deleting),
                ("b", ResourcePhase::Ready),
                ("b", ResourcePhase::Deleting)
            ]
        );
    }

    struct ListingHarness {
        facade: MockResourceFacade,
    }

    impl ListingHarness {
        /// The node answers two searches, then says when the deletion of
        /// a resource was requested, if it finds it
        fn new(
            searches: [Vec<ResourceSummaryView>; 2],
            deletion_requested_at: Option<i64>,
        ) -> Self {
            let responses = Mutex::new(VecDeque::from(searches));
            let mut facade = MockResourceFacade::new();
            facade.expect_search().times(2).returning(move |_| {
                Ok(SearchResourcesResponse {
                    total_count: None,
                    items: responses.lock().unwrap().pop_front().unwrap(),
                })
            });
            facade.expect_get().returning(move |refs, _, _| {
                let [resource_ref] = refs.as_slice() else {
                    panic!("only one resource is being deleted: {refs:?}");
                };
                let id = resource_ref.id.unwrap();
                Ok(match deletion_requested_at {
                    Some(requested_at) => BatchResourceResponse {
                        successes: vec![BatchResourceSuccess {
                            request_index: 0,
                            item: Self::resource(id, requested_at),
                        }],
                        problems: Vec::new(),
                    },
                    None => BatchResourceResponse {
                        successes: Vec::new(),
                        problems: vec![BatchResourceProblem {
                            request_index: 0,
                            error: ResourceIDNotFoundError(id).into(),
                        }],
                    },
                })
            });
            Self { facade }
        }

        /// Names of the first two resources
        async fn load(self, visibility: ResourceVisibility) -> Vec<String> {
            let request = SearchResourcesRequest::new(Vec::new(), PaginationOpts::from_page(0, 1));
            ResourceListing::new(Arc::new(self.facade), visibility, NonZeroUsize::new(2))
                .load(&[request.clone(), request])
                .await
                .unwrap()
                .into_iter()
                .map(|resource| resource.name.to_string())
                .collect()
        }

        fn deleting() -> ResourceSummaryView {
            task_summary_view("deleting", 90, ResourcePhase::Deleting)
        }

        fn resource(id: ResourceID, deletion_requested_at: i64) -> Resource {
            let account = odf::ResourceOwnerHandle {
                r#type: odf::metadata::auth::User::type_uri().clone(),
                id: ResourceID::new(Uuid::new_v4()),
                did: odf::AccountID::new_seeded_ed25519(b"alice"),
                name: "alice".parse().unwrap(),
            };
            let requested_at = DateTime::from_timestamp(deletion_requested_at, 0).unwrap();
            Resource {
                schema: odf::metadata::tasks::Task::type_uri().clone(),
                headers: ResourceHeaders {
                    deletion_requested_at: Some(requested_at),
                    ..ResourceHeaders::simple(requested_at, id, account, "deleting")
                },
                spec: serde_json::Value::Null,
                status: new_pending_resource_status(),
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

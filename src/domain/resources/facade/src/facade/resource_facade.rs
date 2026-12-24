// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use database_common::PaginationOpts;
use domain::{
    ApplyManifestApplicationDecision,
    ApplyManifestPlanningDecision,
    Resource,
    ResourceHandle,
    ResourceID,
    ResourceOwnerRef,
    ResourcePhase,
    ResourceRef,
    ResourceSelector,
    ResourceSummaryView,
    ResourceTypeDescriptor,
    ResourceVisibility,
    ResourcesSummary,
};
use kamu_resources as domain;

use crate::{
    ApplyManifestError,
    BatchResourceError,
    ListResourcesError,
    ListSupportedResourceTypesError,
    ResourceLookupProblem,
    ResourcesSummaryError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The two families here are deliberately asymmetric about which form is the
/// primitive.
///
/// Ref-keyed reads and deletes (`get`, `get_handles`,
/// `render_manifests`, `delete`) exist *only* in batch form: the batch
/// pipeline — group refs by `(account, schema)`, resolve ids per group, merge
/// back by `request_index` — is the primitive, and a single-resource call is
/// simply a one-element batch. A scalar form would be a second implementation
/// of the same contract, kept honest only by tests.
///
/// Apply keeps its scalar form because there the scalar *is* the primitive:
/// `plan_apply_manifests`/`apply_manifests` are loops over
/// `plan_apply_manifest`/`apply_manifest`, and the per-item transaction
/// boundary belongs to the caller (the CLI's `--continue-on-error` path opens
/// one transaction per manifest), not to the facade.
///
/// Name lookups and searches see the resources their [`ResourceVisibility`]
/// includes. With [`ResourceVisibility::IncludeDeleting`] a name resolves to
/// those being deleted only when the caller finds no live resource under it.
/// With the visibilities that include deleted resources it resolves to every
/// match: the live one first, then those being deleted, then the deleted ones.
/// Several matches are successes at the same `request_index`. A lookup by id
/// finds a resource in any state; only [`ResourceVisibility::DeletedOnly`]
/// hides live ones from it.
///
/// `delete` resolves names to live resources only. Deleting or applying by the
/// id of a deleted resource does not find it. The spec of a deleted resource is
/// not revealed.
#[cfg_attr(feature = "testing", mockall::automock)]
#[async_trait::async_trait]
pub trait ResourceFacade: Send + Sync {
    async fn list_supported_resource_types(
        &self,
    ) -> Result<Vec<ResourceTypeDescriptor>, ListSupportedResourceTypesError>;

    async fn summary(
        &self,
        request: ResourcesSummaryRequest,
    ) -> Result<ResourcesSummary, ResourcesSummaryError>;

    async fn get(
        &self,
        resource_refs: Vec<ResourceRef>,
        spec_view: SpecViewOpts,
        visibility: ResourceVisibility,
    ) -> Result<BatchResourceResponse<Resource, ResourceLookupProblem>, BatchResourceError>;

    async fn get_handles(
        &self,
        resource_refs: Vec<ResourceRef>,
        visibility: ResourceVisibility,
    ) -> Result<BatchResourceResponse<ResourceHandle, ResourceLookupProblem>, BatchResourceError>;

    async fn render_manifests(
        &self,
        resource_refs: Vec<ResourceRef>,
        format: ResourceManifestFormat,
        spec_view: SpecViewOpts,
        visibility: ResourceVisibility,
    ) -> Result<
        BatchResourceResponse<RenderResourceManifestResult, ResourceLookupProblem>,
        BatchResourceError,
    >;

    /// Lists resources matching the selectors, with typed columns rendered.
    /// Spans several resource types *and* renders columns for every result.
    ///
    /// Unlike the ref-keyed operations above, this is not a batch form of
    /// anything: [`ResourceFacade::search_handles`] answers the same request
    /// with a cheaper response, it is not a scalar counterpart.
    async fn search(
        &self,
        request: SearchResourcesRequest,
    ) -> Result<SearchResourcesResponse, ListResourcesError>;

    /// The handle-only form of [`ResourceFacade::search`], for callers that
    /// need identity rather than presentation. Takes the same request — only
    /// the response shape differs.
    async fn search_handles(
        &self,
        request: SearchResourcesRequest,
    ) -> Result<SearchResourceHandlesResponse, ListResourcesError>;

    async fn plan_apply_manifest(
        &self,
        request: ApplyManifestRequest,
    ) -> Result<ApplyManifestPlanningDecision, ApplyManifestError>;

    async fn apply_manifest(
        &self,
        request: ApplyManifestRequest,
    ) -> Result<ApplyManifestApplicationDecision, ApplyManifestError>;

    async fn plan_apply_manifests(
        &self,
        request: ApplyManifestBatchRequest,
    ) -> Result<ApplyManifestBatchResponse<ApplyManifestPlanningDecision>, BatchResourceError>;

    async fn apply_manifests(
        &self,
        request: ApplyManifestBatchRequest,
    ) -> Result<ApplyManifestBatchResponse<ApplyManifestApplicationDecision>, BatchResourceError>;

    /// Requests deletion of the resources. Names match live resources only; an
    /// id also matches a resource being deleted, and requests its deletion
    /// again.
    async fn delete(
        &self,
        resource_refs: Vec<ResourceRef>,
    ) -> Result<BatchResourceResponse<ResourceDeletion, ResourceLookupProblem>, BatchResourceError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct BatchResourceResponse<T, E> {
    pub successes: Vec<BatchResourceSuccess<T>>,
    pub problems: Vec<BatchResourceProblem<E>>,
}

impl<T, E> BatchResourceResponse<T, E> {
    pub fn empty() -> Self {
        Self {
            successes: Vec::new(),
            problems: Vec::new(),
        }
    }
}

#[derive(Debug)]
pub struct BatchResourceSuccess<T> {
    pub request_index: usize,
    pub item: T,
}

#[derive(Debug)]
pub struct BatchResourceProblem<E> {
    pub request_index: usize,
    pub error: E,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceDeletion {
    pub id: ResourceID,
    /// The phase when the response was made: `Deleting` while the controllers
    /// clean up, `Deleted` once they finished.
    pub phase: ResourcePhase,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct ApplyManifestRequest {
    pub format: ResourceManifestFormat,
    pub manifest: String,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct ApplyManifestBatchRequest {
    pub items: Vec<ApplyManifestRequest>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct ApplyManifestBatchResponse<D> {
    pub items: Vec<ApplyManifestBatchItemResult<D>>,
    /// Positional indexes of successes hidden by a batch rollback.
    /// This is transport metadata, not a per-item error.
    pub rolled_back_successes: Vec<usize>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct ApplyManifestBatchItemResult<D> {
    pub request_index: usize,
    pub outcome: Result<D, ApplyManifestError>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "UPPERCASE")]
pub enum ResourceManifestFormat {
    Json,
    Yaml,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What to search for, shared by [`ResourceFacade::search`] and
/// [`ResourceFacade::search_handles`] — only the response shape differs.
#[derive(Debug, Clone)]
pub struct SearchResourcesRequest {
    /// Which resources to span. Several selectors act as a logical OR; an empty
    /// list matches nothing, and a single type-less unnarrowed selector spans
    /// every type.
    ///
    /// Label filtering and account scoping ride here too: each selector carries
    /// its own `labels` and `account`, so one call may filter differently per
    /// type and span several accounts. There is deliberately no call-level
    /// label filter or account — a uniform one is the special case where every
    /// selector carries the same.
    pub selectors: Vec<ResourceSelector>,
    /// Only the resources this one owns, among those the selectors match. By ID
    /// it may be in any state, even purged; by name it must be live.
    pub owner: Option<ResourceRef>,
    /// Only the resources that work on one of these datasets, among those the
    /// selectors match
    pub targets: Option<ResourceSearchTargets>,
    pub visibility: ResourceVisibility,
    pub pagination: PaginationOpts,
    /// Counting reads every match, however small the page is
    pub with_total_count: bool,
}

impl SearchResourcesRequest {
    /// A search of active resources, of any owner, with their total count
    pub fn new(selectors: Vec<ResourceSelector>, pagination: PaginationOpts) -> Self {
        Self {
            selectors,
            owner: None,
            targets: None,
            visibility: ResourceVisibility::Active,
            pagination,
            with_total_count: true,
        }
    }

    /// The searches that together find what this one asks for. A search with
    /// unreadable targets is let into the principal's own account only, so the
    /// readable ones take a search of their own
    pub fn split_by_target_access(self) -> Vec<Self> {
        match self.targets {
            Some(ResourceSearchTargets {
                readable,
                unreadable_ids,
            }) if !readable.is_empty() && !unreadable_ids.is_empty() => [
                ResourceSearchTargets {
                    readable,
                    ..Default::default()
                },
                ResourceSearchTargets {
                    unreadable_ids,
                    ..Default::default()
                },
            ]
            .map(|targets| Self {
                targets: Some(targets),
                selectors: self.selectors.clone(),
                owner: self.owner.clone(),
                ..self
            })
            .into(),
            targets => vec![Self { targets, ..self }],
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The datasets a search filters by, looked up for the principal by whoever
/// calls the facade.
///
/// Selectors naming no account search the accounts of the owners of the
/// `readable` ones, and the principal's own for the `unreadable_ids`.
#[derive(Debug, Clone, Default)]
pub struct ResourceSearchTargets {
    pub readable: Vec<ResourceSearchTarget>,
    /// Datasets the principal named by ID and may not read. Each may be a
    /// deleted one of their own
    pub unreadable_ids: Vec<odf::DatasetID>,
}

impl ResourceSearchTargets {
    pub fn is_empty(&self) -> bool {
        self.readable.is_empty() && self.unreadable_ids.is_empty()
    }

    pub fn dataset_ids(&self) -> impl Iterator<Item = &odf::DatasetID> {
        self.readable
            .iter()
            .map(|target| &target.dataset_id)
            .chain(&self.unreadable_ids)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceSearchTarget {
    pub dataset_id: odf::DatasetID,
    /// Account of the dataset's owner, or the principal's own if `None`: a
    /// single-tenant node does not name the account
    pub account_name: Option<odf::AccountName>,
}

impl From<odf::DatasetHandle> for ResourceSearchTarget {
    fn from(handle: odf::DatasetHandle) -> Self {
        Self {
            dataset_id: handle.did,
            account_name: Some(handle.account.name),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct SearchResourcesResponse {
    pub items: Vec<ResourceSummaryView>,
    /// Total matching the request, ignoring pagination. `None` if it was not
    /// asked for
    pub total_count: Option<usize>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct SearchResourceHandlesResponse {
    pub items: Vec<ResourceHandle>,
    /// As in [`SearchResourcesResponse::total_count`]
    pub total_count: Option<usize>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Default)]
pub struct ResourcesSummaryRequest {
    pub account: Option<ResourceOwnerRef>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct RenderResourceManifestResult {
    pub manifest: String,
    pub format: ResourceManifestFormat,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SpecViewOpts {
    pub revealed: bool,
}

impl SpecViewOpts {
    pub const ENCRYPTED: Self = Self { revealed: false };
    pub const REVEALED: Self = Self { revealed: true };
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

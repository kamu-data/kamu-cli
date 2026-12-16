// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::{
    EventSourcedResource,
    ResourceCleanupError,
    ResourceConditionUpdateError,
    ResourceConditionsPatch,
    ResourceID,
    ResourceLifecycleTransitionError,
    ResourceVersion,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The lifecycle transitions of one resource type, the only writer of its
/// status. Each loads the resource, checks the caller's expectations,
/// applies the transition, persists its event and posts the matching
/// lifecycle message. It returns the resulting state, never the aggregate.
///
/// The service joins the caller's transaction and never opens one, so a
/// caller can commit a transition together with writes of its own. A rolled
/// back transaction leaves neither the event nor the message behind.
///
/// Every status write posts a `StatusUpdated` message naming the changed
/// conditions; a write that leaves the status as it was posts nothing.
#[async_trait::async_trait]
pub trait ResourceLifecycleService<R: EventSourcedResource>: Send + Sync {
    /// Moves the resource to `Reconciling` and records the generation it
    /// observed. Returns `None`, changing nothing, when the resource does not
    /// need reconciliation, and a resource already reconciling as it is. The
    /// expected status generation, when given, is checked only when the start
    /// is recorded
    async fn begin_reconciliation(
        &self,
        id: &ResourceID,
        expected_status_generation: Option<u64>,
    ) -> Result<Option<R::ResourceState>, ResourceLifecycleTransitionError<R>>;

    /// Moves the resource to `Ready` with the expected generation reconciled
    async fn complete_reconciliation(
        &self,
        id: &ResourceID,
        expected: ResourceVersion,
    ) -> Result<R::ResourceState, ResourceLifecycleTransitionError<R>>;

    /// Moves the resource to `Failed` or `Degraded` with the error as its
    /// `ReconciliationError`
    async fn fail_reconciliation(
        &self,
        id: &ResourceID,
        expected: ResourceVersion,
        error: &R::ReconcileError,
    ) -> Result<R::ResourceState, ResourceLifecycleTransitionError<R>>;

    /// Requests the deletion of the resources and posts one
    /// `DeletionRequested` for all of them. Requesting it again for a resource
    /// being deleted records nothing new, but the message still covers it. A
    /// repeated id fails the whole batch
    async fn request_deletion(
        &self,
        ids: &[ResourceID],
    ) -> Result<(), ResourceLifecycleTransitionError<R>>;

    /// Completes the deletion and posts `Deleted`. Returns `None`, changing
    /// nothing, when the resource does not await a cleanup: its deletion was
    /// completed meanwhile, or never requested. The expected status generation,
    /// when given, must still be the current one; without it the deletion
    /// completes whatever was written to the status meanwhile
    async fn complete_deletion(
        &self,
        id: &ResourceID,
        expected_status_generation: Option<u64>,
    ) -> Result<Option<R::ResourceState>, ResourceLifecycleTransitionError<R>>;

    /// Records a failed cleanup, which started from the expected status
    /// generation; the deletion stays in progress. Returns `None`, changing
    /// nothing, when the resource does not await a cleanup
    async fn record_cleanup_failure(
        &self,
        id: &ResourceID,
        expected_status_generation: u64,
        error: &ResourceCleanupError,
    ) -> Result<Option<R::ResourceState>, ResourceLifecycleTransitionError<R>>;

    /// Sets and removes the conditions the patch names, each checked against
    /// its registered schema and the change against the type's status rules.
    /// A patch that changes nothing records and posts nothing. Accepted while
    /// the deletion is in progress, so a writer can still record an outcome
    async fn update_conditions(
        &self,
        id: &ResourceID,
        expected_status_generation: u64,
        patch: &ResourceConditionsPatch,
    ) -> Result<R::ResourceState, ResourceConditionUpdateError<R>>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

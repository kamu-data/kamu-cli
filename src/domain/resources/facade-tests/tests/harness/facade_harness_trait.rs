// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu_resources::CreationOrigin;
use kamu_resources_facade::{ListResourcesError, ResourceFacade, ResourceSearchTargets};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Identifies the two fixture accounts used by the contract suite.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::AsRefStr, strum::EnumIter)]
pub enum TestAccount {
    #[strum(serialize = "alice")]
    Alice,
    #[strum(serialize = "bob")]
    Bob,
}

impl TestAccount {
    pub fn name(&self) -> &str {
        self.as_ref()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Common interface that both `LocalFacadeHarness` and
/// `RemoteGraphqlFacadeHarness` implement so that every contract test function
/// is generic over the concrete harness.
#[async_trait::async_trait]
pub trait FacadeContractHarness: Send + Sync {
    /// Returns a `ResourceFacade` scoped to the given account.
    fn facade_for(&self, account: TestAccount) -> Arc<dyn ResourceFacade>;

    /// Returns a *local* `ResourceFacade` scoped to the given account.
    ///
    /// For the local harness this is identical to `facade_for`.  For the
    /// remote harness it returns the underlying `LocalResourceFacadeImpl` that
    /// shares the same in-memory store as the remote facade, enabling
    /// cross-facade tests that write through one transport and read through
    /// the other.
    fn local_facade_for(&self, account: TestAccount) -> Arc<dyn ResourceFacade> {
        self.facade_for(account)
    }

    /// Returns the stable `AccountID` for the given fixture account.
    fn account_id(&self, account: TestAccount) -> odf::AccountID;

    /// Returns the stable `AccountName` for the given fixture account.
    fn account_name(&self, account: TestAccount) -> odf::AccountName;

    /// Renames the account. [`Self::account_name`] and the subjects the facades
    /// act for keep the old name, so address it by ID.
    async fn rename_account(&self, account: TestAccount, new_name: &odf::AccountName);

    /// Runs the background work that follows a write: delivers the pending
    /// outbox messages, then lets the resource controllers reconcile and
    /// complete deletions, until nothing is left to do.
    ///
    /// Writes only record desired state, so a test that reads reconciled
    /// state, or a completed deletion, calls this first.
    async fn settle(&self);

    /// The targets to give the facade of [`Self::facade_for`] to search by the
    /// datasets `patterns` match
    async fn search_targets(
        &self,
        account: TestAccount,
        patterns: Vec<odf::DatasetRefPattern>,
    ) -> Result<ResourceSearchTargets, ListResourcesError>;

    /// The origin the facades of [`Self::facade_for`] record in the
    /// provenance of the resources they create
    fn creation_origin(&self) -> CreationOrigin;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

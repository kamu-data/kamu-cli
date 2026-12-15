// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::ResourcePhase;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Default)]
pub(crate) struct DeleteResourcesSummary {
    pub(crate) total_items: usize,
    pub(crate) deleted: usize,
    pub(crate) deleting: usize,
    pub(crate) ignored: usize,
    pub(crate) failed: usize,
    pub(crate) rolled_back: usize,
    pub(crate) unconfirmed: usize,
}

impl DeleteResourcesSummary {
    pub(crate) fn record_deleted(&mut self) {
        self.total_items += 1;
        self.deleted += 1;
    }

    /// Controllers may still be cleaning up after the deletion was requested.
    pub(crate) fn record_success(&mut self, phase: ResourcePhase) {
        match phase {
            ResourcePhase::Deleting => {
                self.total_items += 1;
                self.deleting += 1;
            }
            ResourcePhase::Pending
            | ResourcePhase::Reconciling
            | ResourcePhase::Ready
            | ResourcePhase::Degraded
            | ResourcePhase::Failed
            | ResourcePhase::Deleted => self.record_deleted(),
        }
    }

    pub(crate) fn record_ignored(&mut self) {
        self.total_items += 1;
        self.ignored += 1;
    }

    pub(crate) fn record_failed(&mut self) {
        self.total_items += 1;
        self.failed += 1;
    }

    pub(crate) fn record_rolled_back(&mut self) {
        self.total_items += 1;
        self.rolled_back += 1;
    }

    pub(crate) fn record_unconfirmed(&mut self) {
        self.total_items += 1;
        self.unconfirmed += 1;
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

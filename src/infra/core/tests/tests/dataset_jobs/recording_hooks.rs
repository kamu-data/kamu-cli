// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Mutex;

use job_hooks::{JobHookError, JobHooks};
use kamu_core::{CompactionResult, PollingIngestResult, ResetResult, SyncResult, TransformResult};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Records what a job reports, and stops it when asked to
#[derive(Debug)]
pub struct RecordingHooks<TPlan> {
    planned: Mutex<Vec<TPlan>>,
    committed: Mutex<Vec<(odf::Multihash, odf::Multihash)>>,
    stop_when_planned: bool,
    stop_on_commit: bool,
    interrupted_commits: usize,
}

impl<TPlan> Default for RecordingHooks<TPlan> {
    fn default() -> Self {
        Self {
            planned: Mutex::default(),
            committed: Mutex::default(),
            stop_when_planned: false,
            stop_on_commit: false,
            interrupted_commits: 0,
        }
    }
}

impl<TPlan: Clone> RecordingHooks<TPlan> {
    pub fn stopping_when_planned() -> Self {
        Self {
            stop_when_planned: true,
            ..Self::default()
        }
    }

    pub fn stopping_on_commit() -> Self {
        Self {
            stop_on_commit: true,
            ..Self::default()
        }
    }

    /// Another writer interrupts the first `times` commits
    pub fn interrupting_commits(times: usize) -> Self {
        Self {
            interrupted_commits: times,
            ..Self::default()
        }
    }

    pub fn planned(&self) -> Vec<TPlan> {
        self.planned.lock().unwrap().clone()
    }

    /// The heads before and after each commit, also one that did not succeed
    pub fn committed(&self) -> Vec<(odf::Multihash, odf::Multihash)> {
        self.committed.lock().unwrap().clone()
    }

    fn answer(stop: bool) -> Result<(), JobHookError> {
        if stop {
            Err(JobHookError::Stopped)
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl<TPlan, TResult> JobHooks<TPlan, TResult> for RecordingHooks<TPlan>
where
    TPlan: Clone + Send + Sync,
    TResult: CommittedHeads + Sync,
{
    async fn on_planned(
        &self,
        _transaction_catalog: &dill::Catalog,
        plan: &TPlan,
    ) -> Result<(), JobHookError> {
        self.planned.lock().unwrap().push(plan.clone());
        Self::answer(self.stop_when_planned)
    }

    async fn on_commit(
        &self,
        _transaction_catalog: &dill::Catalog,
        result: &TResult,
    ) -> Result<(), JobHookError> {
        let mut committed = self.committed.lock().unwrap();
        committed.push(result.committed_heads().expect("Nothing to commit"));
        if committed.len() <= self.interrupted_commits {
            return Err(JobHookError::Interrupted);
        }
        Self::answer(self.stop_on_commit)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A job's result that tells which heads it moves between, if any
pub trait CommittedHeads {
    fn committed_heads(&self) -> Option<(odf::Multihash, odf::Multihash)>;
}

impl CommittedHeads for CompactionResult {
    fn committed_heads(&self) -> Option<(odf::Multihash, odf::Multihash)> {
        match self {
            Self::Success {
                old_head, new_head, ..
            } => Some((old_head.clone(), new_head.clone())),
            Self::NothingToDo => None,
        }
    }
}

impl CommittedHeads for TransformResult {
    fn committed_heads(&self) -> Option<(odf::Multihash, odf::Multihash)> {
        match self {
            Self::Updated {
                old_head, new_head, ..
            } => Some((old_head.clone(), new_head.clone())),
            Self::UpToDate => None,
        }
    }
}

impl CommittedHeads for ResetResult {
    fn committed_heads(&self) -> Option<(odf::Multihash, odf::Multihash)> {
        if self.is_unchanged() {
            return None;
        }
        Some((self.old_head.clone()?, self.new_head.clone()))
    }
}

/// A dataset that the sync creates starts at its new head
impl CommittedHeads for SyncResult {
    fn committed_heads(&self) -> Option<(odf::Multihash, odf::Multihash)> {
        match self {
            Self::Updated {
                old_head, new_head, ..
            } => Some((
                old_head.as_ref().unwrap_or(new_head).clone(),
                new_head.clone(),
            )),
            Self::UpToDate => None,
        }
    }
}

impl CommittedHeads for PollingIngestResult {
    fn committed_heads(&self) -> Option<(odf::Multihash, odf::Multihash)> {
        match self {
            Self::Updated {
                old_head, new_head, ..
            } => Some((old_head.clone(), new_head.clone())),
            Self::UpToDate { .. } => None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

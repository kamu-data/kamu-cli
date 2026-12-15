// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Debug;
use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use database_common::testing::{RacingTransactionOutcome, in_committed_transaction};
use dill::Catalog;
use kamu_task_system::*;
use pretty_assertions::assert_matches;
use uuid::Uuid;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task queue, in the transaction of the catalog
pub(crate) struct QueueHarness {
    pub repo: Arc<dyn TaskQueueRepository>,
}

impl QueueHarness {
    pub fn new(catalog: &Catalog) -> Self {
        Self {
            repo: catalog.get_one().unwrap(),
        }
    }

    pub fn kind(kind: &str) -> TaskKind {
        TaskKind::try_new(kind).unwrap()
    }

    pub fn worker() -> WorkerId {
        WorkerId::new("test-worker")
    }

    pub fn at(seconds: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, seconds).unwrap()
    }

    pub fn token(entry: &TaskQueueEntry) -> ClaimToken {
        entry.claim.as_ref().unwrap().claim_token
    }

    pub async fn enqueue(&self, entry: Entry<'_>) -> TaskQueueEntry {
        let enqueued_at = entry.enqueued_at;
        self.repo
            .enqueue(entry.into_new_entry(), enqueued_at)
            .await
            .unwrap()
    }

    pub async fn claim(&self, task_kind: &str) -> Option<TaskQueueEntry> {
        self.claim_skipping(task_kind, &[]).await
    }

    pub async fn claim_skipping(
        &self,
        task_kind: &str,
        skipped: &[&TaskQueueEntry],
    ) -> Option<TaskQueueEntry> {
        self.try_claim(task_kind, skipped).await.unwrap()
    }

    /// The task IDs claimed one after another until the kind has no candidate
    pub async fn claim_all(&self, task_kind: &str) -> Vec<odf::ResourceID> {
        let mut claimed = Vec::new();
        while let Some(entry) = self.claim(task_kind).await {
            claimed.push(entry.task_id);
        }
        claimed
    }

    /// A claim for a racing transaction, which reports a lost race as its error
    pub async fn claim_racing(&self, task_kind: &str) -> Result<(), ClaimTaskError> {
        let claimed = self.try_claim(task_kind, &[]).await?;
        assert!(claimed.is_some());
        Ok(())
    }

    pub async fn claimed_task_ids(&self, task_kind: &str) -> Vec<odf::ResourceID> {
        self.repo
            .list_claimed(&Self::kind(task_kind))
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.task_id)
            .collect()
    }

    /// Enqueues in a transaction of its own
    pub async fn enqueue_committed(catalog: &Catalog, entry: Entry<'static>) -> TaskQueueEntry {
        in_committed_transaction(catalog, |catalog| async move {
            Self::new(&catalog).enqueue(entry).await
        })
        .await
    }

    /// Claims in a transaction of its own
    pub async fn claim_committed(catalog: &Catalog, task_kind: &'static str) -> TaskQueueEntry {
        in_committed_transaction(catalog, |catalog| async move {
            Self::new(&catalog).claim(task_kind).await.unwrap()
        })
        .await
    }

    /// The number of claims, read in a transaction of its own
    pub async fn committed_claims(catalog: &Catalog, task_kind: &'static str) -> usize {
        in_committed_transaction(catalog, |catalog| async move {
            Self::new(&catalog).claimed_task_ids(task_kind).await.len()
        })
        .await
    }

    /// The second transaction never commits: Postgres fails its write once the
    /// first commits, the in-memory transactions fail its commit
    #[track_caller]
    pub fn assert_not_committed<E: Debug>(outcome: &RacingTransactionOutcome<E>) {
        assert_matches!(
            outcome,
            RacingTransactionOutcome::FailedAtWrite(_)
                | RacingTransactionOutcome::FailedAtCommit(_)
        );
    }

    async fn try_claim(
        &self,
        task_kind: &str,
        skipped: &[&TaskQueueEntry],
    ) -> Result<Option<TaskQueueEntry>, ClaimTaskError> {
        let skipped_sequences: Vec<_> = skipped.iter().map(|entry| entry.sequence).collect();
        self.repo
            .claim(
                &Self::kind(task_kind),
                &Self::worker(),
                Self::at(30),
                &skipped_sequences,
            )
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a test enqueues; every entry gets a fresh task ID
pub(crate) struct Entry<'a> {
    kind: &'a str,
    key: Option<&'a str>,
    priority: i32,
    enqueued_at: DateTime<Utc>,
}

impl<'a> Entry<'a> {
    pub fn of(kind: &'a str) -> Self {
        Self {
            kind,
            key: None,
            priority: 0,
            enqueued_at: QueueHarness::at(0),
        }
    }

    pub fn key(mut self, key: &'a str) -> Self {
        self.key = Some(key);
        self
    }

    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }

    pub fn enqueued_at(mut self, enqueued_at: DateTime<Utc>) -> Self {
        self.enqueued_at = enqueued_at;
        self
    }

    pub fn into_new_entry(self) -> NewTaskQueueEntry {
        NewTaskQueueEntry {
            task_id: odf::ResourceID::new(Uuid::new_v4()),
            task_kind: QueueHarness::kind(self.kind),
            concurrency_key: self.key.map(ConcurrencyKey::new),
            priority: TaskPriority::new(self.priority),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

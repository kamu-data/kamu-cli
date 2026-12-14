// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use dill::Catalog;
use kamu_task_system::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn repo(catalog: &Catalog) -> Arc<dyn TaskQueueRepository> {
    catalog.get_one::<dyn TaskQueueRepository>().unwrap()
}

pub(crate) fn kind(kind: &str) -> TaskKind {
    TaskKind::try_new(kind).unwrap()
}

pub(crate) fn worker() -> WorkerId {
    WorkerId::new("test-worker")
}

pub(crate) fn at(seconds: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, seconds).unwrap()
}

/// What a test enqueues; every entry gets a fresh task ID
pub(crate) struct Entry<'a> {
    kind: &'a str,
    key: Option<&'a str>,
    priority: i32,
    enqueued_at: DateTime<Utc>,
}

impl<'a> Entry<'a> {
    pub(crate) fn of(kind: &'a str) -> Self {
        Self {
            kind,
            key: None,
            priority: 0,
            enqueued_at: at(0),
        }
    }

    pub(crate) fn key(mut self, key: &'a str) -> Self {
        self.key = Some(key);
        self
    }

    pub(crate) fn priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }

    pub(crate) fn enqueued_at(mut self, enqueued_at: DateTime<Utc>) -> Self {
        self.enqueued_at = enqueued_at;
        self
    }

    pub(crate) fn into_new_entry(self) -> NewTaskQueueEntry {
        NewTaskQueueEntry {
            task_id: odf::ResourceID::new(uuid::Uuid::new_v4()),
            task_kind: kind(self.kind),
            concurrency_key: self.key.map(ConcurrencyKey::new),
            priority: TaskPriority::new(self.priority),
        }
    }

    pub(crate) async fn enqueue(self, catalog: &Catalog) -> TaskQueueEntry {
        let enqueued_at = self.enqueued_at;
        repo(catalog)
            .enqueue(self.into_new_entry(), enqueued_at)
            .await
            .unwrap()
    }
}

pub(crate) async fn claim(catalog: &Catalog, task_kind: &str) -> Option<TaskQueueEntry> {
    claim_skipping(catalog, task_kind, &[]).await
}

pub(crate) async fn claim_skipping(
    catalog: &Catalog,
    task_kind: &str,
    skipped: &[&TaskQueueEntry],
) -> Option<TaskQueueEntry> {
    let skipped_sequences: Vec<_> = skipped.iter().map(|entry| entry.sequence).collect();
    repo(catalog)
        .claim(&kind(task_kind), &worker(), at(30), &skipped_sequences)
        .await
        .unwrap()
}

/// The task IDs claimed one after another until the kind has no candidate
pub(crate) async fn claim_all(catalog: &Catalog, task_kind: &str) -> Vec<odf::ResourceID> {
    let mut claimed = Vec::new();
    while let Some(entry) = claim(catalog, task_kind).await {
        claimed.push(entry.task_id);
    }
    claimed
}

pub(crate) fn token(entry: &TaskQueueEntry) -> ClaimToken {
    entry.claim.as_ref().unwrap().claim_token
}

pub(crate) async fn claimed_task_ids(catalog: &Catalog, task_kind: &str) -> Vec<odf::ResourceID> {
    repo(catalog)
        .list_claimed(&kind(task_kind))
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.task_id)
        .collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

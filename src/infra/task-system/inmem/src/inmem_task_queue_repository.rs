// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use chrono::{DateTime, Utc};
use database_common::{InMemoryMapView, TransactionId, TransactionRef};
use dill::*;
use internal_error::InternalError;
use kamu_task_system::*;
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;

use crate::InMemoryTaskQueueState;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type Entries<'a> = InMemoryMapView<'a, odf::ResourceID, TaskQueueEntry>;

/// Signals wakeups as it writes, before the commit: unlike a database it
/// cannot wait for it. A worker woken too early finds nothing and waits for
/// its fallback timeout
pub struct InMemoryTaskQueueRepository {
    state: Arc<InMemoryTaskQueueState>,
    wakeup_hub: Arc<InMemoryWakeupHub>,
    transaction_id: Option<TransactionId>,
}

#[component(pub)]
#[interface(dyn TaskQueueRepository)]
impl InMemoryTaskQueueRepository {
    pub fn new(
        state: Arc<InMemoryTaskQueueState>,
        wakeup_hub: Arc<InMemoryWakeupHub>,
        transaction_ref: Option<TransactionRef>,
    ) -> Self {
        Self {
            state,
            wakeup_hub,
            transaction_id: transaction_ref.map(|transaction_ref| transaction_ref.id()),
        }
    }

    /// Whether an entry can be claimed: unclaimed, and the oldest entry of its
    /// concurrency key while no entry of its key is claimed
    fn is_claim_candidate(entries: &Entries<'_>, entry: &TaskQueueEntry) -> bool {
        if entry.claim.is_some() {
            return false;
        }
        let Some(key) = &entry.concurrency_key else {
            return true;
        };
        !entries.iter().any(|(_, other)| {
            other.concurrency_key.as_ref() == Some(key)
                && (other.claim.is_some() || other.sequence < entry.sequence)
        })
    }

    fn find_by_claim_token<'a>(
        entries: &Entries<'a>,
        claim_token: &ClaimToken,
    ) -> Option<&'a TaskQueueEntry> {
        entries.iter().map(|(_, entry)| entry).find(|entry| {
            entry
                .claim
                .as_ref()
                .is_some_and(|claim| &claim.claim_token == claim_token)
        })
    }

    /// The kinds with an entry left on the key, which a deletion or requeue
    /// may have made claimable, as the database triggers compute them
    fn kinds_on_key(entries: &Entries<'_>, key: Option<&ConcurrencyKey>) -> BTreeSet<TaskKind> {
        let Some(key) = key else {
            return BTreeSet::new();
        };
        entries
            .iter()
            .map(|(_, entry)| entry)
            .filter(|entry| entry.concurrency_key.as_ref() == Some(key))
            .map(|entry| entry.task_kind.clone())
            .collect()
    }

    fn signal<'a>(&self, task_kinds: impl IntoIterator<Item = &'a TaskKind>) {
        for task_kind in task_kinds {
            self.wakeup_hub.signal(task_queue_wakeup_channel(task_kind));
        }
    }

    /// Deletes the entry `select` picks and frees its key, under one lock, and
    /// returns the kinds a wakeup goes to
    fn delete_entry<E>(
        &self,
        select: impl FnOnce(&Entries<'_>) -> Result<TaskQueueEntry, E>,
    ) -> Result<BTreeSet<TaskKind>, E> {
        self.state
            .claimed_keys
            .write(self.transaction_id, |claimed_keys| {
                self.state.entries.write(self.transaction_id, |entries| {
                    let entry = select(&entries.view())?;
                    if entry.claim.is_some()
                        && let Some(key) = &entry.concurrency_key
                    {
                        claimed_keys.delete(key.clone());
                    }
                    entries.delete(entry.task_id);
                    Ok(Self::kinds_on_key(
                        &entries.view(),
                        entry.concurrency_key.as_ref(),
                    ))
                })
            })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl TaskQueueRepository for InMemoryTaskQueueRepository {
    async fn enqueue(
        &self,
        entry: NewTaskQueueEntry,
        enqueued_at: DateTime<Utc>,
    ) -> Result<TaskQueueEntry, EnqueueTaskError> {
        let entry = self.state.entries.write(self.transaction_id, |entries| {
            if entries.view().contains_key(&entry.task_id) {
                return Err(TaskAlreadyQueuedError {
                    task_id: entry.task_id,
                });
            }
            let entry = TaskQueueEntry {
                task_id: entry.task_id,
                task_kind: entry.task_kind,
                concurrency_key: entry.concurrency_key,
                priority: entry.priority,
                sequence: self.state.last_sequence.fetch_add(1, Ordering::SeqCst) + 1,
                enqueued_at,
                reschedule_attempts: 0,
                claim: None,
            };
            entries.put(entry.task_id, entry.clone());
            Ok(entry)
        })?;

        self.signal([&entry.task_kind]);
        Ok(entry)
    }

    async fn claim(
        &self,
        task_kind: &TaskKind,
        worker_id: &WorkerId,
        claimed_at: DateTime<Utc>,
        skipped_sequences: &[i64],
    ) -> Result<Option<TaskQueueEntry>, ClaimTaskError> {
        self.state
            .claimed_keys
            .write(self.transaction_id, |claimed_keys| {
                self.state.entries.write(self.transaction_id, |entries| {
                    let view = entries.view();
                    let candidate = view
                        .iter()
                        .map(|(_, entry)| entry)
                        .filter(|entry| &entry.task_kind == task_kind)
                        .filter(|entry| !skipped_sequences.contains(&entry.sequence))
                        .filter(|entry| Self::is_claim_candidate(&view, entry))
                        .min_by_key(|entry| (Reverse(entry.priority), entry.sequence))
                        .cloned();
                    let Some(mut entry) = candidate else {
                        return Ok(None);
                    };

                    if let Some(key) = &entry.concurrency_key {
                        if claimed_keys.view().contains_key(key) {
                            return Err(ClaimLostRaceError {
                                task_id: entry.task_id,
                                sequence: entry.sequence,
                            }
                            .into());
                        }
                        // Two transactions claiming one key cannot both end successfully
                        claimed_keys.claim(key.clone(), entry.task_id);
                    }

                    entry.claim = Some(TaskClaim {
                        claim_token: ClaimToken::new_random(),
                        worker_id: worker_id.clone(),
                        claimed_at,
                    });
                    // Two transactions claiming one entry cannot both end successfully
                    entries.put(entry.task_id, entry.clone());
                    Ok(Some(entry))
                })
            })
    }

    async fn verify_claim(&self, claim_token: &ClaimToken) -> Result<bool, InternalError> {
        Ok(self.state.entries.write(self.transaction_id, |entries| {
            let Some(task_id) =
                Self::find_by_claim_token(&entries.view(), claim_token).map(|entry| entry.task_id)
            else {
                return false;
            };
            // Another transaction changing the entry meanwhile makes this one
            // fail at its end, as a database row lock orders them
            entries.touch(task_id);
            true
        }))
    }

    async fn requeue(
        &self,
        claim_token: &ClaimToken,
        count_attempt: bool,
    ) -> Result<TaskQueueEntry, RequeueTaskError> {
        let (entry, woken) =
            self.state
                .claimed_keys
                .write(self.transaction_id, |claimed_keys| {
                    self.state.entries.write(self.transaction_id, |entries| {
                        let Some(mut entry) =
                            Self::find_by_claim_token(&entries.view(), claim_token).cloned()
                        else {
                            return Err(ClaimNotHeldError {
                                claim_token: *claim_token,
                            });
                        };

                        if let Some(key) = &entry.concurrency_key {
                            claimed_keys.delete(key.clone());
                        }
                        entry.claim = None;
                        if count_attempt {
                            entry.reschedule_attempts += 1;
                        }
                        entries.put(entry.task_id, entry.clone());
                        let mut woken =
                            Self::kinds_on_key(&entries.view(), entry.concurrency_key.as_ref());
                        woken.insert(entry.task_kind.clone());
                        Ok((entry, woken))
                    })
                })?;

        self.signal(&woken);
        Ok(entry)
    }

    async fn list_claimed(
        &self,
        task_kind: &TaskKind,
    ) -> Result<Vec<TaskQueueEntry>, InternalError> {
        Ok(self.state.entries.read(self.transaction_id, |entries| {
            let mut claimed: Vec<_> = entries
                .iter()
                .map(|(_, entry)| entry)
                .filter(|entry| &entry.task_kind == task_kind && entry.claim.is_some())
                .cloned()
                .collect();
            claimed.sort_by_key(|entry| entry.sequence);
            claimed
        }))
    }

    async fn complete(&self, claim_token: &ClaimToken) -> Result<(), CompleteTaskError> {
        let woken = self.delete_entry(|entries| {
            Self::find_by_claim_token(entries, claim_token)
                .cloned()
                .ok_or(ClaimNotHeldError {
                    claim_token: *claim_token,
                })
        })?;
        self.signal(&woken);
        Ok(())
    }

    async fn remove(&self, task_id: &odf::ResourceID) -> Result<(), RemoveTaskError> {
        let woken = self.delete_entry(|entries| {
            let Some(entry) = entries.get(task_id) else {
                return Err(RemoveTaskError::from(TaskNotQueuedError {
                    task_id: *task_id,
                }));
            };
            if entry.claim.is_some() {
                return Err(TaskClaimedError { task_id: *task_id }.into());
            }
            Ok(entry.clone())
        })?;
        self.signal(&woken);
        Ok(())
    }

    async fn stats(&self) -> Result<Vec<TaskKindQueueStats>, InternalError> {
        Ok(self.state.entries.read(self.transaction_id, |entries| {
            let mut stats: Vec<TaskKindQueueStats> = Vec::new();
            for (_, entry) in entries.iter() {
                let index = match stats.binary_search_by(|s| s.task_kind.cmp(&entry.task_kind)) {
                    Ok(index) => index,
                    Err(index) => {
                        stats.insert(
                            index,
                            TaskKindQueueStats {
                                task_kind: entry.task_kind.clone(),
                                queued: 0,
                                claimed: 0,
                                oldest_queued_at: None,
                            },
                        );
                        index
                    }
                };
                let kind_stats = &mut stats[index];
                if entry.claim.is_some() {
                    kind_stats.claimed += 1;
                } else {
                    kind_stats.queued += 1;
                    kind_stats.oldest_queued_at = Some(
                        kind_stats
                            .oldest_queued_at
                            .map_or(entry.enqueued_at, |oldest| oldest.min(entry.enqueued_at)),
                    );
                }
            }
            stats
        }))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

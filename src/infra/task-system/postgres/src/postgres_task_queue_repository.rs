// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use database_common::TransactionRefT;
use dill::*;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_task_system::*;
use sqlx::error::DatabaseError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const CLAIMED_CONCURRENCY_KEY_INDEX: &str = "idx_task_queue_claimed_concurrency_key";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn TaskQueueRepository)]
pub struct PostgresTaskQueueRepository {
    transaction: TransactionRefT<sqlx::Postgres>,
}

impl PostgresTaskQueueRepository {
    fn is_unique_violation_of(error: &sqlx::Error, constraint: &str) -> bool {
        error
            .as_database_error()
            .is_some_and(|e: &dyn DatabaseError| {
                e.is_unique_violation() && e.constraint() == Some(constraint)
            })
    }
}

#[async_trait::async_trait]
impl TaskQueueRepository for PostgresTaskQueueRepository {
    async fn enqueue(
        &self,
        entry: NewTaskQueueEntry,
        enqueued_at: DateTime<Utc>,
    ) -> Result<TaskQueueEntry, EnqueueTaskError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        // A conflict inserts nothing instead of failing, which would abort the
        // caller's transaction
        let row = sqlx::query_as!(
            TaskQueueEntryRow,
            r#"
            INSERT INTO task_queue (task_id, task_kind, concurrency_key, priority, enqueued_at)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (task_id) DO NOTHING
                RETURNING task_id, task_kind, concurrency_key, priority, sequence, enqueued_at,
                          reschedule_attempts, claim_token, worker_id, claimed_at
            "#,
            entry.task_id.as_ref(),
            entry.task_kind.as_ref(),
            entry.concurrency_key.as_ref().map(AsRef::<str>::as_ref),
            entry.priority.into_inner(),
            enqueued_at,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        let Some(row) = row else {
            return Err(TaskAlreadyQueuedError {
                task_id: entry.task_id,
            }
            .into());
        };
        Ok(row.try_into()?)
    }

    async fn claim(
        &self,
        task_kind: &TaskKind,
        worker_id: &WorkerId,
        claimed_at: DateTime<Utc>,
        skipped_sequences: &[i64],
    ) -> Result<Option<TaskQueueEntry>, ClaimTaskError> {
        let mut tr = self.transaction.lock().await;

        // Head of line: an entry is a candidate only while no entry of its key
        // is claimed and none older is waiting. A `NULL` key matches nothing
        let candidate = sqlx::query!(
            r#"
            SELECT q.task_id, q.sequence
                FROM task_queue q
                WHERE q.task_kind = $1
                    AND q.claim_token IS NULL
                    AND q.sequence <> ALL($2::bigint[])
                    AND NOT EXISTS (
                        SELECT 1 FROM task_queue o
                            WHERE o.concurrency_key = q.concurrency_key
                                AND (o.claim_token IS NOT NULL OR o.sequence < q.sequence)
                    )
                ORDER BY q.priority DESC, q.sequence
                LIMIT 1
            "#,
            task_kind.as_ref(),
            skipped_sequences,
        )
        .fetch_optional(tr.connection_mut().await?)
        .await
        .int_err()?;

        let Some(candidate) = candidate else {
            return Ok(None);
        };
        let lost_race = || ClaimLostRaceError {
            task_id: odf::ResourceID::new(candidate.task_id),
            sequence: candidate.sequence,
        };

        // The compare-and-set is the `WHERE` Postgres re-checks after waiting for
        // a concurrent claim of the entry
        let claim_token = ClaimToken::new_random();
        let row = sqlx::query_as!(
            TaskQueueEntryRow,
            r#"
            UPDATE task_queue
                SET claim_token = $2, worker_id = $3, claimed_at = $4
                WHERE task_id = $1 AND claim_token IS NULL
                RETURNING task_id, task_kind, concurrency_key, priority, sequence, enqueued_at,
                          reschedule_attempts, claim_token, worker_id, claimed_at
            "#,
            candidate.task_id,
            claim_token.as_ref(),
            worker_id.as_ref(),
            claimed_at,
        )
        .fetch_optional(tr.connection_mut().await?)
        .await
        .map_err(|e| {
            if Self::is_unique_violation_of(&e, CLAIMED_CONCURRENCY_KEY_INDEX) {
                ClaimTaskError::LostRace(lost_race())
            } else {
                ClaimTaskError::Internal(e.int_err())
            }
        })?;

        let Some(row) = row else {
            return Err(lost_race().into());
        };
        Ok(Some(row.try_into()?))
    }

    async fn verify_claim(&self, claim_token: &ClaimToken) -> Result<bool, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        // Assigning the token its own value takes the row lock until the end of
        // the transaction, which a plain read would not
        let result = sqlx::query!(
            r#"
            UPDATE task_queue SET claim_token = claim_token WHERE claim_token = $1
            "#,
            claim_token.as_ref(),
        )
        .execute(connection_mut)
        .await
        .int_err()?;

        Ok(result.rows_affected() > 0)
    }

    async fn requeue(
        &self,
        claim_token: &ClaimToken,
        count_attempt: bool,
    ) -> Result<TaskQueueEntry, RequeueTaskError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let row = sqlx::query_as!(
            TaskQueueEntryRow,
            r#"
            UPDATE task_queue
                SET claim_token = NULL, worker_id = NULL, claimed_at = NULL,
                    reschedule_attempts = reschedule_attempts + CASE WHEN $2 THEN 1 ELSE 0 END
                WHERE claim_token = $1
                RETURNING task_id, task_kind, concurrency_key, priority, sequence, enqueued_at,
                          reschedule_attempts, claim_token, worker_id, claimed_at
            "#,
            claim_token.as_ref(),
            count_attempt,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        let Some(row) = row else {
            return Err(ClaimNotHeldError {
                claim_token: *claim_token,
            }
            .into());
        };
        Ok(row.try_into()?)
    }

    async fn list_claimed(
        &self,
        task_kind: &TaskKind,
    ) -> Result<Vec<TaskQueueEntry>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let rows = sqlx::query_as!(
            TaskQueueEntryRow,
            r#"
            SELECT task_id, task_kind, concurrency_key, priority, sequence, enqueued_at,
                   reschedule_attempts, claim_token, worker_id, claimed_at
                FROM task_queue
                WHERE task_kind = $1 AND claim_token IS NOT NULL
                ORDER BY sequence
            "#,
            task_kind.as_ref(),
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        rows.into_iter().map(TryInto::try_into).collect()
    }

    async fn complete(&self, claim_token: &ClaimToken) -> Result<(), CompleteTaskError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let result = sqlx::query!(
            r#"
            DELETE FROM task_queue WHERE claim_token = $1
            "#,
            claim_token.as_ref(),
        )
        .execute(connection_mut)
        .await
        .int_err()?;

        if result.rows_affected() == 0 {
            return Err(ClaimNotHeldError {
                claim_token: *claim_token,
            }
            .into());
        }
        Ok(())
    }

    async fn remove(&self, task_id: &odf::ResourceID) -> Result<(), RemoveTaskError> {
        let mut tr = self.transaction.lock().await;

        let result = sqlx::query!(
            r#"
            DELETE FROM task_queue WHERE task_id = $1 AND claim_token IS NULL
            "#,
            task_id.as_ref(),
        )
        .execute(tr.connection_mut().await?)
        .await
        .int_err()?;

        if result.rows_affected() > 0 {
            return Ok(());
        }

        let queued = sqlx::query_scalar!(
            r#"
            SELECT EXISTS (SELECT 1 FROM task_queue WHERE task_id = $1) AS "queued!"
            "#,
            task_id.as_ref(),
        )
        .fetch_one(tr.connection_mut().await?)
        .await
        .int_err()?;

        let task_id = *task_id;
        if queued {
            Err(TaskClaimedError { task_id }.into())
        } else {
            Err(TaskNotQueuedError { task_id }.into())
        }
    }

    async fn stats(&self) -> Result<Vec<TaskKindQueueStats>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let rows = sqlx::query!(
            r#"
            SELECT task_kind,
                   COUNT(*) FILTER (WHERE claim_token IS NULL) AS "queued!",
                   COUNT(*) FILTER (WHERE claim_token IS NOT NULL) AS "claimed!",
                   MIN(enqueued_at) FILTER (WHERE claim_token IS NULL) AS oldest_queued_at
                FROM task_queue
                GROUP BY task_kind
                -- Byte order, as SQLite and the in-memory repository sort
                ORDER BY task_kind COLLATE "C"
            "#,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        rows.into_iter()
            .map(|row| {
                Ok(TaskKindQueueStats {
                    task_kind: TaskKind::try_new(row.task_kind).int_err()?,
                    queued: u64::try_from(row.queued).int_err()?,
                    claimed: u64::try_from(row.claimed).int_err()?,
                    oldest_queued_at: row.oldest_queued_at,
                })
            })
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

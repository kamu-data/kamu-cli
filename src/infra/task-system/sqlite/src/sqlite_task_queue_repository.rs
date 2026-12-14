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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn TaskQueueRepository)]
pub struct SqliteTaskQueueRepository {
    transaction: TransactionRefT<sqlx::Sqlite>,
}

impl SqliteTaskQueueRepository {
    /// `SQLITE_BUSY`: another process holds the write lock past the busy
    /// timeout
    const BUSY: &str = "5";

    /// `SQLITE_BUSY_SNAPSHOT`: another process committed a write after this
    /// transaction began reading, so it can no longer write
    const BUSY_SNAPSHOT: &str = "517";

    /// Another worker took the key, or another process is changing or has
    /// changed the database since the candidate was read
    fn is_lost_claim_race(error: &sqlx::Error) -> bool {
        error.as_database_error().is_some_and(|e| {
            e.is_unique_violation()
                || matches!(e.code().as_deref(), Some(Self::BUSY | Self::BUSY_SNAPSHOT))
        })
    }
}

#[async_trait::async_trait]
impl TaskQueueRepository for SqliteTaskQueueRepository {
    async fn enqueue(
        &self,
        entry: NewTaskQueueEntry,
        enqueued_at: DateTime<Utc>,
    ) -> Result<TaskQueueEntry, EnqueueTaskError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let task_id = entry.task_id.as_ref();
        let concurrency_key = entry.concurrency_key.as_ref().map(AsRef::<str>::as_ref);
        let priority = entry.priority.into_inner();

        let row = sqlx::query_as!(
            TaskQueueEntryRow,
            r#"
            INSERT INTO task_queue (task_id, task_kind, concurrency_key, priority, enqueued_at)
                VALUES ($1, $2, $3, $4, $5)
                ON CONFLICT (task_id) DO NOTHING
                RETURNING task_id AS "task_id!: uuid::Uuid",
                          task_kind AS "task_kind!",
                          concurrency_key AS "concurrency_key?",
                          priority AS "priority!: i32",
                          sequence AS "sequence!",
                          enqueued_at AS "enqueued_at!: DateTime<Utc>",
                          reschedule_attempts AS "reschedule_attempts!: i32",
                          claim_token AS "claim_token?: uuid::Uuid",
                          worker_id AS "worker_id?",
                          claimed_at AS "claimed_at?: DateTime<Utc>"
            "#,
            task_id,
            entry.task_kind.as_ref(),
            concurrency_key,
            priority,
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
        let task_kind = task_kind.as_ref();
        let skipped_sequences = serde_json::to_string(skipped_sequences).int_err()?;
        let candidate = sqlx::query!(
            r#"
            SELECT q.task_id AS "task_id!: uuid::Uuid", q.sequence AS "sequence!"
                FROM task_queue q
                WHERE q.task_kind = $1
                    AND q.claim_token IS NULL
                    AND q.sequence NOT IN (SELECT value FROM json_each($2))
                    AND NOT EXISTS (
                        SELECT 1 FROM task_queue o
                            WHERE o.concurrency_key = q.concurrency_key
                                AND (o.claim_token IS NOT NULL OR o.sequence < q.sequence)
                    )
                ORDER BY q.priority DESC, q.sequence
                LIMIT 1
            "#,
            task_kind,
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

        // `concurrency_key` is the only unique index a claim can violate
        let claim_token = ClaimToken::new_random();
        let claim_token = claim_token.as_ref();
        let worker_id = worker_id.as_ref();
        let row = sqlx::query_as!(
            TaskQueueEntryRow,
            r#"
            UPDATE task_queue
                SET claim_token = $2, worker_id = $3, claimed_at = $4
                WHERE task_id = $1 AND claim_token IS NULL
                RETURNING task_id AS "task_id!: uuid::Uuid",
                          task_kind AS "task_kind!",
                          concurrency_key AS "concurrency_key?",
                          priority AS "priority!: i32",
                          sequence AS "sequence!",
                          enqueued_at AS "enqueued_at!: DateTime<Utc>",
                          reschedule_attempts AS "reschedule_attempts!: i32",
                          claim_token AS "claim_token?: uuid::Uuid",
                          worker_id AS "worker_id?",
                          claimed_at AS "claimed_at?: DateTime<Utc>"
            "#,
            candidate.task_id,
            claim_token,
            worker_id,
            claimed_at,
        )
        .fetch_optional(tr.connection_mut().await?)
        .await
        .map_err(|e| {
            if Self::is_lost_claim_race(&e) {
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

        // A write, as in Postgres, where it takes the row lock; SQLite
        // serialises writers anyway
        let claim_token = claim_token.as_ref();
        let result = sqlx::query!(
            r#"
            UPDATE task_queue SET claim_token = claim_token WHERE claim_token = $1
            "#,
            claim_token,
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

        let token = claim_token.as_ref();
        let row = sqlx::query_as!(
            TaskQueueEntryRow,
            r#"
            UPDATE task_queue
                SET claim_token = NULL, worker_id = NULL, claimed_at = NULL,
                    reschedule_attempts = reschedule_attempts + CASE WHEN $2 THEN 1 ELSE 0 END
                WHERE claim_token = $1
                RETURNING task_id AS "task_id!: uuid::Uuid",
                          task_kind AS "task_kind!",
                          concurrency_key AS "concurrency_key?",
                          priority AS "priority!: i32",
                          sequence AS "sequence!",
                          enqueued_at AS "enqueued_at!: DateTime<Utc>",
                          reschedule_attempts AS "reschedule_attempts!: i32",
                          claim_token AS "claim_token?: uuid::Uuid",
                          worker_id AS "worker_id?",
                          claimed_at AS "claimed_at?: DateTime<Utc>"
            "#,
            token,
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

        let task_kind = task_kind.as_ref();
        let rows = sqlx::query_as!(
            TaskQueueEntryRow,
            r#"
            SELECT task_id AS "task_id!: uuid::Uuid",
                   task_kind AS "task_kind!",
                   concurrency_key AS "concurrency_key?",
                   priority AS "priority!: i32",
                   sequence AS "sequence!",
                   enqueued_at AS "enqueued_at!: DateTime<Utc>",
                   reschedule_attempts AS "reschedule_attempts!: i32",
                   claim_token AS "claim_token?: uuid::Uuid",
                   worker_id AS "worker_id?",
                   claimed_at AS "claimed_at?: DateTime<Utc>"
                FROM task_queue
                WHERE task_kind = $1 AND claim_token IS NOT NULL
                ORDER BY sequence
            "#,
            task_kind,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        rows.into_iter().map(TryInto::try_into).collect()
    }

    async fn complete(&self, claim_token: &ClaimToken) -> Result<(), CompleteTaskError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let token = claim_token.as_ref();
        let result = sqlx::query!(
            r#"
            DELETE FROM task_queue WHERE claim_token = $1
            "#,
            token,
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

        let id = task_id.as_ref();
        let result = sqlx::query!(
            r#"
            DELETE FROM task_queue WHERE task_id = $1 AND claim_token IS NULL
            "#,
            id,
        )
        .execute(tr.connection_mut().await?)
        .await
        .int_err()?;

        if result.rows_affected() > 0 {
            return Ok(());
        }

        let queued = sqlx::query_scalar!(
            r#"
            SELECT EXISTS (SELECT 1 FROM task_queue WHERE task_id = $1) AS "queued!: bool"
            "#,
            id,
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
            SELECT task_kind AS "task_kind!",
                   COUNT(*) FILTER (WHERE claim_token IS NULL) AS "queued!: i64",
                   COUNT(*) FILTER (WHERE claim_token IS NOT NULL) AS "claimed!: i64",
                   MIN(enqueued_at) FILTER (WHERE claim_token IS NULL)
                       AS "oldest_queued_at?: DateTime<Utc>"
                FROM task_queue
                GROUP BY task_kind
                ORDER BY task_kind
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

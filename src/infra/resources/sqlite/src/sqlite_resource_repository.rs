// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::{
    PaginationOpts,
    TransactionRefT,
    sql_like_escape_pattern,
    sqlite_generate_placeholders_list,
    sqlite_push_bind_list,
};
use dill::{component, interface};
use event_sourcing::EventID;
use futures::TryStreamExt;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_resources::{
    CreateResourceError,
    DELETED_ACCOUNT_NAME_SENTINEL,
    ResourceDueForPurge,
    ResourceDuplicateError,
    ResourceHandleRow,
    ResourceID,
    ResourceLabelPair,
    ResourceName,
    ResourcePhaseCounts,
    ResourcePurgeDeadline,
    ResourceQuery,
    ResourceRawEventQuery,
    ResourceRemovalListener,
    ResourceRepository,
    ResourceScope,
    ResourceSearchFilter,
    ResourceSnapshot,
    ResourceSnapshotRow,
    ResourceSnapshotStream,
    ResourceSummaryRow,
    ResourceVisibility,
    TypeUri,
    UpdateResourceError,
    resource_annotations_to_json,
    resource_labels_to_json,
    resource_owner_references_to_json,
    resource_status_to_json,
};
use odf::metadata::AsStackString;
use sqlx::AssertSqlSafe;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn ResourceRepository)]
pub struct SqliteResourceRepository {
    transaction: TransactionRefT<sqlx::Sqlite>,
    removal_listeners: Vec<Arc<dyn ResourceRemovalListener>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ResourceRepository for SqliteResourceRepository {
    async fn new_resource_id(&self) -> Result<ResourceID, InternalError> {
        Ok(ResourceID::new(uuid::Uuid::new_v4()))
    }

    async fn create_resource(
        &self,
        resource_snapshot: &ResourceSnapshot,
    ) -> Result<(), CreateResourceError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let account_id_stack = resource_snapshot.headers.account.did.as_stack_string();
        let account_id_str = account_id_stack.as_str();
        let resource_snapshot_schema = resource_snapshot.schema.as_str();
        let name_str = resource_snapshot.headers.name.as_str();
        let labels = resource_labels_to_json(&resource_snapshot.headers.labels);
        let annotations = resource_annotations_to_json(&resource_snapshot.headers.annotations);
        let owner_references =
            resource_owner_references_to_json(resource_snapshot.headers.owner_references.as_ref());
        let generation = i64::try_from(resource_snapshot.headers.generation).unwrap();
        let status_generation = i64::try_from(resource_snapshot.headers.status_generation).unwrap();
        let last_event_id = resource_snapshot.last_event_id.map(EventID::into_inner);
        let resource_id: &uuid::Uuid = resource_snapshot.id.as_ref();
        let status = resource_snapshot
            .status
            .as_ref()
            .map(resource_status_to_json);

        let insert_result = sqlx::query!(
            r#"
            INSERT INTO resources (
                resource_id,
                account_id,
                resource_schema,
                resource_name,
                labels,
                annotations,
                spec,
                status,
                generation,
                created_at,
                updated_at,
                deleted_at,
                last_event_id,
                status_generation,
                deletion_requested_at,
                owner_references
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
            ON CONFLICT (account_id, resource_schema, resource_name)
                WHERE deletion_requested_at IS NULL
                DO NOTHING
            "#,
            resource_id,
            account_id_str,
            resource_snapshot_schema,
            name_str,
            labels,
            annotations,
            resource_snapshot.spec,
            status,
            generation,
            resource_snapshot.headers.created_at,
            resource_snapshot.headers.updated_at,
            resource_snapshot.headers.deleted_at,
            last_event_id,
            status_generation,
            resource_snapshot.headers.deletion_requested_at,
            owner_references,
        )
        .execute(connection_mut)
        .await
        .int_err()?;

        if insert_result.rows_affected() == 0 {
            return Err(CreateResourceError::Duplicate(ResourceDuplicateError {
                account_id: resource_snapshot.headers.account.did.clone(),
                schema: resource_snapshot.schema.clone(),
                name: resource_snapshot.headers.name.clone(),
            }));
        }

        Ok(())
    }

    async fn update_resource(
        &self,
        resource_snapshot: &ResourceSnapshot,
        expected_last_event_id: Option<EventID>,
    ) -> Result<(), UpdateResourceError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let account_id_stack = resource_snapshot.headers.account.did.as_stack_string();
        let account_id_str = account_id_stack.as_str();
        let resource_snapshot_schema = resource_snapshot.schema.as_str();
        let name_str = resource_snapshot.headers.name.as_str();
        let labels = resource_labels_to_json(&resource_snapshot.headers.labels);
        let annotations = resource_annotations_to_json(&resource_snapshot.headers.annotations);
        let owner_references =
            resource_owner_references_to_json(resource_snapshot.headers.owner_references.as_ref());
        let generation = i64::try_from(resource_snapshot.headers.generation).unwrap();
        let status_generation = i64::try_from(resource_snapshot.headers.status_generation).unwrap();
        let last_event_id = resource_snapshot.last_event_id.map(EventID::into_inner);
        let expected_last_event_id = expected_last_event_id.map(EventID::into_inner);
        let resource_id: &uuid::Uuid = resource_snapshot.id.as_ref();
        let status = resource_snapshot
            .status
            .as_ref()
            .map(resource_status_to_json);

        let update_result = sqlx::query!(
            r#"
            UPDATE resources
            SET
                account_id = $2,
                resource_schema = $3,
                resource_name = $4,
                labels = $5,
                annotations = $6,
                spec = $7,
                status = $8,
                generation = $9,
                updated_at = $10,
                deleted_at = $11,
                last_event_id = $12,
                status_generation = $14,
                deletion_requested_at = $15,
                owner_references = $16
            WHERE resource_id = $1
              AND (
                    last_event_id IS NULL AND CAST($13 as INT8) IS NULL OR
                    last_event_id IS NOT NULL AND CAST($13 as INT8) IS NOT NULL AND last_event_id = $13
              )
            "#,
            resource_id,
            account_id_str,
            resource_snapshot_schema,
            name_str,
            labels,
            annotations,
            resource_snapshot.spec,
            status,
            generation,
            resource_snapshot.headers.updated_at,
            resource_snapshot.headers.deleted_at,
            last_event_id,
            expected_last_event_id,
            status_generation,
            resource_snapshot.headers.deletion_requested_at,
            owner_references,
        )
        .execute(connection_mut)
        .await
        .map_err(|e: sqlx::Error| {
            if let Some(db_err) = e.as_database_error()
                && db_err.is_unique_violation()
            {
                UpdateResourceError::Duplicate(ResourceDuplicateError {
                    account_id: resource_snapshot.headers.account.did.clone(),
                    schema: resource_snapshot.schema.clone(),
                    name: resource_snapshot.headers.name.clone(),
                })
            } else {
                UpdateResourceError::Internal(e.int_err())
            }
        })?;

        if update_result.rows_affected() == 0 {
            return Err(UpdateResourceError::concurrent_modification());
        }

        Ok(())
    }

    async fn find_resource_id_by_name(
        &self,
        account_id: &odf::AccountID,
        schema: &TypeUri,
        name: &ResourceName,
    ) -> Result<Option<ResourceID>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let account_id_stack = account_id.as_stack_string();
        let account_id_str = account_id_stack.as_str();
        let schema = schema.as_str();
        let name_str = name.as_str();

        let maybe_resource_id = sqlx::query_scalar!(
            r#"
            SELECT resource_id as "id: uuid::Uuid"
            FROM resources
            WHERE account_id = $1
              AND resource_schema = $2
              AND resource_name COLLATE NOCASE = $3
              AND deletion_requested_at IS NULL
            "#,
            account_id_str,
            schema,
            name_str,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        Ok(maybe_resource_id.map(ResourceID::new))
    }

    async fn find_resource_handles_by_ids(
        &self,
        account_id: Option<&odf::AccountID>,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceHandleRow>, InternalError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let account_id_str = account_id.map(ToString::to_string);

        let uids_placeholders =
            sqlite_generate_placeholders_list(ids.len(), NonZeroUsize::new(3).unwrap());

        let query_str = format!(
            r#"
            SELECT
                r.resource_id as id,
                r.resource_schema as schema,
                r.resource_name as name,
                r.account_id as account_id,
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as account_resource_id,
                COALESCE(a.account_name, $2) as account_name,
                r.deletion_requested_at as deletion_requested_at,
                r.deleted_at as deleted_at
            FROM resources r
            LEFT JOIN accounts a ON a.id = r.account_id
            WHERE ($1 IS NULL OR r.account_id = $1)
              AND r.resource_id IN ({uids_placeholders})
            "#,
        );

        let mut query = sqlx::query_as::<_, ResourceHandleRow>(AssertSqlSafe(query_str))
            .bind(account_id_str)
            .bind(DELETED_ACCOUNT_NAME_SENTINEL);
        for id in ids {
            query = query.bind(*id.as_ref());
        }

        let mut rows = query.fetch_all(connection_mut).await.int_err()?;
        sort_into_requested_order(&mut rows, ids.iter().map(|id| *id.as_ref()), |row| row.id);

        Ok(rows)
    }

    async fn touch_live_resources(
        &self,
        account_id: &odf::AccountID,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceID>, InternalError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let account_id_stack = account_id.as_stack_string();
        let account_id_str = account_id_stack.as_str();

        let uids_placeholders =
            sqlite_generate_placeholders_list(ids.len(), NonZeroUsize::new(2).unwrap());

        // Assigning a column its own value changes nothing, but the write takes
        // the database's single write lock, so a concurrent deletion request
        // runs either before this statement or after the transaction
        let query_str = format!(
            r#"
            UPDATE resources
            SET deletion_requested_at = deletion_requested_at
            WHERE account_id = $1
              AND resource_id IN ({uids_placeholders})
              AND deletion_requested_at IS NULL
            RETURNING resource_id
            "#,
        );

        let mut query =
            sqlx::query_scalar::<_, uuid::Uuid>(AssertSqlSafe(query_str)).bind(account_id_str);
        for id in ids {
            query = query.bind(*id.as_ref());
        }

        let touched_ids = query.fetch_all(connection_mut).await.int_err()?;

        Ok(touched_ids.into_iter().map(ResourceID::new).collect())
    }

    async fn resolve_resource_ids_by_names(
        &self,
        account_id: &odf::AccountID,
        schema: &TypeUri,
        names: &[ResourceName],
        visibility: ResourceVisibility,
    ) -> Result<Vec<(ResourceName, ResourceID)>, InternalError> {
        if names.is_empty() {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let account_id_stack = account_id.as_stack_string();
        let account_id_str = account_id_stack.as_str();

        let names_placeholders =
            sqlite_generate_placeholders_list(names.len(), NonZeroUsize::new(3).unwrap());

        // Spelled out rather than bound, so that for live resources the
        // planner can use the partial unique index on names
        let visibility_predicate = visibility_predicate(visibility);

        // Within a name the live resource comes first, then those being
        // deleted, oldest first, then the deleted ones, newest first; the
        // stable sort below keeps that order.
        let query_str = format!(
            r#"
            SELECT
                r.resource_id as id,
                r.resource_name as name
            FROM resources r
            WHERE r.account_id = $1
              AND r.resource_schema = $2
              AND {visibility_predicate}
              AND r.resource_name COLLATE NOCASE IN ({names_placeholders})
            ORDER BY
                r.deleted_at DESC NULLS FIRST,
                r.deletion_requested_at NULLS FIRST,
                r.resource_id
            "#,
        );

        let mut query = sqlx::query_as::<_, (uuid::Uuid, String)>(AssertSqlSafe(query_str))
            .bind(account_id_str)
            .bind(schema.as_str());

        for name in names {
            query = query.bind(name.to_string());
        }

        let mut rows = query.fetch_all(connection_mut).await.int_err()?;
        // Matching is case-insensitive, so the sort key must be too — the
        // stored spelling need not equal the requested one.
        sort_into_requested_order(
            &mut rows,
            names.iter().map(|name| name.to_ascii_lowercase()),
            |(_, name)| name.to_ascii_lowercase(),
        );

        Ok(rows
            .into_iter()
            .map(|(id, name)| (ResourceName::new_unchecked(&name), ResourceID::new(id)))
            .collect())
    }

    async fn search_resource_handles(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
        pagination: PaginationOpts,
    ) -> Result<Vec<ResourceHandleRow>, InternalError> {
        if scope.is_vacuous() {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let limit = i64::try_from(pagination.limit).int_err()?;
        let offset = i64::try_from(pagination.offset).int_err()?;

        let mut query_builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            r#"
            SELECT
                r.resource_id as id,
                r.resource_schema as schema,
                r.resource_name as name,
                r.account_id as account_id,
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as account_resource_id,
                COALESCE(a.account_name, "#,
        );
        query_builder.push_bind(DELETED_ACCOUNT_NAME_SENTINEL);
        query_builder.push(
            r#") as account_name,
                r.deletion_requested_at as deletion_requested_at,
                r.deleted_at as deleted_at
            FROM resources r
            LEFT JOIN accounts a ON a.id = r.account_id
            WHERE "#,
        );

        push_scoped_filter(&mut query_builder, scope, account_id, visibility, filter);
        push_listing_page(&mut query_builder, visibility, limit, offset);

        query_builder
            .build_query_as::<ResourceHandleRow>()
            .fetch_all(connection_mut)
            .await
            .int_err()
    }

    async fn count_search_resource_handles(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
    ) -> Result<usize, InternalError> {
        if scope.is_vacuous() {
            return Ok(0);
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let mut query_builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            r#"
            SELECT COUNT(*) as count
            FROM resources r
            WHERE "#,
        );

        push_scoped_filter(&mut query_builder, scope, account_id, visibility, filter);

        let row = query_builder
            .build_query_scalar::<i64>()
            .fetch_one(connection_mut)
            .await
            .int_err()?;

        usize::try_from(row).int_err()
    }

    async fn find_resource_snapshot(
        &self,
        query: &ResourceRawEventQuery,
    ) -> Result<Option<ResourceSnapshot>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let query_id: &uuid::Uuid = query.id.as_ref();
        let query_schema = query.schema.as_str();
        let maybe_row = sqlx::query_as!(
            ResourceSnapshotRow,
            r#"
            SELECT
                r.resource_id as "id: uuid::Uuid",
                r.account_id as "account_id: odf::AccountID",
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as "account_resource_id!: uuid::Uuid",
                COALESCE(a.account_name, $3) as "account_name!: String",
                r.resource_schema,
                r.resource_name,
                r.labels as "labels: serde_json::Value",
                r.annotations as "annotations: serde_json::Value",
                r.owner_references as "owner_references: serde_json::Value",
                r.spec as "spec: serde_json::Value",
                r.status as "status: serde_json::Value",
                r.generation,
                r.status_generation,
                r.created_at as "created_at: DateTime<Utc>",
                r.updated_at as "updated_at: DateTime<Utc>",
                r.deletion_requested_at as "deletion_requested_at: DateTime<Utc>",
                r.deleted_at as "deleted_at: DateTime<Utc>",
                r.last_event_id
            FROM resources r
            LEFT JOIN accounts a ON a.id = r.account_id
            WHERE r.resource_id = $1
              AND r.resource_schema = $2
            "#,
            query_id,
            query_schema,
            DELETED_ACCOUNT_NAME_SENTINEL,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        Ok(maybe_row.map(ResourceSnapshotRow::into_snapshot))
    }

    async fn find_resource_ids_by_schema_and_label(
        &self,
        account_id: &odf::AccountID,
        schema: &TypeUri,
        label_key: &str,
        label_value: &str,
    ) -> Result<Vec<ResourceID>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let resource_schema = schema.as_str();
        let account_id_stack = account_id.as_stack_string();
        let account_id_str = account_id_stack.as_str();

        let rows = sqlx::query!(
            r#"
            SELECT r.resource_id as "id: uuid::Uuid"
            FROM resources r
            JOIN resource_labels_projection rl ON rl.resource_id = r.resource_id
            WHERE r.account_id = $1
              AND r.resource_schema = $2
              AND rl.label_key = $3
              AND rl.label_value = $4
              AND r.deletion_requested_at IS NULL
            ORDER BY r.created_at ASC, r.resource_id ASC
            "#,
            account_id_str,
            resource_schema,
            label_key,
            label_value,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        Ok(rows
            .into_iter()
            .map(|row| ResourceID::new(row.id))
            .collect())
    }

    async fn find_resource_ids_by_schema_and_label_any_account(
        &self,
        schema: &TypeUri,
        label_key: &str,
        label_value: &str,
    ) -> Result<Vec<ResourceID>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let resource_schema = schema.as_str();

        let rows = sqlx::query!(
            r#"
            SELECT r.resource_id as "id: uuid::Uuid"
            FROM resources r
            JOIN resource_labels_projection rl ON rl.resource_id = r.resource_id
            WHERE r.resource_schema = $1
              AND rl.label_key = $2
              AND rl.label_value = $3
              AND r.deletion_requested_at IS NULL
            ORDER BY r.created_at ASC, r.resource_id ASC
            "#,
            resource_schema,
            label_key,
            label_value,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        Ok(rows
            .into_iter()
            .map(|row| ResourceID::new(row.id))
            .collect())
    }

    async fn find_unsettled_resource_ids(
        &self,
        schema: &TypeUri,
        after: Option<&ResourceID>,
        limit: usize,
    ) -> Result<Vec<ResourceID>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let resource_schema = schema.as_str();
        let after: Option<&uuid::Uuid> = after.map(AsRef::as_ref);
        let limit = i64::try_from(limit).unwrap();

        // One branch per partial index, whose predicate each repeats verbatim
        let resource_ids = sqlx::query_scalar!(
            r#"
            SELECT resource_id AS "resource_id!: uuid::Uuid"
            FROM (
                SELECT resource_id FROM (
                    SELECT resource_id
                    FROM resources
                    WHERE resource_schema = $1
                      AND deletion_requested_at IS NULL AND reconciled_generation < generation
                      AND ($2 IS NULL OR resource_id > $2)
                    ORDER BY resource_id
                    LIMIT $3
                )
                UNION
                SELECT resource_id FROM (
                    SELECT resource_id
                    FROM resources
                    WHERE resource_schema = $1
                      AND deletion_requested_at IS NOT NULL AND deleted_at IS NULL
                      AND ($2 IS NULL OR resource_id > $2)
                    ORDER BY resource_id
                    LIMIT $3
                )
            )
            ORDER BY resource_id
            LIMIT $3
            "#,
            resource_schema,
            after,
            limit,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        Ok(resource_ids.into_iter().map(ResourceID::new).collect())
    }

    async fn find_resource_snapshots_by_schema_and_ids(
        &self,
        schema: &TypeUri,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceSnapshot>, InternalError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let uids_placeholders =
            sqlite_generate_placeholders_list(ids.len(), NonZeroUsize::new(2).unwrap());
        let deleted_account_sentinel = DELETED_ACCOUNT_NAME_SENTINEL;

        let query_str = format!(
            r#"
            SELECT
                r.resource_id as id,
                r.account_id,
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as account_resource_id,
                COALESCE(a.account_name, '{deleted_account_sentinel}') as account_name,
                r.resource_schema,
                r.resource_name,
                r.labels,
                r.annotations,
                r.owner_references,
                r.spec,
                r.status,
                r.generation,
                r.status_generation,
                r.created_at,
                r.updated_at,
                r.deletion_requested_at,
                r.deleted_at,
                r.last_event_id
            FROM resources r
            LEFT JOIN accounts a ON a.id = r.account_id
            WHERE r.resource_schema = $1
              AND r.resource_id IN ({uids_placeholders})
            "#,
        );

        let mut query = sqlx::query_as::<_, ResourceSnapshotRow>(AssertSqlSafe(query_str))
            .bind(schema.as_str());
        for id in ids {
            query = query.bind(*id.as_ref());
        }

        let rows = query.fetch_all(connection_mut).await.int_err()?;

        let mut snapshots_by_id = rows
            .into_iter()
            .map(ResourceSnapshotRow::into_snapshot)
            .map(|snapshot| (snapshot.id, snapshot))
            .collect::<HashMap<_, _>>();

        Ok(ids
            .iter()
            .filter_map(|id| snapshots_by_id.remove(id))
            .collect())
    }

    async fn find_resource_snapshot_by_id(
        &self,
        id: &ResourceID,
    ) -> Result<Option<ResourceSnapshot>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let resource_id: &uuid::Uuid = id.as_ref();
        let maybe_row = sqlx::query_as!(
            ResourceSnapshotRow,
            r#"
            SELECT
                r.resource_id as "id: uuid::Uuid",
                r.account_id as "account_id: odf::AccountID",
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as "account_resource_id!: uuid::Uuid",
                COALESCE(a.account_name, $2) as "account_name!: String",
                r.resource_schema,
                r.resource_name,
                r.labels as "labels: serde_json::Value",
                r.annotations as "annotations: serde_json::Value",
                r.owner_references as "owner_references: serde_json::Value",
                r.spec as "spec: serde_json::Value",
                r.status as "status: serde_json::Value",
                r.generation,
                r.status_generation,
                r.created_at as "created_at: DateTime<Utc>",
                r.updated_at as "updated_at: DateTime<Utc>",
                r.deletion_requested_at as "deletion_requested_at: DateTime<Utc>",
                r.deleted_at as "deleted_at: DateTime<Utc>",
                r.last_event_id
            FROM resources r
            LEFT JOIN accounts a ON a.id = r.account_id
            WHERE r.resource_id = $1
            "#,
            resource_id,
            DELETED_ACCOUNT_NAME_SENTINEL,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        Ok(maybe_row.map(ResourceSnapshotRow::into_snapshot))
    }

    async fn find_resource_snapshots_by_ids(
        &self,
        account_id: &odf::AccountID,
        ids: &[ResourceID],
    ) -> Result<Vec<ResourceSnapshot>, InternalError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let account_id_stack = account_id.as_stack_string();
        let account_id_str = account_id_stack.as_str();
        let uids_placeholders =
            sqlite_generate_placeholders_list(ids.len(), NonZeroUsize::new(2).unwrap());
        let deleted_account_sentinel = DELETED_ACCOUNT_NAME_SENTINEL;

        let query_str = format!(
            r#"
            SELECT
                r.resource_id as id,
                r.account_id,
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as account_resource_id,
                COALESCE(a.account_name, '{deleted_account_sentinel}') as account_name,
                r.resource_schema,
                r.resource_name,
                r.labels,
                r.annotations,
                r.owner_references,
                r.spec,
                r.status,
                r.generation,
                r.status_generation,
                r.created_at,
                r.updated_at,
                r.deletion_requested_at,
                r.deleted_at,
                r.last_event_id
            FROM resources r
            LEFT JOIN accounts a ON a.id = r.account_id
            WHERE r.account_id = $1
              AND r.resource_id IN ({uids_placeholders})
            "#,
        );

        let mut query =
            sqlx::query_as::<_, ResourceSnapshotRow>(AssertSqlSafe(query_str)).bind(account_id_str);
        for id in ids {
            query = query.bind(*id.as_ref());
        }

        let mut rows = query.fetch_all(connection_mut).await.int_err()?;
        sort_into_requested_order(&mut rows, ids.iter().map(|id| *id.as_ref()), |row| row.id);

        Ok(rows
            .into_iter()
            .map(ResourceSnapshotRow::into_snapshot)
            .collect())
    }

    fn list_resource_snapshots(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
        pagination: PaginationOpts,
    ) -> ResourceSnapshotStream<'_> {
        let account_id = account_id.clone();
        let scope = scope.clone();
        let filter = filter.clone();

        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;
            let connection_mut = tr.connection_mut().await?;

            let limit = i64::try_from(pagination.limit).int_err()?;
            let offset = i64::try_from(pagination.offset).int_err()?;

            let mut query_builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                r#"
                SELECT
                    r.resource_id as id,
                    r.account_id,
                    COALESCE(a.resource_id, X'00000000000000000000000000000000') as account_resource_id,
                    COALESCE(a.account_name, "#,
            );
            query_builder.push_bind(DELETED_ACCOUNT_NAME_SENTINEL);
            query_builder.push(
                r#") as account_name,
                    r.resource_schema,
                    r.resource_name,
                    r.labels,
                    r.annotations,
                    r.owner_references,
                    r.spec,
                    r.status,
                    r.generation,
                    r.status_generation,
                    r.created_at,
                    r.updated_at,
                    r.deletion_requested_at,
                    r.deleted_at,
                    r.last_event_id
                FROM resources r
                LEFT JOIN accounts a ON a.id = r.account_id
                WHERE "#,
            );

            push_scoped_filter(&mut query_builder, &scope, &account_id, visibility, &filter);
            push_listing_page(&mut query_builder, visibility, limit, offset);

            let mut query_stream = query_builder
                .build_query_as::<ResourceSnapshotRow>()
                .fetch(connection_mut)
                .map_err(ErrorIntoInternal::int_err);

            while let Some(row) = query_stream.try_next().await? {
                yield Ok(row.into_snapshot());
            }
        })
    }

    async fn summarize_resources(
        &self,
        account_id: odf::AccountID,
    ) -> Result<Vec<ResourceSummaryRow>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let account_id_stack = account_id.as_stack_string();
        let account_id_str = account_id_stack.as_str();

        let rows = sqlx::query!(
            r#"
            SELECT
                resource_schema,
                COUNT(*) as "total_count!: i64",
                SUM(
                    CASE WHEN json_extract(status, '$.phase') = 'Reconciling' THEN 1 ELSE 0 END
                ) as "reconciling_count!: i64",
                SUM(
                    CASE WHEN json_extract(status, '$.phase') = 'Ready' THEN 1 ELSE 0 END
                ) as "ready_count!: i64",
                 SUM(
                    CASE WHEN json_extract(status, '$.phase') = 'Degraded' THEN 1 ELSE 0 END
                ) as "degraded_count!: i64",
                SUM(
                    CASE WHEN json_extract(status, '$.phase') = 'Failed' THEN 1 ELSE 0 END
                ) as "failed_count!: i64",
                SUM(
                    CASE WHEN json_extract(status, '$.phase') = 'Deleting' THEN 1 ELSE 0 END
                ) as "deleting_count!: i64",
                SUM(
                    CASE WHEN json_extract(status, '$.phase') = 'Deleted' THEN 1 ELSE 0 END
                ) as "deleted_count!: i64",
                SUM(
                    CASE
                        WHEN COALESCE(json_extract(status, '$.phase'), 'Pending') = 'Pending'
                        THEN 1
                        ELSE 0
                    END
                ) as "pending_count!: i64"
            FROM resources
            WHERE account_id = $1
            GROUP BY resource_schema
            ORDER BY resource_schema ASC
            "#,
            account_id_str,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        Ok(rows
            .into_iter()
            .map(|row| ResourceSummaryRow {
                schema: row.resource_schema,
                total_count: u64::try_from(row.total_count).unwrap(),
                phase_counts: ResourcePhaseCounts {
                    pending: u64::try_from(row.pending_count).unwrap(),
                    reconciling: u64::try_from(row.reconciling_count).unwrap(),
                    ready: u64::try_from(row.ready_count).unwrap(),
                    degraded: u64::try_from(row.degraded_count).unwrap(),
                    failed: u64::try_from(row.failed_count).unwrap(),
                    deleting: u64::try_from(row.deleting_count).unwrap(),
                    deleted: u64::try_from(row.deleted_count).unwrap(),
                },
            })
            .collect())
    }

    async fn set_purge_deadlines(
        &self,
        deadlines: &[ResourcePurgeDeadline],
    ) -> Result<(), InternalError> {
        if deadlines.is_empty() {
            return Ok(());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        // UUIDs bind as blobs, so the rows go in as bound values, not JSON
        let mut query_builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "WITH deadlines (resource_id, purge_at) AS (VALUES ",
        );
        let mut rows = query_builder.separated(", ");
        for deadline in deadlines {
            rows.push("(")
                .push_bind_unseparated(*deadline.id.as_ref())
                .push_unseparated(", ")
                .push_bind_unseparated(deadline.purge_at)
                .push_unseparated(")");
        }
        query_builder.push(
            ") UPDATE resources SET purge_at = deadlines.purge_at FROM deadlines WHERE \
             resources.resource_id = deadlines.resource_id",
        );

        query_builder
            .build()
            .execute(connection_mut)
            .await
            .int_err()?;

        Ok(())
    }

    async fn find_resources_due_for_purge(
        &self,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ResourceDueForPurge>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = sqlx::query!(
            r#"
            SELECT
                resource_id AS "id: uuid::Uuid",
                resource_schema,
                purge_at AS "purge_at!: DateTime<Utc>"
            FROM resources
            WHERE purge_at IS NOT NULL AND purge_at <= $1
            ORDER BY purge_at ASC, resource_id ASC
            LIMIT $2
            "#,
            now,
            limit,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        Ok(rows
            .into_iter()
            .map(|row| ResourceDueForPurge {
                id: ResourceID::new(row.id),
                schema: TypeUri::new_unchecked(&row.resource_schema),
                purge_at: row.purge_at,
            })
            .collect())
    }

    async fn count_resources_due_for_purge(
        &self,
        now: DateTime<Utc>,
    ) -> Result<u64, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let count = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*) AS "count!: i64"
            FROM resources
            WHERE purge_at IS NOT NULL AND purge_at <= $1
            "#,
            now,
        )
        .fetch_one(connection_mut)
        .await
        .int_err()?;

        u64::try_from(count).int_err()
    }

    async fn claim_resources_for_purge(
        &self,
        ids: &[ResourceID],
        now: DateTime<Utc>,
    ) -> Result<Vec<ResourceID>, InternalError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let mut query_builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "UPDATE resources SET purge_at = NULL WHERE resource_id IN ",
        );
        sqlite_push_bind_list(&mut query_builder, ids.iter().map(|id| *id.as_ref()));
        query_builder
            .push(" AND purge_at IS NOT NULL AND purge_at <= ")
            .push_bind(now)
            .push(" RETURNING resource_id");

        let claimed_ids: Vec<uuid::Uuid> = query_builder
            .build_query_scalar()
            .fetch_all(connection_mut)
            .await
            .int_err()?;

        Ok(claimed_ids.into_iter().map(ResourceID::new).collect())
    }

    async fn purge_resources(&self, ids: &[ResourceID]) -> Result<(), InternalError> {
        if ids.is_empty() {
            return Ok(());
        }

        for listener in &self.removal_listeners {
            listener.on_resources_removed(ids).await?;
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let mut query_builder =
            sqlx::QueryBuilder::<sqlx::Sqlite>::new("DELETE FROM resources WHERE resource_id IN ");
        sqlite_push_bind_list(&mut query_builder, ids.iter().map(|id| *id.as_ref()));

        query_builder
            .build()
            .execute(connection_mut)
            .await
            .int_err()?;

        Ok(())
    }

    async fn find_nearest_purge_at(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        sqlx::query_scalar!(
            r#"
            SELECT purge_at AS "purge_at!: DateTime<Utc>"
            FROM resources
            WHERE purge_at IS NOT NULL AND purge_at > $1
            ORDER BY purge_at ASC
            LIMIT 1
            "#,
            now,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reorders `rows` to follow the order of `requested`, keyed by `key_of`.
///
/// A bare `IN (...)` makes no ordering promise, so the row order would
/// otherwise be whatever the scan produced. Postgres pins this in SQL with
/// `array_position`, which `SQLite` has no equivalent of; sorting here keeps
/// the two backends — and the in-memory one, which iterates the request slice —
/// answering identically.
///
/// Rows whose key is not in `requested` cannot occur (every row matched the
/// `IN` list), but are sorted last rather than dropped, so a future caller
/// widening the predicate does not lose data silently.
fn sort_into_requested_order<Row, Key: std::hash::Hash + Eq>(
    rows: &mut [Row],
    requested: impl IntoIterator<Item = Key>,
    key_of: impl Fn(&Row) -> Key,
) {
    let position: HashMap<Key, usize> = requested
        .into_iter()
        .enumerate()
        .map(|(index, key)| (key, index))
        .collect();

    rows.sort_by_key(|row| position.get(&key_of(row)).copied().unwrap_or(usize::MAX));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn visibility_predicate(visibility: ResourceVisibility) -> &'static str {
    match visibility {
        ResourceVisibility::Active => "r.deletion_requested_at IS NULL",
        ResourceVisibility::IncludeDeleting => "r.deleted_at IS NULL",
        ResourceVisibility::IncludeDeleted => "1 = 1",
        ResourceVisibility::DeletedOnly => "r.deletion_requested_at IS NOT NULL",
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The order of listings and searches, see
/// [`ResourceRepository::list_resource_snapshots`]. Repeats the expressions of
/// the indexes in that order.
fn listing_order(visibility: ResourceVisibility) -> &'static str {
    if visibility.includes_deleted() {
        "COALESCE(r.deleted_at, r.deletion_requested_at) DESC NULLS FIRST, r.updated_at DESC, \
         r.resource_id DESC"
    } else {
        "r.updated_at DESC, r.resource_id DESC"
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Appends the `WHERE` body shared by searches, counts and listings: the
/// visibility, the scope and the filter.
fn push_scoped_filter(
    query_builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>,
    scope: &ResourceScope,
    account_id: &odf::AccountID,
    visibility: ResourceVisibility,
    filter: &ResourceSearchFilter,
) {
    query_builder.push(visibility_predicate(visibility));
    push_scope_predicate(query_builder, scope, account_id);
    push_owner_predicate(query_builder, filter.owner_id);
    push_target_predicate(query_builder, filter.target_dataset_ids.as_deref());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Appends the listing order and the page.
fn push_listing_page(
    query_builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>,
    visibility: ResourceVisibility,
    limit: i64,
    offset: i64,
) {
    query_builder
        .push(" ORDER BY ")
        .push(listing_order(visibility))
        .push(" LIMIT ")
        .push_bind(limit)
        .push(" OFFSET ")
        .push_bind(offset);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Appends the bare predicate matching `query`'s one active mode, with no
/// leading connective so it can be combined either way.
fn push_query_predicate(
    query_builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>,
    query: &ResourceQuery,
) {
    match query {
        ResourceQuery::ExactNames(names) => {
            query_builder.push("r.resource_name COLLATE NOCASE IN (");
            let mut separated = query_builder.separated(", ");
            for name in names {
                separated.push_bind(name.to_string());
            }
            query_builder.push(")");
        }
        ResourceQuery::ExactIds(ids) => {
            query_builder.push("r.resource_id IN ");
            sqlite_push_bind_list(query_builder, ids.iter().map(|id| *id.as_ref()));
        }
        // An ID is matched exactly above; only a pattern is LIKE-escaped.
        ResourceQuery::NamePattern(pattern) => {
            query_builder.push("r.resource_name LIKE ");
            query_builder.push_bind(sql_like_escape_pattern(pattern));
            query_builder.push(r#" ESCAPE '\' COLLATE NOCASE"#);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Appends the scope predicate, **including the account**: one `OR` group per
/// type, each pairing the schema with that type's own query.
///
/// The account lives inside each OR-group rather than as one outer
/// `r.account_id = ?`, because a row may name its own account; rows that do not
/// use `default_account_id`. `AnyType` spans one account, so it keeps the
/// single outer term.
fn push_scope_predicate(
    query_builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>,
    scope: &ResourceScope,
    default_account_id: &odf::AccountID,
) {
    let push_account = |query_builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>,
                        account_id: &odf::AccountID| {
        query_builder.push("r.account_id = ");
        query_builder.push_bind(account_id.to_string());
    };

    match scope {
        ResourceScope::AnyType {
            query,
            account_id,
            label_pairs,
        } => {
            query_builder.push(" AND ");
            push_account(
                query_builder,
                account_id.as_ref().unwrap_or(default_account_id),
            );
            if let Some(query) = query {
                query_builder.push(" AND ");
                push_query_predicate(query_builder, query);
            }
            push_label_filter_predicates(query_builder, label_pairs);
        }
        ResourceScope::Types(types) => {
            // An empty scope matches nothing; without this the `OR` chain would
            // collapse to an always-true `AND ()`.
            if types.is_empty() {
                query_builder.push(" AND 1 = 0");
                return;
            }

            query_builder.push(" AND (");
            for (index, entry) in types.iter().enumerate() {
                if index > 0 {
                    query_builder.push(" OR ");
                }
                query_builder.push("(");
                push_account(
                    query_builder,
                    entry.effective_account_id(default_account_id),
                );
                query_builder.push(" AND r.resource_schema = ");
                query_builder.push_bind(entry.schema.as_str().to_owned());
                if let Some(query) = &entry.query {
                    query_builder.push(" AND ");
                    push_query_predicate(query_builder, query);
                }
                // Inside the branch, so each row filters by its own labels and
                // the rows stay a disjunction.
                push_label_filter_predicates(query_builder, &entry.label_pairs);
                query_builder.push(")");
            }
            query_builder.push(")");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Appends one label-projection predicate per `(key, value)` pair.
fn push_label_filter_predicates(
    query_builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>,
    label_pairs: &[ResourceLabelPair],
) {
    for (key, value) in label_pairs {
        query_builder.push(
            " AND EXISTS (SELECT 1 FROM resource_labels_projection rl WHERE rl.resource_id = \
             r.resource_id AND rl.label_key = ",
        );
        query_builder.push_bind(key.to_string());
        query_builder.push(" AND rl.label_value = ");
        query_builder.push_bind(value.clone());
        query_builder.push(")");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn push_owner_predicate(
    query_builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>,
    owner_id: Option<ResourceID>,
) {
    let Some(owner_id) = owner_id else {
        return;
    };

    query_builder.push(
        " AND EXISTS (SELECT 1 FROM resource_owners_projection ro WHERE ro.resource_id = \
         r.resource_id AND ro.owner_id = ",
    );
    query_builder.push_bind(*owner_id.as_ref());
    query_builder.push(")");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn push_target_predicate(
    query_builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>,
    target_dataset_ids: Option<&[odf::DatasetID]>,
) {
    let Some(target_dataset_ids) = target_dataset_ids else {
        return;
    };

    query_builder.push(
        " AND EXISTS (SELECT 1 FROM resource_target_datasets_projection td WHERE td.resource_id = \
         r.resource_id AND td.dataset_id IN (",
    );
    let mut ids = query_builder.separated(", ");
    for id in target_dataset_ids {
        ids.push_bind(id.to_string());
    }
    query_builder.push("))");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

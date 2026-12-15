// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::{PaginationOpts, TransactionRefT, sql_like_escape_pattern};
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
    ResourceSnapshotUpdate,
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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn ResourceRepository)]
pub struct PostgresResourceRepository {
    transaction: TransactionRefT<sqlx::Postgres>,
    removal_listeners: Vec<Arc<dyn ResourceRemovalListener>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Calls `$callback!` with `$args` followed by two string literals: the `WHERE`
/// predicate of the visibility and its listing order, see
/// [`ResourceRepository::list_resource_snapshots`]. Each visibility gets a query
/// text of its own: as bound flags, the predicate and the order would keep a
/// generic plan from reading the partial index of deleted resources, or any
/// index in order. The orders repeat the expressions of those indexes.
macro_rules! with_visibility_sql {
    ($visibility:expr, $callback:ident!($($args:tt)*)) => {
        match $visibility {
            ResourceVisibility::Active => $callback!(
                $($args)*
                "r.deletion_requested_at IS NULL",
                "r.updated_at DESC, r.resource_id DESC"
            ),
            ResourceVisibility::IncludeDeleting => $callback!(
                $($args)*
                "r.deleted_at IS NULL",
                "r.updated_at DESC, r.resource_id DESC"
            ),
            // The deletion time is NULL for live resources, which come first
            ResourceVisibility::IncludeDeleted => $callback!(
                $($args)*
                "TRUE",
                "COALESCE(r.deleted_at, r.deletion_requested_at) DESC NULLS FIRST,
                 r.updated_at DESC,
                 r.resource_id DESC"
            ),
            ResourceVisibility::DeletedOnly => $callback!(
                $($args)*
                "r.deletion_requested_at IS NOT NULL",
                "COALESCE(r.deleted_at, r.deletion_requested_at) DESC NULLS FIRST,
                 r.updated_at DESC,
                 r.resource_id DESC"
            ),
        }
    };
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs a search over `resources r LEFT JOIN accounts a` with the given row type
/// and `SELECT` list: the scope, visibility, owner and target filters, the
/// listing order and the page. `$then` receives the built query as `$query`.
///
/// An owner takes a query text of its own: made conditional by an OR, the
/// subquery can't become a join, which starts at the few rows of the owner.
macro_rules! search_resources_query {
    (
        $row:ident,
        $select:tt,
        $flat:ident,
        $visibility:ident,
        $owner_id:ident,
        $target_dataset_ids:ident,
        $limit:ident,
        $offset:ident,
        |$query:ident| $then:expr
    ) => {
        match $owner_id {
            Some(owner_id) => with_visibility_sql!(
                $visibility,
                search_resources_query!(
                    @query $row, $select, $flat, $target_dataset_ids, $limit, $offset,
                    |$query| $then,
                    "AND EXISTS (
                        SELECT 1
                        FROM resource_owners_projection ro
                        WHERE ro.resource_id = r.resource_id
                          AND ro.owner_id = $15
                    )",
                    [owner_id],
                )
            ),
            None => with_visibility_sql!(
                $visibility,
                search_resources_query!(
                    @query $row, $select, $flat, $target_dataset_ids, $limit, $offset,
                    |$query| $then, "", [],
                )
            ),
        }
    };
    (
        @query $row:ident, $select:tt, $flat:ident, $target_dataset_ids:ident,
        $limit:ident, $offset:ident,
        |$query:ident| $then:expr,
        $owner_condition:tt, [$($owner_id:expr)?], $visibility_predicate:tt, $order:tt
    ) => {{
        let $query = sqlx::query_as!(
            $row,
            $select + r#"
            FROM resources r
            LEFT JOIN accounts a ON a.id = r.account_id
            WHERE "# + $visibility_predicate + r#"
              -- Implied by the EXISTS below, but lets the planner read the rows
              -- of one account and type from an index, in order. A generic plan
              -- cannot drop the IS NULL branches, so the ANY gives it the account
              -- as an index condition.
              AND r.account_id = ANY($1::text[])
              AND ($12::text IS NULL OR r.account_id = $12)
              AND ($13::text IS NULL OR r.resource_schema = $13)
              -- The resources of the targets are read once, from their index. When
              -- no targets are given the condition is gone from the plan.
              AND ($14::text[] IS NULL OR r.resource_id = ANY(ARRAY(
                  SELECT td.resource_id
                  FROM resource_target_datasets_projection td
                  WHERE td.dataset_id = ANY($14)
              )))
              "# + $owner_condition + r#"
              -- Each type carries its own query, account and label pairs,
              -- re-paired here. A NULL schema array means "every type", in
              -- which case the single row of query columns applies uniformly.
              -- The account is inside the EXISTS so a row may span an account
              -- of its own.
              AND EXISTS (
                  SELECT 1
                  FROM UNNEST(
                           COALESCE($2::text[], ARRAY[NULL]::text[]),
                           $3::text[],
                           $4::text[],
                           $5::text[],
                           $1::text[]
                       ) WITH ORDINALITY
                         AS f(schema, name_pattern, exact_names, exact_ids, account_id, rn)
                  WHERE r.account_id = f.account_id
                    AND (f.schema IS NULL OR r.resource_schema = f.schema)
                    AND (f.name_pattern IS NULL
                         OR r.resource_name ILIKE f.name_pattern ESCAPE '\')
                    AND (f.exact_names IS NULL
                         OR LOWER(r.resource_name) = ANY(STRING_TO_ARRAY(f.exact_names, ',')))
                    AND (f.exact_ids IS NULL
                         OR r.resource_id = ANY(CAST(STRING_TO_ARRAY(f.exact_ids, ',') AS uuid[])))
                    -- Every label pair belonging to THIS row must be present.
                    -- Pairs are matched to their row by number rather than
                    -- delimiter-joined, since label text is free-form.
                    AND NOT EXISTS (
                        SELECT 1
                        FROM UNNEST($6::int[], $7::text[], $8::text[]) AS l(rn, k, v)
                        WHERE l.rn = f.rn
                          AND NOT EXISTS (
                              SELECT 1
                              FROM resource_labels_projection rl
                              WHERE rl.resource_id = r.resource_id
                                AND rl.label_key = l.k
                                AND rl.label_value = l.v
                          )
                    )
              )
            ORDER BY "# + $order + r#"
            LIMIT $9 OFFSET $11
            "#,
            $flat.account_ids(),
            $flat.schemas() as _,
            $flat.name_patterns() as _,
            $flat.exact_names() as _,
            $flat.exact_ids() as _,
            $flat.label_row_numbers(),
            $flat.label_keys(),
            $flat.label_values(),
            $limit,
            DELETED_ACCOUNT_NAME_SENTINEL,
            $offset,
            $flat.only_account_id(),
            $flat.only_schema(),
            $target_dataset_ids.as_deref(),
            $($owner_id,)?
        );
        $then
    }};
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ResourceRepository for PostgresResourceRepository {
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

        // A taken name must not fail the statement: a failed statement aborts the
        // whole Postgres transaction, and the caller retries in the same one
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
            ON CONFLICT (account_id, resource_schema, LOWER(resource_name))
                WHERE deletion_requested_at IS NULL
                DO NOTHING
            "#,
            resource_id,
            account_id_str,
            resource_snapshot.schema.as_str(),
            resource_snapshot.headers.name.as_str(),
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
        let resource_update = ResourceSnapshotUpdate {
            snapshot: resource_snapshot.clone(),
            expected_last_event_id,
        };

        self.update_resources(std::slice::from_ref(&resource_update))
            .await
    }

    async fn update_resources(
        &self,
        resource_updates: &[ResourceSnapshotUpdate],
    ) -> Result<(), UpdateResourceError> {
        if resource_updates.is_empty() {
            return Ok(());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let mut query_builder = sqlx::QueryBuilder::<sqlx::Postgres>::new(
            r#"
            WITH resource_updates(
                resource_id,
                account_id,
                resource_schema,
                resource_name,
                labels,
                annotations,
                owner_references,
                spec,
                status,
                generation,
                status_generation,
                updated_at,
                deletion_requested_at,
                deleted_at,
                last_event_id,
                expected_last_event_id
            ) AS (
            "#,
        );

        query_builder.push_values(resource_updates, |mut b, resource_update| {
            let resource_snapshot = &resource_update.snapshot;

            b.push_bind(*resource_snapshot.id.as_ref())
                .push_bind(
                    resource_snapshot
                        .headers
                        .account
                        .did
                        .as_stack_string()
                        .to_string(),
                )
                .push_bind(resource_snapshot.schema.to_string())
                .push_bind(resource_snapshot.headers.name.to_string())
                .push_bind(resource_labels_to_json(&resource_snapshot.headers.labels))
                .push_bind(resource_annotations_to_json(
                    &resource_snapshot.headers.annotations,
                ))
                .push_bind(resource_owner_references_to_json(
                    resource_snapshot.headers.owner_references.as_ref(),
                ))
                .push_bind(resource_snapshot.spec.clone())
                .push_bind(
                    resource_snapshot
                        .status
                        .as_ref()
                        .map(resource_status_to_json),
                )
                .push_bind(i64::try_from(resource_snapshot.headers.generation).unwrap())
                .push_bind(i64::try_from(resource_snapshot.headers.status_generation).unwrap())
                .push_bind(resource_snapshot.headers.updated_at)
                .push_bind(resource_snapshot.headers.deletion_requested_at)
                .push_bind(resource_snapshot.headers.deleted_at)
                .push_bind(resource_snapshot.last_event_id.map(EventID::into_inner))
                .push_bind(
                    resource_update
                        .expected_last_event_id
                        .map(EventID::into_inner),
                );
        });

        query_builder.push(
            r#"
            ),
            matched_resource_updates AS (
                SELECT u.*
                FROM resource_updates AS u
                JOIN resources AS r
                    ON r.resource_id = u.resource_id
                    AND (
                        r.last_event_id IS NULL AND u.expected_last_event_id IS NULL OR
                        r.last_event_id = u.expected_last_event_id
                    )
            )
            UPDATE resources AS r
            SET
                account_id = u.account_id,
                resource_schema = u.resource_schema,
                resource_name = u.resource_name,
                labels = u.labels,
                annotations = u.annotations,
                owner_references = u.owner_references,
                spec = u.spec,
                status = u.status,
                generation = u.generation,
                status_generation = u.status_generation,
                updated_at = u.updated_at,
                deletion_requested_at = u.deletion_requested_at,
                deleted_at = u.deleted_at,
                last_event_id = u.last_event_id
            FROM matched_resource_updates AS u
            WHERE r.resource_id = u.resource_id
              -- Repeated outside the CTE: a write blocked on the row lock re-checks only
              -- this clause against the committed row, never the CTE snapshot
              AND (
                  r.last_event_id IS NULL AND u.expected_last_event_id IS NULL OR
                  r.last_event_id = u.expected_last_event_id
              )
              AND (SELECT COUNT(*) FROM matched_resource_updates) =
            "#,
        );
        query_builder.push_bind(i64::try_from(resource_updates.len()).unwrap());

        let update_result = query_builder
            .build()
            .execute(connection_mut)
            .await
            .map_err(|e: sqlx::Error| {
                if let Some(db_err) = e.as_database_error()
                    && db_err.is_unique_violation()
                {
                    let resource_snapshot = &resource_updates[0].snapshot;
                    UpdateResourceError::Duplicate(ResourceDuplicateError {
                        account_id: resource_snapshot.headers.account.did.clone(),
                        schema: resource_snapshot.schema.clone(),
                        name: resource_snapshot.headers.name.clone(),
                    })
                } else {
                    UpdateResourceError::Internal(e.int_err())
                }
            })?;

        if update_result.rows_affected() != u64::try_from(resource_updates.len()).unwrap() {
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

        let maybe_resource_id = sqlx::query_scalar!(
            r#"
            SELECT resource_id as "id: uuid::Uuid"
            FROM resources
            WHERE account_id = $1
              AND resource_schema = $2
              AND LOWER(resource_name) = LOWER($3)
              AND deletion_requested_at IS NULL
            "#,
            account_id_stack.as_str(),
            schema.as_str(),
            name.as_str(),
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

        let account_id = account_id.map(ToString::to_string);
        let ids = ids.iter().map(|id| *id.as_ref()).collect::<Vec<_>>();

        let rows = sqlx::query_as!(
            ResourceHandleRow,
            r#"
            SELECT
                r.resource_id as "id: uuid::Uuid",
                r.resource_schema as schema,
                r.resource_name as name,
                r.account_id as "account_id: odf::AccountID",
                -- LEFT JOIN: a.resource_id is NULL only when the owning account
                -- row is gone (deletion racing async cleanup), same case the
                -- account_name sentinel covers. Substitute the nil resource id.
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "account_resource_id!: uuid::Uuid",
                COALESCE(a.account_name, $3) as "account_name!",
                r.deletion_requested_at,
                r.deleted_at
            FROM resources r
            LEFT JOIN accounts a ON a.id = r.account_id
            WHERE ($1::text IS NULL OR r.account_id = $1)
              AND r.resource_id = ANY($2)
            -- Request order, matching the in-memory backend: callers pair the
            -- result back to the IDs they asked for. Without this the row order
            -- is whatever the scan happens to produce.
            ORDER BY array_position($2, r.resource_id)
            "#,
            account_id.as_deref(),
            &ids,
            DELETED_ACCOUNT_NAME_SENTINEL,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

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
        let ids = ids.iter().map(|id| *id.as_ref()).collect::<Vec<_>>();

        // Assigning a column its own value takes the row lock and changes
        // nothing, `last_event_id` included, so a writer's compare-and-set
        // still holds after the touch; a trigger on `resources` would fire,
        // though. Blocked on a concurrent write, the statement re-checks its
        // `WHERE` against the committed row: a deletion requested meanwhile
        // leaves the row out.
        let touched_ids = sqlx::query_scalar!(
            r#"
            UPDATE resources
            SET deletion_requested_at = deletion_requested_at
            WHERE account_id = $1
              AND resource_id = ANY($2)
              AND deletion_requested_at IS NULL
            RETURNING resource_id as "id: uuid::Uuid"
            "#,
            account_id_stack.as_str(),
            &ids,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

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
        let lowercase_names = names
            .iter()
            .map(|n| n.to_ascii_lowercase())
            .collect::<Vec<_>>();

        // Request order, matching the in-memory backend: callers pair the
        // result back to the names they asked for. Without it the row order is
        // whatever the scan happens to produce. Two statements rather than a
        // bound flag, so that for live resources the planner can use the
        // partial unique index on names.
        let rows = match visibility {
            ResourceVisibility::Active => sqlx::query!(
                r#"
                SELECT
                    r.resource_id as "id: uuid::Uuid",
                    r.resource_name as name
                FROM resources r
                WHERE r.account_id = $1
                  AND r.resource_schema = $2
                  AND LOWER(r.resource_name) = ANY($3)
                  AND r.deletion_requested_at IS NULL
                ORDER BY
                    array_position($3, LOWER(r.resource_name)),
                    r.resource_id
                "#,
                account_id_stack.as_str(),
                schema.as_str(),
                &lowercase_names,
            )
            .fetch_all(connection_mut)
            .await
            .int_err()?
            .into_iter()
            .map(|row| (row.name, row.id))
            .collect::<Vec<_>>(),
            // Within a name the live resource comes first, then those being
            // deleted, oldest first, then the deleted ones, newest first
            ResourceVisibility::IncludeDeleting
            | ResourceVisibility::IncludeDeleted
            | ResourceVisibility::DeletedOnly => sqlx::query!(
                r#"
                SELECT
                    r.resource_id as "id: uuid::Uuid",
                    r.resource_name as name
                FROM resources r
                WHERE r.account_id = $1
                  AND r.resource_schema = $2
                  AND LOWER(r.resource_name) = ANY($3)
                  AND (r.deletion_requested_at IS NOT NULL OR $4)
                  AND (r.deleted_at IS NULL OR $5)
                ORDER BY
                    array_position($3, LOWER(r.resource_name)),
                    r.deleted_at DESC NULLS FIRST,
                    r.deletion_requested_at NULLS FIRST,
                    r.resource_id
                "#,
                account_id_stack.as_str(),
                schema.as_str(),
                &lowercase_names,
                visibility.includes_live(),
                visibility.includes_deleted(),
            )
            .fetch_all(connection_mut)
            .await
            .int_err()?
            .into_iter()
            .map(|row| (row.name, row.id))
            .collect(),
        };

        Ok(rows
            .into_iter()
            .map(|(name, id)| (ResourceName::new_unchecked(&name), ResourceID::new(id)))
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
        let flat = FlatScope::new(scope, account_id);
        let owner_id = filter.owner_id.map(|id| *id.as_ref());
        let target_dataset_ids = target_dataset_id_strings(filter);
        if flat.vacuous {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let limit = i64::try_from(pagination.limit).int_err()?;
        let offset = i64::try_from(pagination.offset).int_err()?;

        search_resources_query!(
            ResourceHandleRow,
            r#"
            SELECT
                r.resource_id as "id: uuid::Uuid",
                r.resource_schema as schema,
                r.resource_name as name,
                r.account_id as "account_id: odf::AccountID",
                -- Account row may be missing during async cleanup.
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "account_resource_id!: uuid::Uuid",
                COALESCE(a.account_name, $10) as "account_name!",
                r.deletion_requested_at,
                r.deleted_at
            "#,
            flat,
            visibility,
            owner_id,
            target_dataset_ids,
            limit,
            offset,
            |query| query.fetch_all(connection_mut).await.int_err()
        )
    }

    async fn count_search_resource_handles(
        &self,
        account_id: &odf::AccountID,
        scope: &ResourceScope,
        visibility: ResourceVisibility,
        filter: &ResourceSearchFilter,
    ) -> Result<usize, InternalError> {
        let flat = FlatScope::new(scope, account_id);
        let owner_id = filter.owner_id.map(|id| *id.as_ref());
        let target_dataset_ids = target_dataset_id_strings(filter);
        if flat.vacuous {
            return Ok(0);
        }

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        // A query text per owner presence and visibility, see
        // `search_resources_query!`. A count has no order.
        macro_rules! count {
            (
                $owner_condition:tt, [$($owner_id:expr)?], $visibility_predicate:tt, $_order:tt
            ) => {
                sqlx::query!(
                    r#"
                    SELECT COUNT(*) AS "count!: i64"
                    FROM resources r
                    WHERE "# + $visibility_predicate + r#"
                      -- Implied by the EXISTS below, see `search_resources_query!`.
                      AND r.account_id = ANY($1::text[])
                      AND ($9::text IS NULL OR r.account_id = $9)
                      AND ($10::text IS NULL OR r.resource_schema = $10)
                      AND ($11::text[] IS NULL OR r.resource_id = ANY(ARRAY(
                          SELECT td.resource_id
                          FROM resource_target_datasets_projection td
                          WHERE td.dataset_id = ANY($11)
                      )))
                      "# + $owner_condition + r#"
                      -- Each type carries its own query, account and label pairs,
                      -- re-paired here. See `search_resources_query!` for the shape.
                      AND EXISTS (
                          SELECT 1
                          FROM UNNEST(
                                   COALESCE($2::text[], ARRAY[NULL]::text[]),
                                   $3::text[],
                                   $4::text[],
                                   $5::text[],
                                   $1::text[]
                               ) WITH ORDINALITY
                                 AS f(schema, name_pattern, exact_names, exact_ids, account_id, rn)
                          WHERE r.account_id = f.account_id
                            AND (f.schema IS NULL OR r.resource_schema = f.schema)
                            AND (f.name_pattern IS NULL
                                 OR r.resource_name ILIKE f.name_pattern ESCAPE '\')
                            AND (f.exact_names IS NULL
                                 OR LOWER(r.resource_name) = ANY(STRING_TO_ARRAY(f.exact_names, ',')))
                            AND (f.exact_ids IS NULL
                                 OR r.resource_id = ANY(CAST(STRING_TO_ARRAY(f.exact_ids, ',') AS uuid[])))
                            AND NOT EXISTS (
                                SELECT 1
                                FROM UNNEST($6::int[], $7::text[], $8::text[]) AS l(rn, k, v)
                                WHERE l.rn = f.rn
                                  AND NOT EXISTS (
                                      SELECT 1
                                      FROM resource_labels_projection rl
                                      WHERE rl.resource_id = r.resource_id
                                        AND rl.label_key = l.k
                                        AND rl.label_value = l.v
                                  )
                            )
                      )
                    "#,
                    flat.account_ids(),
                    flat.schemas() as _,
                    flat.name_patterns() as _,
                    flat.exact_names() as _,
                    flat.exact_ids() as _,
                    flat.label_row_numbers(),
                    flat.label_keys(),
                    flat.label_values(),
                    flat.only_account_id(),
                    flat.only_schema(),
                    target_dataset_ids.as_deref(),
                    $($owner_id,)?
                )
                .fetch_one(connection_mut)
                .await
                .int_err()?
                .count
            };
        }

        let count = match owner_id {
            Some(owner_id) => with_visibility_sql!(
                visibility,
                count!(
                    "AND EXISTS (
                        SELECT 1
                        FROM resource_owners_projection ro
                        WHERE ro.resource_id = r.resource_id
                          AND ro.owner_id = $12
                    )",
                    [owner_id],
                )
            ),
            None => with_visibility_sql!(visibility, count!("", [],)),
        };

        usize::try_from(count).int_err()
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
                -- Account row may be missing during async cleanup.
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "account_resource_id!: uuid::Uuid",
                COALESCE(a.account_name, $3) as "account_name!",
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
            account_id_stack.as_str(),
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

        let after: Option<&uuid::Uuid> = after.map(AsRef::as_ref);

        // One branch per partial index, whose predicate each repeats verbatim
        let resource_ids = sqlx::query_scalar!(
            r#"
            SELECT resource_id AS "resource_id!: uuid::Uuid"
            FROM (
                (
                    SELECT resource_id
                    FROM resources
                    WHERE resource_schema = $1
                      AND deletion_requested_at IS NULL
                      AND COALESCE((status ->> 'reconciledGeneration')::BIGINT, 0) < generation
                      AND ($2::UUID IS NULL OR resource_id > $2)
                    ORDER BY resource_id
                    LIMIT $3
                )
                UNION
                (
                    SELECT resource_id
                    FROM resources
                    WHERE resource_schema = $1
                      AND deletion_requested_at IS NOT NULL AND deleted_at IS NULL
                      AND ($2::UUID IS NULL OR resource_id > $2)
                    ORDER BY resource_id
                    LIMIT $3
                )
            ) AS unsettled
            ORDER BY resource_id
            LIMIT $3
            "#,
            schema.as_str(),
            after,
            i64::try_from(limit).unwrap(),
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

        let ids = ids.iter().map(|id| *id.as_ref()).collect::<Vec<_>>();
        let rows = sqlx::query_as::<_, ResourceSnapshotRow>(
            r#"
            SELECT
                r.resource_id as id,
                r.account_id,
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as account_resource_id,
                COALESCE(a.account_name, $3) as account_name,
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
              AND r.resource_id = ANY($2)
            "#,
        )
        .bind(schema.as_str())
        .bind(&ids)
        .bind(DELETED_ACCOUNT_NAME_SENTINEL)
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        let mut snapshots_by_id = rows
            .into_iter()
            .map(ResourceSnapshotRow::into_snapshot)
            .map(|snapshot| (snapshot.id, snapshot))
            .collect::<HashMap<_, _>>();

        Ok(ids
            .into_iter()
            .filter_map(|id| snapshots_by_id.remove(&ResourceID::new(id)))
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
                -- LEFT JOIN: a.resource_id is NULL only when the owning account
                -- row is gone (deletion racing async cleanup), same case the
                -- account_name sentinel covers. Substitute the nil resource id.
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "account_resource_id!: uuid::Uuid",
                COALESCE(a.account_name, $2) as "account_name!",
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
        let ids = ids.iter().map(|id| *id.as_ref()).collect::<Vec<_>>();
        let rows = sqlx::query_as!(
            ResourceSnapshotRow,
            r#"
            SELECT
                r.resource_id as "id: uuid::Uuid",
                r.account_id as "account_id: odf::AccountID",
                -- LEFT JOIN: a.resource_id is NULL only when the owning account
                -- row is gone (deletion racing async cleanup), same case the
                -- account_name sentinel covers. Substitute the nil resource id.
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "account_resource_id!: uuid::Uuid",
                COALESCE(a.account_name, $3) as "account_name!",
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
              AND r.resource_id = ANY($2)
            -- Request order, matching the in-memory backend: callers pair the
            -- result back to the IDs they asked for. Without this the row order
            -- is whatever the scan happens to produce.
            ORDER BY array_position($2, r.resource_id)
            "#,
            account_id_stack.as_str(),
            &ids,
            DELETED_ACCOUNT_NAME_SENTINEL,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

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
        let flat = FlatScope::new(scope, account_id);
        let owner_id = filter.owner_id.map(|id| *id.as_ref());
        let target_dataset_ids = target_dataset_id_strings(filter);

        Box::pin(async_stream::stream! {
            if flat.vacuous {
                return;
            }

            let mut tr = self.transaction.lock().await;
            let connection_mut = tr.connection_mut().await?;

            // The account travels inside `flat`, which owns its strings, so the
            // stream borrows nothing from the caller's `account_id`.
            let limit = i64::try_from(pagination.limit).int_err()?;
            let offset = i64::try_from(pagination.offset).int_err()?;

            let mut query_stream = search_resources_query!(
                ResourceSnapshotRow,
                r#"
                SELECT
                    r.resource_id as "id: uuid::Uuid",
                    r.account_id as "account_id: odf::AccountID",
                    -- LEFT JOIN: a.resource_id is NULL only when the owning account
                    -- row is gone (deletion racing async cleanup), same case the
                    -- account_name sentinel covers. Substitute the nil resource id.
                    COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "account_resource_id!: uuid::Uuid",
                    COALESCE(a.account_name, $10) as "account_name!",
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
                "#,
                flat,
                visibility,
                owner_id,
                target_dataset_ids,
                limit,
                offset,
                |query| query.fetch(connection_mut)
            )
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

        let rows = sqlx::query!(
            r#"
            SELECT
                resource_schema,
                COUNT(*) as "total_count!",
                COUNT(*) FILTER (WHERE status ->> 'phase' = 'Reconciling') as "reconciling_count!",
                COUNT(*) FILTER (WHERE status ->> 'phase' = 'Ready') as "ready_count!",
                COUNT(*) FILTER (WHERE status ->> 'phase' = 'Degraded') as "degraded_count!",
                COUNT(*) FILTER (WHERE status ->> 'phase' = 'Failed') as "failed_count!",
                COUNT(*) FILTER (WHERE status ->> 'phase' = 'Deleting') as "deleting_count!",
                COUNT(*) FILTER (WHERE status ->> 'phase' = 'Deleted') as "deleted_count!",
                COUNT(*) FILTER (
                    WHERE COALESCE(status ->> 'phase', 'Pending') = 'Pending'
                ) as "pending_count!"
            FROM resources
            WHERE account_id = $1
            GROUP BY resource_schema
            ORDER BY resource_schema ASC
            "#,
            account_id_stack.as_str(),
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

        let ids = deadlines
            .iter()
            .map(|deadline| *deadline.id.as_ref())
            .collect::<Vec<uuid::Uuid>>();
        let purge_ats = deadlines
            .iter()
            .map(|deadline| deadline.purge_at)
            .collect::<Vec<_>>();

        sqlx::query!(
            r#"
            UPDATE resources AS r
            SET purge_at = d.purge_at
            FROM UNNEST($1::uuid[], $2::timestamptz[]) AS d(resource_id, purge_at)
            WHERE r.resource_id = d.resource_id
            "#,
            &ids,
            &purge_ats,
        )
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
            i64::try_from(limit).unwrap_or(i64::MAX),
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
            SELECT COUNT(*) AS "count!"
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

        // The deadline check is in the clause a writer waiting on the row
        // re-checks, so the second of two purgers claims nothing
        let ids: Vec<uuid::Uuid> = ids.iter().map(|id| *id.as_ref()).collect();
        let claimed_ids = sqlx::query_scalar!(
            r#"
            UPDATE resources
            SET purge_at = NULL
            WHERE resource_id = ANY($1)
              AND purge_at IS NOT NULL
              AND purge_at <= $2
            RETURNING resource_id AS "id: uuid::Uuid"
            "#,
            &ids,
            now,
        )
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

        let ids: Vec<uuid::Uuid> = ids.iter().map(|id| *id.as_ref()).collect();
        sqlx::query!("DELETE FROM resources WHERE resource_id = ANY($1)", &ids)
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

/// A [`ResourceScope`] flattened into the bind parameters one fixed-arity
/// query needs, so these queries stay inside `sqlx::query_as!` and therefore
/// compile-time checked against the schema.
///
/// Row `i` of the arrays describes one type: `schemas[i]` pairs with
/// `name_patterns[i]`, `exact_names[i]` and `exact_ids[i]`. `UNNEST` re-pairs
/// them inside the SQL.
///
/// The per-row exact lists are encoded as delimited strings because Postgres
/// cannot `UNNEST` a ragged array-of-arrays in parallel with flat columns. The
/// SQL splits them back apart, so each type keeps its own list.
///
/// Label pairs cannot use that trick: names and `UUID`s are guaranteed free of
/// [`Self::LIST_SEPARATOR`], but label keys and values are free-form `TEXT` and
/// may contain anything, so joining them would corrupt a value containing a
/// comma. They are instead kept in three *flat* arrays carrying an explicit row
/// number, unnested separately and re-joined to the scope row by that number.
/// One entry per `(row, pair)`, not per row.
#[derive(Default)]
struct FlatScope {
    /// `NULL` means "no type filter" — see the `$N::text[] IS NULL OR …`
    /// predicate. A single-element row set is used for all-types scopes that
    /// still carry a query.
    schemas: Option<Vec<String>>,
    /// Per row: the `ILIKE` pattern, or `NULL` when that type uses another
    /// mode.
    name_patterns: Vec<Option<String>>,
    /// Per row: exact names joined by [`Self::LIST_SEPARATOR`], already
    /// lowercased, or `NULL`.
    exact_names: Vec<Option<String>>,
    /// Per row: exact IDs joined by [`Self::LIST_SEPARATOR`], or `NULL`.
    exact_ids: Vec<Option<String>>,
    /// Per row: the account that row spans — its own if it named one, else the
    /// default. Never `NULL`, so the predicate needs no `IS NULL`
    /// branch.
    account_ids: Vec<String>,
    /// Which scope row each label pair belongs to, 1-based to match
    /// `WITH ORDINALITY`. Parallel to [`Self::label_keys`] and
    /// [`Self::label_values`].
    label_row_numbers: Vec<i32>,
    label_keys: Vec<String>,
    label_values: Vec<String>,
    /// Set when the scope cannot match anything, letting callers skip the
    /// round-trip entirely.
    vacuous: bool,
}

impl FlatScope {
    /// Neither resource names nor `UUID`s may contain this, so it cannot
    /// collide with the exact-name and exact-id lists it joins.
    ///
    /// That guarantee does **not** extend to label keys and values, which is
    /// why those are passed as flat row-numbered arrays instead.
    const LIST_SEPARATOR: char = ',';

    fn new(scope: &ResourceScope, default_account_id: &odf::AccountID) -> Self {
        let mut flat = Self {
            vacuous: scope.is_vacuous(),
            ..Default::default()
        };

        match scope {
            // `AnyType` spans one account: its own when named, the default
            // otherwise.
            ResourceScope::AnyType {
                query,
                account_id,
                label_pairs,
            } => {
                flat.push_row(
                    query.as_ref(),
                    account_id
                        .as_ref()
                        .unwrap_or(default_account_id)
                        .to_string(),
                    label_pairs,
                );
            }
            ResourceScope::Types(types) => {
                let mut schemas = Vec::with_capacity(types.len());
                for entry in types {
                    schemas.push(entry.schema.as_str().to_owned());
                    flat.push_row(
                        entry.query.as_ref(),
                        entry.effective_account_id(default_account_id).to_string(),
                        &entry.label_pairs,
                    );
                }
                flat.schemas = Some(schemas);
            }
        }

        flat
    }

    /// Appends one row's worth of query columns, at most one of which is
    /// non-`NULL`, plus that row's label pairs.
    fn push_row(
        &mut self,
        query: Option<&ResourceQuery>,
        account_id: String,
        label_pairs: &[ResourceLabelPair],
    ) {
        let (name_pattern, exact_names, exact_ids) = match query {
            None => (None, None, None),
            // An ID is matched exactly; only a pattern is `LIKE`-escaped.
            Some(ResourceQuery::NamePattern(pattern)) => {
                (Some(sql_like_escape_pattern(pattern)), None, None)
            }
            Some(ResourceQuery::ExactNames(names)) => (
                None,
                Some(
                    names
                        .iter()
                        .map(|name| name.to_ascii_lowercase())
                        .collect::<Vec<_>>()
                        .join(&Self::LIST_SEPARATOR.to_string()),
                ),
                None,
            ),
            Some(ResourceQuery::ExactIds(ids)) => (
                None,
                None,
                Some(
                    ids.iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(&Self::LIST_SEPARATOR.to_string()),
                ),
            ),
        };

        self.name_patterns.push(name_pattern);
        self.exact_names.push(exact_names);
        self.exact_ids.push(exact_ids);
        self.account_ids.push(account_id);

        // `UNNEST ... WITH ORDINALITY` numbers rows from 1, so this row's index
        // is the count *after* pushing it.
        let row_number = i32::try_from(self.account_ids.len()).unwrap_or(i32::MAX);
        for (key, value) in label_pairs {
            self.label_row_numbers.push(row_number);
            self.label_keys.push(key.to_string());
            self.label_values.push(value.clone());
        }
    }

    fn schemas(&self) -> Option<&[String]> {
        self.schemas.as_deref()
    }

    fn account_ids(&self) -> &[String] {
        &self.account_ids
    }

    /// The account every row spans, if they all span one.
    fn only_account_id(&self) -> Option<&str> {
        Self::only_value(&self.account_ids)
    }

    /// The type every row names, if they all name one.
    fn only_schema(&self) -> Option<&str> {
        self.schemas().and_then(Self::only_value)
    }

    fn only_value(values: &[String]) -> Option<&str> {
        let first = values.first()?;
        values.iter().all(|value| value == first).then_some(first)
    }

    fn name_patterns(&self) -> &[Option<String>] {
        &self.name_patterns
    }

    fn exact_names(&self) -> &[Option<String>] {
        &self.exact_names
    }

    fn exact_ids(&self) -> &[Option<String>] {
        &self.exact_ids
    }

    fn label_row_numbers(&self) -> &[i32] {
        &self.label_row_numbers
    }

    fn label_keys(&self) -> &[String] {
        &self.label_keys
    }

    fn label_values(&self) -> &[String] {
        &self.label_values
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// As stored in `resource_target_datasets_projection`
fn target_dataset_id_strings(filter: &ResourceSearchFilter) -> Option<Vec<String>> {
    let ids = filter.target_dataset_ids.as_ref()?;
    Some(ids.iter().map(ToString::to_string).collect())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

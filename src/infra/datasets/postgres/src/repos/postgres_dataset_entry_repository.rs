// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;

use database_common::{PaginationOpts, TransactionRefT};
use dill::{component, interface};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_datasets::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn DatasetEntryRepository)]
pub struct PostgresDatasetEntryRepository {
    transaction: TransactionRefT<sqlx::Postgres>,
    removal_listeners: Vec<Arc<dyn DatasetEntryRemovalListener>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl DatasetEntryRepository for PostgresDatasetEntryRepository {
    async fn dataset_entries_count(&self) -> Result<usize, DatasetEntriesCountError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        let dataset_entries_count = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*)
            FROM dataset_entries
            "#,
        )
        .fetch_one(connection_mut)
        .await
        .int_err()?;

        Ok(usize::try_from(dataset_entries_count.unwrap_or(0)).unwrap())
    }

    async fn dataset_entries_count_by_owner_id(
        &self,
        owner_id: &odf::AccountID,
    ) -> Result<usize, InternalError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        use odf::metadata::AsStackString;

        let stack_owner_id = owner_id.as_stack_string();

        let dataset_entries_count = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*)
            FROM dataset_entries
            WHERE owner_id = $1
            "#,
            stack_owner_id.as_str()
        )
        .fetch_one(connection_mut)
        .await
        .int_err()?;

        Ok(usize::try_from(dataset_entries_count.unwrap_or(0)).unwrap())
    }

    async fn get_dataset_entries<'a>(
        &'a self,
        pagination: PaginationOpts,
    ) -> DatasetEntryStream<'a> {
        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;
            let connection_mut = tr.connection_mut().await?;

            let limit = i64::try_from(pagination.limit).int_err()?;
            let offset = i64::try_from(pagination.offset).int_err()?;

            let mut query_stream = sqlx::query_as!(
                DatasetEntryRowModel,
                r#"
                SELECT
                    d.dataset_id   as "did: _",
                    d.resource_id  as "resource_id: _",
                    COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "owner_id!: _",
                    d.owner_id     as "owner_did: _",
                    COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                    d.resource_name as "name: _",
                    d.created_at   as "created_at: _",
                    d.kind         as "kind: _"
                FROM dataset_entries d
                LEFT JOIN accounts a ON d.owner_id = a.id
                ORDER BY a.account_name, d.resource_name
                LIMIT $1 OFFSET $2
                "#,
                limit,
                offset,
            )
            .fetch(connection_mut)
            .map_err(ErrorIntoInternal::int_err);

            use futures::TryStreamExt;
            while let Some(entry) = query_stream.try_next().await? {
                yield Ok(entry.into());
            }
        })
    }

    async fn get_dataset_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<DatasetEntry, GetDatasetEntryError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        let stack_dataset_id = dataset_id.as_did_str().to_stack_string();

        let maybe_dataset_entry_row = sqlx::query_as!(
            DatasetEntryRowModel,
            r#"
            SELECT
                d.dataset_id   as "did: _",
                d.resource_id  as "resource_id: _",
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "owner_id!: _",
                d.owner_id     as "owner_did: _",
                COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                d.resource_name as "name: _",
                d.created_at   as "created_at: _",
                d.kind         as "kind: _"
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE d.dataset_id = $1
            "#,
            stack_dataset_id.as_str(),
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        if let Some(dataset_entry_row) = maybe_dataset_entry_row {
            Ok(dataset_entry_row.into())
        } else {
            Err(DatasetEntryNotFoundError::new(dataset_id.clone()).into())
        }
    }

    async fn find_dataset_entry_by_resource_id(
        &self,
        resource_id: &odf::ResourceID,
    ) -> Result<Option<DatasetEntry>, InternalError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        let maybe_dataset_entry_row = sqlx::query_as!(
            DatasetEntryRowModel,
            r#"
            SELECT
                d.dataset_id   as "did: _",
                d.resource_id  as "resource_id: _",
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "owner_id!: _",
                d.owner_id     as "owner_did: _",
                COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                d.resource_name as "name: _",
                d.created_at   as "created_at: _",
                d.kind         as "kind: _"
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE d.resource_id = $1
            "#,
            *resource_id.as_ref(),
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        Ok(maybe_dataset_entry_row.map(Into::into))
    }

    async fn get_multiple_dataset_entries<'a>(
        &'a self,
        dataset_ids: &[Cow<'a, odf::DatasetID>],
    ) -> Result<DatasetEntriesResolution, GetMultipleDatasetEntriesError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        let dataset_ids_search = dataset_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();

        let resolved_entries = sqlx::query_as!(
            DatasetEntryRowModel,
            r#"
            SELECT
                d.dataset_id   as "did: _",
                d.resource_id  as "resource_id: _",
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "owner_id!: _",
                d.owner_id     as "owner_did: _",
                COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                d.resource_name as "name: _",
                d.created_at   as "created_at: _",
                d.kind         as "kind: _"
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE d.dataset_id = ANY($1)
            ORDER BY a.account_name, d.resource_name
            "#,
            &dataset_ids_search,
        )
        .map(Into::into)
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        let resolved_dataset_ids: HashSet<_> = resolved_entries
            .iter()
            .map(|entry: &DatasetEntry| &entry.handle.did)
            .cloned()
            .collect();

        let unresolved_entries = dataset_ids
            .iter()
            .filter(|id| !resolved_dataset_ids.contains(id))
            .map(|id| id.as_ref().clone())
            .collect();

        Ok(DatasetEntriesResolution {
            resolved_entries,
            unresolved_entries,
        })
    }

    async fn get_dataset_entry_by_owner_and_name(
        &self,
        owner_id: &odf::AccountID,
        name: &odf::DatasetName,
    ) -> Result<DatasetEntry, GetDatasetEntryByNameError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        use odf::metadata::AsStackString;

        let stack_owner_id = owner_id.as_stack_string();

        let maybe_dataset_entry_row = sqlx::query_as!(
            DatasetEntryRowModel,
            r#"
            SELECT
                d.dataset_id   as "did: _",
                d.resource_id  as "resource_id: _",
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "owner_id!: _",
                d.owner_id     as "owner_did: _",
                COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                d.resource_name as "name: _",
                d.created_at   as "created_at: _",
                d.kind         as "kind: _"
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE d.owner_id = $1
                AND lower(d.resource_name) = lower($2)
            "#,
            stack_owner_id.as_str(),
            name.as_str()
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        if let Some(dataset_entry_row) = maybe_dataset_entry_row {
            Ok(dataset_entry_row.into())
        } else {
            Err(DatasetEntryByNameNotFoundError::new(owner_id.clone(), name.clone()).into())
        }
    }

    async fn get_dataset_entries_by_owner_and_name<'a>(
        &self,
        owner_id_dataset_name_pairs: &'a [&'a (odf::AccountID, odf::DatasetName)],
    ) -> Result<Vec<DatasetEntry>, GetDatasetEntriesByNameError> {
        if owner_id_dataset_name_pairs.is_empty() {
            return Ok(Vec::new());
        }

        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        let mut owner_ids = Vec::with_capacity(owner_id_dataset_name_pairs.len());
        let mut dataset_names = Vec::with_capacity(owner_id_dataset_name_pairs.len());

        for (owner_id, dataset_name) in owner_id_dataset_name_pairs {
            owner_ids.push(owner_id.to_string());
            dataset_names.push(dataset_name.as_str());
        }

        let row_models = sqlx::query_as!(
            DatasetEntryRowModel,
            r#"
            SELECT
                d.dataset_id   as "did: _",
                d.resource_id  as "resource_id: _",
                COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "owner_id!: _",
                d.owner_id     as "owner_did: _",
                COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                d.resource_name as "name: _",
                d.created_at   as "created_at: _",
                d.kind         as "kind: _"
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE (d.owner_id, lower(d.resource_name)) IN (
                SELECT input_owner_id, lower(input_dataset_name)
                FROM unnest($1::TEXT[], $2::TEXT[]) as t(input_owner_id, input_dataset_name))
            ORDER BY a.account_name, d.resource_name
            "#,
            &owner_ids,
            &dataset_names as &[&str],
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        let entries = row_models.into_iter().map(Into::into).collect();

        Ok(entries)
    }

    async fn get_dataset_entries_by_owner_id<'a>(
        &'a self,
        owner_id: &odf::AccountID,
        pagination: PaginationOpts,
    ) -> DatasetEntryStream<'a> {
        use odf::metadata::AsStackString;

        let stack_owner_id = owner_id.as_stack_string();

        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;

            let connection_mut = tr.connection_mut().await?;

            let mut query_stream = sqlx::query_as!(
                DatasetEntryRowModel,
                r#"
                SELECT
                    d.dataset_id   as "did: _",
                    d.resource_id  as "resource_id: _",
                    COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000'::uuid) as "owner_id!: _",
                    d.owner_id     as "owner_did: _",
                    COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                    d.resource_name as "name: _",
                    d.created_at   as "created_at: _",
                    d.kind         as "kind: _"
                FROM dataset_entries d
                LEFT JOIN accounts a ON d.owner_id = a.id
                WHERE d.owner_id = $1
                ORDER BY d.resource_name
                LIMIT $2 OFFSET $3
                "#,
                stack_owner_id.as_str(),
                i64::try_from(pagination.limit).unwrap(),
                i64::try_from(pagination.offset).unwrap(),
            )
            .fetch(connection_mut);

            use futures::TryStreamExt;
            while let Some(row) = query_stream.try_next().await.int_err()? {
                yield Ok(row.into());
            }
        })
    }

    async fn save_dataset_entry(
        &self,
        dataset_entry: &DatasetEntry,
    ) -> Result<(), SaveDatasetEntryError> {
        let mut tr = self.transaction.lock().await;

        use odf::metadata::AsStackString;

        let stack_dataset_id = dataset_entry.handle.did.as_did_str().to_stack_string();
        let stack_owner_id = dataset_entry.handle.account.did.as_stack_string();

        // Do not provoke conflict of unique violation at Postgres level, if we can
        // avoid it. Note: any unique violation immediately marks the entire
        // Postgres transaction as failed.
        {
            let connection_mut = tr.connection_mut().await?;

            let conflict_result = sqlx::query!(
                r#"
                SELECT 1 as res
                FROM dataset_entries
                WHERE owner_id = $1
                  AND lower(resource_name) = lower($2)
                LIMIT 1
                "#,
                stack_owner_id.as_str(),
                dataset_entry.handle.name.as_str(),
            )
            .fetch_optional(connection_mut)
            .await
            .int_err()?;

            if conflict_result.is_some() {
                return Err(DatasetEntryNameCollisionError::new(
                    dataset_entry.handle.account.clone(),
                    dataset_entry.handle.name.clone(),
                )
                .into());
            }
        }

        let connection_mut = tr.connection_mut().await?;

        sqlx::query!(
            r#"
            INSERT INTO dataset_entries(dataset_id, resource_id, owner_id, resource_name, created_at, kind)
                VALUES ($1, $2, $3, $4, $5, ($6::text)::dataset_kind)
            "#,
            stack_dataset_id.as_str(),
            *dataset_entry.handle.id.as_ref(),
            stack_owner_id.as_str(),
            dataset_entry.handle.name.as_str(),
            dataset_entry.created_at,
            dataset_entry.handle.kind as odf::DatasetKind,
        )
        .execute(connection_mut)
        .await
        .map_err(|e| {
            if let Some(db_err) = e.as_database_error()
                && db_err.is_unique_violation()
            {
                // Although we did check the unique value in SELECT query above, with unlucky
                // race conditions it's still possible to violate unique constraint
                let postgres_error_message = db_err.message();
                tracing::error!(postgres_error_message);

                if postgres_error_message.contains("idx_dataset_entries_owner_id_resource_name") {
                    DatasetEntryNameCollisionError::new(
                        dataset_entry.handle.account.clone(),
                        dataset_entry.handle.name.clone(),
                    )
                    .into()
                } else {
                    SaveDatasetEntryErrorDuplicate::new(dataset_entry.handle.did.clone()).into()
                }
            } else {
                SaveDatasetEntryError::Internal(e.int_err())
            }
        })?;

        Ok(())
    }

    async fn update_dataset_entry_name(
        &self,
        dataset_handle: &odf::DatasetHandle,
        new_name: &odf::DatasetName,
    ) -> Result<(), UpdateDatasetEntryNameError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        let stack_dataset_id = dataset_handle.did.as_did_str().to_stack_string();

        let update_result = sqlx::query!(
            r#"
            UPDATE dataset_entries
            SET resource_name = $1
            WHERE dataset_id = $2
            "#,
            new_name.as_str(),
            stack_dataset_id.as_str(),
        )
        .execute(&mut *connection_mut)
        .await
        .map_err(|e| {
            // TODO: Unique violation will trigger cancellation of the entire transaction. We should
            // consider doing a pre-check query in the same way `save_dataset_entry` does
            if let Some(db_err) = e.as_database_error()
                && db_err.is_unique_violation()
            {
                DatasetEntryNameCollisionError::new(
                    dataset_handle.account.clone(),
                    new_name.clone(),
                )
                .into()
            } else {
                UpdateDatasetEntryNameError::Internal(e.int_err())
            }
        })?;

        if update_result.rows_affected() == 0 {
            return Err(DatasetEntryNotFoundError::new(dataset_handle.did.clone()).into());
        }

        Ok(())
    }

    async fn delete_dataset_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<(), DeleteEntryDatasetError> {
        let deletion_result = self
            .delete_dataset_entries(&[Cow::Borrowed(dataset_id)])
            .await
            .map_err(|e| match e {
                DeleteDatasetEntriesError::Internal(e) => DeleteEntryDatasetError::Internal(e),
            })?;

        if deletion_result.deleted_dataset_ids.is_empty() {
            return Err(DatasetEntryNotFoundError::new(dataset_id.clone()).into());
        }

        Ok(())
    }

    async fn delete_dataset_entries<'a>(
        &self,
        dataset_ids: &[Cow<'a, odf::DatasetID>],
    ) -> Result<DatasetEntriesDeletionResult, DeleteDatasetEntriesError> {
        if dataset_ids.is_empty() {
            return Ok(DatasetEntriesDeletionResult::default());
        }

        let deleted_dataset_ids = {
            let mut tr = self.transaction.lock().await;

            let connection_mut = tr.connection_mut().await?;

            let dataset_ids_search = dataset_ids
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();

            let deleted_dataset_id_rows = sqlx::query!(
                r#"
                DELETE
                FROM dataset_entries
                WHERE dataset_id = ANY($1)
                RETURNING dataset_id
                "#,
                &dataset_ids_search,
            )
            .fetch_all(&mut *connection_mut)
            .await
            .int_err()?;

            deleted_dataset_id_rows
                .into_iter()
                .map(|row| odf::DatasetID::from_did_str(&row.dataset_id).int_err())
                .collect::<Result<Vec<_>, _>>()?
        };

        let deletion_result = DatasetEntriesDeletionResult::from_deleted_dataset_ids(
            dataset_ids,
            deleted_dataset_ids,
        );

        if !deletion_result.deleted_dataset_ids.is_empty() {
            for listener in &self.removal_listeners {
                listener
                    .on_dataset_entries_removed(&deletion_result.deleted_dataset_ids)
                    .await
                    .int_err()?;
            }
        }

        Ok(deletion_result)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

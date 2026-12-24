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
use std::num::NonZeroUsize;
use std::sync::Arc;

use database_common::{PaginationOpts, TransactionRefT, sqlite_generate_placeholders_list};
use dill::{component, interface};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_datasets::*;
use sqlx::AssertSqlSafe;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn DatasetEntryRepository)]
pub struct SqliteDatasetEntryRepository {
    transaction: TransactionRefT<sqlx::Sqlite>,
    removal_listeners: Vec<Arc<dyn DatasetEntryRemovalListener>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl DatasetEntryRepository for SqliteDatasetEntryRepository {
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

        Ok(usize::try_from(dataset_entries_count).unwrap_or(0))
    }

    async fn dataset_entries_count_by_owner_id(
        &self,
        owner_id: &odf::AccountID,
    ) -> Result<usize, InternalError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        use odf::metadata::AsStackString;

        let stack_owner_id = owner_id.as_stack_string();
        let owner_id_as_str = stack_owner_id.as_str();

        let dataset_entries_count = sqlx::query_scalar!(
            r#"
            SELECT COUNT(*)
            FROM dataset_entries
            WHERE owner_id = $1
            "#,
            owner_id_as_str
        )
        .fetch_one(connection_mut)
        .await
        .int_err()?;

        Ok(usize::try_from(dataset_entries_count).unwrap())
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
                    d.resource_id  as "resource_id!: _",
                    COALESCE(a.resource_id, X'00000000000000000000000000000000') as "owner_id!: _",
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
        let dataset_id_as_str = stack_dataset_id.as_str();

        let maybe_dataset_entry_row = sqlx::query_as!(
            DatasetEntryRowModel,
            r#"
            SELECT
                d.dataset_id   as "did: _",
                d.resource_id  as "resource_id!: _",
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as "owner_id!: _",
                d.owner_id     as "owner_did: _",
                COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                d.resource_name as "name: _",
                d.created_at   as "created_at: _",
                d.kind         as "kind: _"
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE d.dataset_id = $1
            "#,
            dataset_id_as_str,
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

        let resource_id = resource_id.as_ref();

        let maybe_dataset_entry_row = sqlx::query_as!(
            DatasetEntryRowModel,
            r#"
            SELECT
                d.dataset_id   as "did: _",
                d.resource_id  as "resource_id!: _",
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as "owner_id!: _",
                d.owner_id     as "owner_did: _",
                COALESCE(a.account_name, 'deleted-account') as "owner_name!: _",
                d.resource_name as "name: _",
                d.created_at   as "created_at: _",
                d.kind         as "kind: _"
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE d.resource_id = $1
            "#,
            resource_id,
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

        let query_str = format!(
            r#"
            SELECT
                d.dataset_id   as did,
                d.resource_id,
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as owner_id,
                d.owner_id     as owner_did,
                COALESCE(a.account_name, 'deleted-account') as owner_name,
                d.resource_name as name,
                d.created_at   as created_at,
                d.kind         as kind
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE d.dataset_id IN ({})
            ORDER BY a.account_name, d.resource_name
            "#,
            sqlite_generate_placeholders_list(dataset_ids.len(), NonZeroUsize::new(1).unwrap())
        );

        // ToDo replace it by macro once sqlx will support it
        // https://github.com/launchbadge/sqlx/blob/main/FAQ.md#how-can-i-do-a-select--where-foo-in--query
        let mut query = sqlx::query_as::<_, DatasetEntryRowModel>(AssertSqlSafe(query_str));
        for dataset_id in dataset_ids {
            query = query.bind(dataset_id.to_string());
        }

        let dataset_rows = query.fetch_all(connection_mut).await.int_err()?;

        let resolved_entries: Vec<_> = dataset_rows.into_iter().map(DatasetEntry::from).collect();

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
        dataset_name: &odf::DatasetName,
    ) -> Result<DatasetEntry, GetDatasetEntryByNameError> {
        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;

        use odf::metadata::AsStackString;

        let stack_owner_id = owner_id.as_stack_string();
        let owner_id_as_str = stack_owner_id.as_str();
        let dataset_name_as_str = dataset_name.as_str();

        let maybe_dataset_entry_row = sqlx::query_as!(
            DatasetEntryRowModel,
            r#"
            SELECT
                d.dataset_id   as "did: _",
                d.resource_id  as "resource_id!: _",
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as "owner_id!: _",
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
            owner_id_as_str,
            dataset_name_as_str
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        if let Some(dataset_entry_row) = maybe_dataset_entry_row {
            Ok(dataset_entry_row.into())
        } else {
            Err(DatasetEntryByNameNotFoundError::new(owner_id.clone(), dataset_name.clone()).into())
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

        let mut query_builder = sqlx::QueryBuilder::<_>::new(
            r#"
            WITH input_arguments(input_owner_id, input_dataset_name) AS (
            "#,
        );
        query_builder.push_values(
            owner_id_dataset_name_pairs,
            |mut b, (owner_id, dataset_name)| {
                b.push_bind(owner_id.to_string());
                b.push_bind(dataset_name.as_str());
            },
        );
        query_builder.push(
            r#"
            )
            SELECT
                d.dataset_id   as did,
                d.resource_id,
                COALESCE(a.resource_id, X'00000000000000000000000000000000') as owner_id,
                d.owner_id     as owner_did,
                COALESCE(a.account_name, 'deleted-account') as owner_name,
                d.resource_name as name,
                d.created_at   as created_at,
                d.kind         as kind
            FROM dataset_entries d
            LEFT JOIN accounts a ON d.owner_id = a.id
            WHERE (d.owner_id, lower(d.resource_name)) IN (
                SELECT input_owner_id, lower(input_dataset_name)
                FROM input_arguments)
            ORDER BY a.account_name, d.resource_name
            "#,
        );

        let model_rows = query_builder
            .build_query_as::<DatasetEntryRowModel>()
            .fetch_all(connection_mut)
            .await
            .int_err()?;

        let entries = model_rows.into_iter().map(Into::into).collect();

        Ok(entries)
    }

    async fn get_dataset_entries_by_owner_id<'a>(
        &'a self,
        owner_id: &odf::AccountID,
        pagination: PaginationOpts,
    ) -> DatasetEntryStream<'a> {
        use odf::metadata::AsStackString;

        let stack_owner_id = owner_id.as_stack_string();

        let limit = i64::try_from(pagination.limit).unwrap();
        let offset = i64::try_from(pagination.offset).unwrap();

        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;

            let connection_mut = tr.connection_mut().await?;

            let owner_id_as_str = stack_owner_id.as_str();

            let mut query_stream = sqlx::query_as!(
                DatasetEntryRowModel,
                r#"
                SELECT
                    d.dataset_id   as "did: _",
                    d.resource_id  as "resource_id!: _",
                    COALESCE(a.resource_id, X'00000000000000000000000000000000') as "owner_id!: _",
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
                owner_id_as_str,
                limit,
                offset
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

        let connection_mut = tr.connection_mut().await?;

        use odf::metadata::AsStackString;

        let stack_dataset_id = dataset_entry.handle.did.as_did_str().to_stack_string();
        let dataset_id_as_str = stack_dataset_id.as_str();
        let stack_owner_id = dataset_entry.handle.account.did.as_stack_string();
        let owner_id_as_str = stack_owner_id.as_str();
        let dataset_name_as_str = dataset_entry.handle.name.as_str();
        let resource_id = dataset_entry.handle.id.as_ref();

        sqlx::query!(
            r#"
            INSERT INTO dataset_entries(dataset_id, resource_id, owner_id, resource_name, created_at, kind)
                VALUES ($1, $2, $3, $4, $5, $6)
            "#,
            dataset_id_as_str,
            resource_id,
            owner_id_as_str,
            dataset_name_as_str,
            dataset_entry.created_at,
            dataset_entry.handle.kind as odf::DatasetKind,
        )
        .execute(connection_mut)
        .await
        .map_err(|e| {
            if let Some(db_err) = e.as_database_error()
                && db_err.is_unique_violation()
            {
                let sqlite_error_message = db_err.message();
                tracing::error!(sqlite_error_message);

                if sqlite_error_message.contains("idx_dataset_entries_owner_id_resource_name") {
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
        let dataset_id_as_str = stack_dataset_id.as_str();
        let new_dataset_name_as_str = new_name.as_str();

        let update_result = sqlx::query!(
            r#"
            UPDATE dataset_entries
            SET resource_name = $1
            WHERE dataset_id = $2
            "#,
            new_dataset_name_as_str,
            dataset_id_as_str,
        )
        .execute(&mut *connection_mut)
        .await
        .map_err(|e| {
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

            let dataset_ids_json = serde_json::to_string(
                &dataset_ids
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
            )
            .int_err()?;

            let deleted_dataset_ids = sqlx::query_scalar!(
                r#"
                DELETE
                FROM dataset_entries
                WHERE dataset_id IN (SELECT value FROM json_each($1))
                RETURNING dataset_id
                "#,
                dataset_ids_json,
            )
            .fetch_all(&mut *connection_mut)
            .await
            .int_err()?;

            deleted_dataset_ids
                .iter()
                .map(|dataset_id| odf::DatasetID::from_did_str(dataset_id).int_err())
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

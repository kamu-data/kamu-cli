// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use database_common::TransactionRefT;
use dill::{component, interface};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{ResourceID, ResourceTargetProjectionRepository};
use uuid::Uuid;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn ResourceTargetProjectionRepository)]
pub struct PostgresResourceTargetProjectionRepository {
    transaction: TransactionRefT<sqlx::Postgres>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ResourceTargetProjectionRepository for PostgresResourceTargetProjectionRepository {
    async fn replace_target(
        &self,
        resource_id: &ResourceID,
        dataset_id: Option<&odf::DatasetID>,
    ) -> Result<(), InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let resource_id: &Uuid = resource_id.as_ref();

        let Some(dataset_id) = dataset_id else {
            sqlx::query!(
                "DELETE FROM resource_target_datasets_projection WHERE resource_id = $1",
                resource_id,
            )
            .execute(connection_mut)
            .await
            .int_err()?;

            return Ok(());
        };

        let dataset_id = dataset_id.to_string();

        sqlx::query!(
            r#"
            INSERT INTO resource_target_datasets_projection (resource_id, dataset_id)
            VALUES ($1, $2)
            ON CONFLICT (resource_id) DO UPDATE SET dataset_id = excluded.dataset_id
            "#,
            resource_id,
            dataset_id,
        )
        .execute(connection_mut)
        .await
        .int_err()?;

        Ok(())
    }

    async fn find_target(
        &self,
        resource_id: &ResourceID,
    ) -> Result<Option<odf::DatasetID>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let resource_id: &Uuid = resource_id.as_ref();

        let maybe_row = sqlx::query!(
            r#"
            SELECT dataset_id as "dataset_id: odf::DatasetID"
            FROM resource_target_datasets_projection
            WHERE resource_id = $1
            "#,
            resource_id,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        Ok(maybe_row.map(|row| row.dataset_id))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

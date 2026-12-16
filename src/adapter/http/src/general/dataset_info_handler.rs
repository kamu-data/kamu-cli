// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use axum::extract::{Extension, Path};
use axum::response::Json;
use database_common_macros::transactional_handler;
use dill::Catalog;
use http_common::*;
use internal_error::ErrorIntoInternal;
use kamu_auth_rebac::{RebacDatasetRefUnresolvedError, RebacDatasetRegistryFacade};
use kamu_datasets::DatasetPermission;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatasetOwnerInfo {
    pub account_name: odf::AccountName,

    #[schema(value_type = String)]
    pub account_id: odf::AccountID,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatasetInfoResponse {
    pub owner: DatasetOwnerInfo,
    pub id: odf::DatasetID,
    pub dataset_name: odf::DatasetName,
}

impl DatasetInfoResponse {
    fn into_response(dataset_handle: odf::DatasetHandle) -> Self {
        Self {
            owner: DatasetOwnerInfo {
                account_name: dataset_handle.account.name,
                account_id: dataset_handle.account.did,
            },
            id: dataset_handle.did,
            dataset_name: dataset_handle.name,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Get dataset info by ID
#[utoipa::path(
    get,
    path = "/datasets/{id}",
    params(
        ("id" = String, Path, description = "Dataset ID")
    ),
    responses(
        (status = OK, description = "dataset info", body = DatasetInfoResponse),
        (status = UNAUTHORIZED, description = "not authenticated", body = ApiErrorResponse),
        (status = NOT_FOUND, description = "dataset not found", body = ApiErrorResponse),
    ),
    tag = "kamu",
    security(
        ("api_key" = [])
    )
)]
#[transactional_handler]
pub async fn dataset_info_handler(
    Extension(catalog): Extension<Catalog>,
    Path(dataset_id): Path<odf::DatasetID>,
) -> Result<Json<DatasetInfoResponse>, ApiError> {
    let response = get_dataset_by_id(&catalog, &dataset_id).await?;
    tracing::debug!(?response, "Get dataset by id info response");
    Ok(response)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn get_dataset_by_id(
    catalog: &Catalog,
    dataset_id: &odf::DatasetID,
) -> Result<Json<DatasetInfoResponse>, ApiError> {
    let rebac_dataset_registry_facade =
        catalog.get_one::<dyn RebacDatasetRegistryFacade>().unwrap();

    let dataset_handle = rebac_dataset_registry_facade
        .resolve_dataset_handle_by_ref(&dataset_id.as_local_ref(), DatasetPermission::Read)
        .await
        .map_err(|e| {
            use RebacDatasetRefUnresolvedError as E;
            match e {
                E::NotFound(_) | E::Access(_) => ApiError::not_found_without_reason(),
                e @ E::Internal(_) => e.int_err().api_err(),
            }
        })?;

    Ok(Json(DatasetInfoResponse::into_response(dataset_handle)))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

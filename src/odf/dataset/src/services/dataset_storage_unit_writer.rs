// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use odf_metadata::datasets::{DatasetDid, DatasetKind};
use odf_metadata::*;
use odf_storage::BlockNotFoundError;
use thiserror::Error;

use crate::{BlockRef, Dataset, DatasetUnresolvedIdError, GetStoredDatasetError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg_attr(any(feature = "testing", test), mockall::automock)]
#[async_trait::async_trait]
pub trait DatasetStorageUnitWriter: Sync + Send {
    async fn store_dataset(
        &self,
        seed_block: MetadataBlockTyped<Seed>,
        opts: StoreDatasetOpts,
    ) -> Result<StoreDatasetResult, StoreDatasetError>;

    async fn write_dataset_reference(
        &self,
        dataset_id: &DatasetID,
        block_ref: &BlockRef,
        hash: &Multihash,
    ) -> Result<(), WriteDatasetReferenceError>;

    async fn delete_dataset(&self, dataset_id: &DatasetID) -> Result<(), DeleteStoredDatasetError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Default)]
pub struct StoreDatasetOpts {
    /// Allows passing a pre-serialized seed block data. You must be absolutely
    /// sure that these bytes correspond to the decoded block.
    pub seed_block_bytes: Option<MetadataBlockBytes>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone)]
pub struct StoreDatasetResult {
    pub did: DatasetDid,
    pub kind: DatasetKind,
    pub dataset: Arc<dyn Dataset>,
    pub last_block_hash: Multihash,
}

impl StoreDatasetResult {
    pub fn new(
        did: DatasetID,
        kind: DatasetKind,
        dataset: Arc<dyn Dataset>,
        last_block_hash: Multihash,
    ) -> Self {
        Self {
            did,
            kind,
            dataset,
            last_block_hash,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum StoreDatasetError {
    #[error(transparent)]
    RefCollision(#[from] RefCollisionError),

    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum WriteDatasetReferenceError {
    #[error(transparent)]
    BlockNotFound(#[from] BlockNotFoundError),

    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum DeleteStoredDatasetError {
    #[error(transparent)]
    UnresolvedId(#[from] DatasetUnresolvedIdError),

    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

impl From<GetStoredDatasetError> for DeleteStoredDatasetError {
    fn from(value: GetStoredDatasetError) -> Self {
        match value {
            GetStoredDatasetError::UnresolvedId(e) => Self::UnresolvedId(e),
            GetStoredDatasetError::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Clone, PartialEq, Eq, Debug)]
#[error("Dataset with id {id} already exists")]
pub struct RefCollisionError {
    pub id: DatasetID,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

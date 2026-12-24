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
use thiserror::Error;

use crate::{DatasetEntryNameCollisionError, DatasetNameTooLongError, DatasetReferenceCASError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait CreateDatasetUseCase: Send + Sync {
    async fn execute(
        &self,
        dataset_alias: &odf::DatasetAlias,
        seed_block: odf::MetadataBlockTyped<odf::metadata::Seed>,
        options: CreateDatasetUseCaseOptions,
    ) -> Result<CreateDatasetResult, CreateDatasetError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Default)]
pub struct CreateDatasetUseCaseOptions {
    pub dataset_visibility: odf::DatasetVisibility,
    pub seed_block_bytes: Option<odf::MetadataBlockBytes>,
    /// The first `HEAD`: a block already stored in the dataset's storage,
    /// such as the last block a pull transferred. Defaults to the `Seed` block.
    pub initial_head: Option<odf::Multihash>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct CreateDatasetResult {
    pub handle: odf::DatasetHandle,
    pub dataset: Arc<dyn odf::Dataset>,
    pub head: odf::Multihash,
}

impl CreateDatasetResult {
    pub fn new(
        handle: odf::DatasetHandle,
        dataset: Arc<dyn odf::Dataset>,
        head: odf::Multihash,
    ) -> Self {
        Self {
            handle,
            dataset,
            head,
        }
    }
}

impl std::fmt::Debug for CreateDatasetResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "CreateDatasetResult(handle={:?}, head={:?}",
            self.handle, self.head
        )?;
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum CreateDatasetError {
    #[error("Dataset is empty")]
    EmptyDataset,

    #[error(transparent)]
    Access(
        #[from]
        #[backtrace]
        odf::AccessError,
    ),

    #[error(transparent)]
    NameCollision(#[from] DatasetEntryNameCollisionError),

    #[error(transparent)]
    NameTooLong(#[from] DatasetNameTooLongError),

    #[error(transparent)]
    RefCollision(#[from] odf::dataset::RefCollisionError),

    #[error(transparent)]
    CASFailed(#[from] Box<DatasetReferenceCASError>),

    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

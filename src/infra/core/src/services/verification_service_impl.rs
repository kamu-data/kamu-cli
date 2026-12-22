// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::*;
use futures::TryStreamExt;
use internal_error::{ErrorIntoInternal, ResultIntoInternal};
use kamu_core::*;
use kamu_datasets::ResolvedDataset;
use odf::dataset::{MetadataChainImpl, MetadataChainReferenceRepositoryImpl};
use odf::storage::inmem::{NamedObjectRepositoryInMemory, ObjectRepositoryInMemory};
use odf::storage::{MetadataBlockRepositoryImpl, ReferenceRepositoryImpl};

use crate::utils::cached_object::CachedObject;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct VerificationServiceImpl {
    transform_executor: Arc<dyn TransformExecutor>,
}

#[component(pub)]
#[interface(dyn VerificationService)]
impl VerificationServiceImpl {
    pub fn new(transform_executor: Arc<dyn TransformExecutor>) -> Self {
        Self { transform_executor }
    }

    #[tracing::instrument(level = "info", skip_all)]
    async fn check_data_integrity(
        &self,
        resolved_dataset: &ResolvedDataset,
        dataset_kind: odf::DatasetKind,
        block_range: (Option<odf::Multihash>, Option<odf::Multihash>),
        check_logical_hashes: bool,
        listener: Arc<dyn VerificationListener>,
    ) -> Result<(), VerificationError> {
        let chain = resolved_dataset.as_metadata_chain();

        let head = match block_range.1 {
            None => chain.resolve_ref(&odf::BlockRef::Head).await?,
            Some(hash) => hash,
        };
        let tail = block_range.0;

        // TODO: Avoid collecting and stream instead, perhaps use nonce for `num_blocks`
        // estimate
        use futures::TryStreamExt;
        let plan: Vec<_> = chain
            .iter_blocks_interval((&head).into(), tail.as_ref().map(Into::into), false)
            .filter_data_stream_blocks()
            .try_collect()
            .await?;

        let num_blocks = plan.len();

        listener.begin_phase(VerificationPhase::DataIntegrity);

        for (block_index, (block_hash, block)) in plan.into_iter().enumerate() {
            listener.begin_block(
                &block_hash,
                block_index,
                num_blocks,
                VerificationPhase::DataIntegrity,
            );

            if let Some(output_slice) = &block.event.new_data {
                // Check size first
                let size_actual = resolved_dataset
                    .as_data_repo()
                    .get_size(&output_slice.physical_hash)
                    .await
                    .map_err(|e| match e {
                        odf::storage::GetError::NotFound(e) => {
                            VerificationError::DataDoesNotMatchMetadata(DataDoesNotMatchMetadata {
                                block_hash: block_hash.clone(),
                                error: DataVerificationError::FileNotFound {
                                    physical_hash: e.hash,
                                },
                            })
                        }
                        odf::storage::GetError::Access(_) | odf::storage::GetError::Internal(_) => {
                            e.int_err().into()
                        }
                    })?;

                if size_actual != output_slice.size {
                    return Err(VerificationError::DataDoesNotMatchMetadata(
                        DataDoesNotMatchMetadata {
                            block_hash,
                            error: DataVerificationError::SizeMismatch {
                                expected: output_slice.size,
                                actual: size_actual,
                            },
                        },
                    ));
                }

                let data_hashing_helper = CachedObject::from(
                    &output_slice.physical_hash,
                    resolved_dataset.as_data_repo(),
                )
                .await?;

                // Do a fast pass using physical hash
                let physical_hash_actual = data_hashing_helper.physical_hash().await.int_err()?;
                if physical_hash_actual != output_slice.physical_hash {
                    let physical_hash_mismatch = DataVerificationError::PhysicalHashMismatch {
                        expected: output_slice.physical_hash.clone(),
                        actual: physical_hash_actual,
                    };
                    // Root data files are non-reproducible by definition, so
                    // if physical hashes don't match - we can give up right away.
                    let maybe_error = if dataset_kind == odf::DatasetKind::Root {
                        Some(physical_hash_mismatch)
                    } else if check_logical_hashes {
                        // Derivative data may be replayed and produce different binary file
                        // but data must have same logical hash to be valid.
                        match data_hashing_helper.logical_hash().await {
                            Ok(actual) if actual == output_slice.logical_hash => None,
                            Ok(actual) => Some(DataVerificationError::LogicalHashMismatch {
                                expected: output_slice.logical_hash.clone(),
                                actual,
                            }),
                            Err(e) => {
                                tracing::warn!(
                                    %block_hash,
                                    error = ?e,
                                    error_msg = %e,
                                    "Data file is not readable",
                                );
                                Some(physical_hash_mismatch)
                            }
                        }
                    } else {
                        None
                    };
                    if let Some(error) = maybe_error {
                        return Err(VerificationError::DataDoesNotMatchMetadata(
                            DataDoesNotMatchMetadata { block_hash, error },
                        ));
                    }
                }
            }

            if let Some(checkpoint) = block.event.new_checkpoint {
                // Check size
                let size_actual = resolved_dataset
                    .as_checkpoint_repo()
                    .get_size(&checkpoint.physical_hash)
                    .await
                    .map_err(|e| match e {
                        odf::storage::GetError::NotFound(e) => {
                            VerificationError::CheckpointDoesNotMatchMetadata(
                                CheckpointDoesNotMatchMetadata {
                                    block_hash: block_hash.clone(),
                                    error: CheckpointVerificationError::FileNotFound {
                                        physical_hash: e.hash,
                                    },
                                },
                            )
                        }
                        odf::storage::GetError::Access(_) | odf::storage::GetError::Internal(_) => {
                            e.int_err().into()
                        }
                    })?;

                if size_actual != checkpoint.size {
                    return Err(VerificationError::CheckpointDoesNotMatchMetadata(
                        CheckpointDoesNotMatchMetadata {
                            block_hash,
                            error: CheckpointVerificationError::SizeMismatch {
                                expected: checkpoint.size,
                                actual: size_actual,
                            },
                        },
                    ));
                }

                // Check physical hash
                let checkpoint_hashing_helper = CachedObject::from(
                    &checkpoint.physical_hash,
                    resolved_dataset.as_checkpoint_repo(),
                )
                .await?;

                let physical_hash_actual =
                    checkpoint_hashing_helper.physical_hash().await.int_err()?;

                if physical_hash_actual != checkpoint.physical_hash {
                    return Err(VerificationError::CheckpointDoesNotMatchMetadata(
                        CheckpointDoesNotMatchMetadata {
                            block_hash,
                            error: CheckpointVerificationError::PhysicalHashMismatch {
                                expected: checkpoint.physical_hash,
                                actual: physical_hash_actual,
                            },
                        },
                    ));
                }
            }

            listener.end_block(
                &block_hash,
                block_index,
                num_blocks,
                VerificationPhase::DataIntegrity,
            );
        }

        listener.end_phase(VerificationPhase::DataIntegrity);

        Ok(())
    }

    #[tracing::instrument(level = "info", skip_all)]
    async fn check_metadata_integrity(
        &self,
        resolved_dataset: &ResolvedDataset,
        block_range: (Option<odf::Multihash>, Option<odf::Multihash>),
        listener: Arc<dyn VerificationListener>,
    ) -> Result<(), VerificationError> {
        let chain = resolved_dataset.as_metadata_chain();

        let head = match block_range.1 {
            None => chain.resolve_ref(&odf::BlockRef::Head).await?,
            Some(hash) => hash,
        };
        let tail = block_range.0;

        listener.begin_phase(VerificationPhase::MetadataIntegrity);

        let blocks: Vec<_> = resolved_dataset
            .as_metadata_chain()
            .iter_blocks_interval((&head).into(), tail.as_ref().map(Into::into), false)
            .try_collect()
            .await?;

        // To verify sequence integrity, let's build a temporary chain from the same
        // blocks in memory. Here we reuse validations implemented in append
        // rules when adding blocks to new chain.
        let in_memory_chain = MetadataChainImpl::new(
            MetadataBlockRepositoryImpl::new(ObjectRepositoryInMemory::new()),
            MetadataChainReferenceRepositoryImpl::new(ReferenceRepositoryImpl::new(
                NamedObjectRepositoryInMemory::new(),
            )),
        );

        for (block_hash, block) in blocks.into_iter().rev() {
            use odf::MetadataChain;

            // TODO: PERF: Avoid extra read by iterating over raw block bytes
            let block_data = resolved_dataset
                .as_metadata_chain()
                .get_block_bytes(&block_hash)
                .await
                .int_err()?;

            match in_memory_chain
                .append(
                    block,
                    odf::dataset::AppendOpts {
                        expected_hash: Some(&block_hash),
                        block_data: Some(&block_data),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(_) => Ok(()),
                Err(odf::dataset::AppendError::RefNotFound(e)) => {
                    Err(VerificationError::RefNotFound(e))
                }
                Err(odf::dataset::AppendError::InvalidBlock(e)) => Err(
                    VerificationError::BlockMalformed(odf::storage::BlockMalformedError {
                        hash: block_hash,
                        source: e.into(),
                    }),
                ),
                Err(e) => Err(VerificationError::Internal(e.int_err())),
            }?;
        }

        listener.end_phase(VerificationPhase::MetadataIntegrity);

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl VerificationService for VerificationServiceImpl {
    #[tracing::instrument(
        level = "info",
        skip_all,
        fields(
            target_alias=%plan.request.target.get_alias(),
            block_range=?plan.request.block_range
        )
    )]
    async fn verify(
        &self,
        plan: VerificationPlan,
        maybe_listener: Option<Arc<dyn VerificationListener>>,
    ) -> VerificationResult {
        let VerificationPlan {
            request,
            head,
            maybe_replay,
        } = plan;
        let dataset_kind = request.target.get_kind();

        let listener = maybe_listener.unwrap_or(Arc::new(NullVerificationListener {}));
        listener.begin();

        let outcome = try {
            if request.options.check_integrity {
                self.check_metadata_integrity(
                    &request.target,
                    request.block_range.clone(),
                    listener.clone(),
                )
                .await?;

                self.check_data_integrity(
                    &request.target,
                    dataset_kind,
                    request.block_range.clone(),
                    request.options.check_logical_hashes,
                    listener.clone(),
                )
                .await?;
            }

            let mut replayed_transforms = false;
            if let Some(replay) = maybe_replay {
                let replay = replay.map_err(VerificationError::from)?;
                replayed_transforms = !replay.steps.is_empty();
                self.transform_executor
                    .execute_verify_transform(
                        request.target.clone(),
                        replay,
                        Some(listener.clone()),
                    )
                    .await
                    .map_err(|e| {
                        VerificationError::VerifyTransform(VerifyTransformError::Execute(e))
                    })?;
            }

            VerifiedChain {
                head,
                replayed_transforms,
            }
        };

        let result = VerificationResult {
            dataset_handle: Some(request.target.take_handle()),
            outcome,
        };

        tracing::debug!(result = ?result, "Dataset verification finished");

        match &result.outcome {
            Ok(_) => listener.success(&result),
            Err(error) => listener.error(error),
        }

        result
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

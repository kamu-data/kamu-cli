// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu_core::utils::metadata_chain_comparator::ChainWithHead;
use kamu_core::*;
use odf::dataset::MetadataChainExt as _;

use super::collect_blocks::NewBlocks;
use super::progress::CompareChainsListenerAdapter;
use crate::utils::local_sync_writes::*;
use crate::utils::sync_increment::sync_increment;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const ENV_VAR_SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS: &str =
    "SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS";
const DEFAULT_SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS: usize = 10;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Settings of the simple protocol that hold for every transfer
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SimpleTransferProtocolConfig {
    /// Files copied at a time; 0 lifts the limit
    pub max_parallel_transfers: usize,
}

impl SimpleTransferProtocolConfig {
    /// Reads [`ENV_VAR_SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS`], falling back to
    /// the default when it is unset or not a number
    pub(crate) fn from_env() -> Self {
        Self::from_env_value(
            std::env::var(ENV_VAR_SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS)
                .ok()
                .as_deref(),
        )
    }

    fn from_env_value(maybe_value: Option<&str>) -> Self {
        let max_parallel_transfers = maybe_value
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(DEFAULT_SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS);
        Self {
            max_parallel_transfers,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct SimpleProtocolTransferOptions {
    pub max_parallel_transfers: usize,
    pub visibility_for_created_dataset: odf::DatasetVisibility,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Implements "Simple Transfer Protocol" as described in ODF spec
#[dill::component]
pub struct SimpleTransferProtocol {
    catalog: dill::Catalog,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl SimpleTransferProtocol {
    /// Pushes into a remote dataset, moving its `HEAD` by the storage's own
    /// compare-and-swap from `dst_head`
    pub(crate) async fn push(
        &self,
        src: Arc<dyn odf::Dataset>,
        src_head: odf::Multihash,
        dst: Arc<dyn odf::Dataset>,
        dst_head: Option<odf::Multihash>,
        validation: odf::dataset::AppendValidation,
        trust_source_hashes: bool,
        force: bool,
        transfer_options: SimpleProtocolTransferOptions,
        listener: Arc<dyn SyncListener + 'static>,
    ) -> Result<SyncResult, SyncError> {
        let listener_adapter = CompareChainsListenerAdapter::new(listener.clone());
        let Some(NewBlocks {
            src_head,
            blocks_desc_ordered,
        }) = Self::collect_new_blocks(
            src_head,
            src.as_metadata_chain(),
            dst_head.as_ref().map(|head| ChainWithHead {
                chain: dst.as_metadata_chain(),
                head,
            }),
            force,
            &listener_adapter,
        )
        .await?
        else {
            return Ok(SyncResult::UpToDate);
        };

        let num_blocks = u64::try_from(blocks_desc_ordered.len()).unwrap();

        // Read before the destination head moves, so a failure here aborts the push
        let increment =
            sync_increment(src.as_metadata_chain(), dst_head.as_ref(), &src_head).await?;

        let stats = self
            .transfer_objects(
                &blocks_desc_ordered,
                src.as_ref(),
                dst.as_ref(),
                trust_source_hashes,
                listener.clone(),
                &transfer_options,
                num_blocks,
                listener_adapter.into_status(),
            )
            .await?;

        Self::append_to_remote(
            dst.as_ref(),
            blocks_desc_ordered,
            odf::dataset::AppendBatchOpts {
                validation,
                trust_hashes: trust_source_hashes,
            },
            dst_head.as_ref(),
        )
        .await?;
        Self::report_blocks_written(listener.as_ref(), stats, num_blocks);

        Ok(SyncResult::Updated {
            old_head: dst_head,
            new_head: src_head,
            num_blocks,
            increment,
        })
    }

    /// Writes the blocks and objects a local dataset lacks without moving its
    /// `HEAD`. A new dataset is stored from the source's `Seed`, without an
    /// entry or `HEAD`, for the commit to create
    pub(crate) async fn transfer_into_local(
        &self,
        src_ref: &odf::DatasetRefAny,
        src: Arc<dyn odf::Dataset>,
        dst: &SyncFromTarget,
        validation: odf::dataset::AppendValidation,
        trust_source_hashes: bool,
        force: bool,
        transfer_options: SimpleProtocolTransferOptions,
        listener: Arc<dyn SyncListener + 'static>,
    ) -> Result<SyncFromTransfer, SyncError> {
        let dst_chain = match dst {
            SyncFromTarget::Existing {
                dataset,
                expected_head,
            } => expected_head.as_ref().map(|head| ChainWithHead {
                chain: dataset.as_metadata_chain(),
                head,
            }),
            SyncFromTarget::New(_) => None,
        };
        let dst_head = dst_chain.map(|dst| dst.head);

        let src_head = Self::get_src_head(src_ref, src.as_metadata_chain()).await?;

        let listener_adapter = CompareChainsListenerAdapter::new(listener.clone());
        let Some(NewBlocks {
            src_head,
            mut blocks_desc_ordered,
        }) = Self::collect_new_blocks(
            src_head,
            src.as_metadata_chain(),
            dst_chain,
            force,
            &listener_adapter,
        )
        .await?
        else {
            return Ok(SyncFromTransfer::UpToDate);
        };

        let num_blocks = u64::try_from(blocks_desc_ordered.len()).unwrap();

        // `collect_new_blocks` returned at least one block; the oldest is last
        ensure_seed_matches_headless_target(dst, blocks_desc_ordered.last().unwrap())?;
        let TransferTarget {
            storage: dst_dataset,
            target,
        } = TransferTarget::prepare(
            &self.catalog,
            dst,
            transfer_options.visibility_for_created_dataset,
            || blocks_desc_ordered.pop().unwrap(),
        )
        .await?;

        let stats = self
            .transfer_objects(
                &blocks_desc_ordered,
                src.as_ref(),
                dst_dataset.as_ref(),
                trust_source_hashes,
                listener.clone(),
                &transfer_options,
                num_blocks,
                listener_adapter.into_status(),
            )
            .await?;

        append_transferred_blocks(
            dst_dataset.as_ref(),
            Box::new(blocks_desc_ordered.into_iter().rev()),
            odf::dataset::AppendBatchOpts {
                validation,
                trust_hashes: trust_source_hashes,
            },
        )
        .await?;
        Self::report_blocks_written(listener.as_ref(), stats, num_blocks);

        let increment =
            sync_increment(dst_dataset.as_metadata_chain(), dst_head, &src_head).await?;

        Ok(SyncFromTransfer::Transferred(SyncFromTransferred {
            target,
            new_head: src_head,
            num_blocks,
            increment,
        }))
    }

    /// The `HEAD` of a remote repository is not a dataset reference of this
    /// node, so it moves as soon as the blocks are written, by the chain's
    /// own compare-and-swap, instead of in a commit transaction of this node
    async fn append_to_remote(
        dst: &dyn odf::Dataset,
        blocks_desc_ordered: Vec<odf::dataset::HashedMetadataBlockBytesDecoded>,
        append_opts: odf::dataset::AppendBatchOpts,
        expected_head: Option<&odf::Multihash>,
    ) -> Result<(), SyncError> {
        use odf::dataset::AppendBatchAndSetHeadError as E;

        dst.as_metadata_chain()
            .append_batch_and_set_head(
                Box::new(blocks_desc_ordered.into_iter().rev()),
                append_opts,
                expected_head,
            )
            .await
            .map_err(|e| match e {
                E::Append(e) => map_append_batch_error(e),
                E::SetHead(e) => e.into(),
            })?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_env_value_reads_a_number() {
        assert_eq!(
            SimpleTransferProtocolConfig::from_env_value(Some("3")).max_parallel_transfers,
            3
        );
    }

    #[test]
    fn test_from_env_value_falls_back_to_the_default() {
        for maybe_value in [None, Some("many"), Some("-1")] {
            assert_eq!(
                SimpleTransferProtocolConfig::from_env_value(maybe_value).max_parallel_transfers,
                DEFAULT_SIMPLE_PROTOCOL_MAX_PARALLEL_TRANSFERS,
                "{maybe_value:?}"
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

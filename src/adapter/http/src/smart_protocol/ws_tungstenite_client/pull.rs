// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;

use futures::stream::{StreamExt, TryStreamExt};
use internal_error::{ErrorIntoInternal, ResultIntoInternal};
use kamu::utils::local_sync_writes::{TransferTarget, append_transferred_blocks};
use kamu::utils::smart_transfer_protocol::TransferOptions;
use kamu::utils::sync_increment::sync_increment;
use kamu_core::*;
use url::Url;

use super::WsSmartTransferProtocolClient;
use super::transport::{
    TungsteniteStream,
    close_after_flow,
    read_phase_payload,
    write_phase_payload,
};
use crate::smart_protocol::RemoteRequestAccess;
use crate::smart_protocol::errors::*;
use crate::smart_protocol::messages::*;
use crate::smart_protocol::phases::*;
use crate::smart_protocol::protocol_dataset_helper::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[common_macros::method_names_consts]
impl WsSmartTransferProtocolClient {
    #[tracing::instrument(
        level = "info",
        name = WsSmartTransferProtocolClient_pull_send_request,
        skip_all,
        fields(
            dst_head = dst_head.as_ref().map(tracing::field::display),
            num_blocks = tracing::field::Empty,
            num_objects = tracing::field::Empty,
            bytes = tracing::field::Empty,
        )
    )]
    async fn pull_send_request(
        &self,
        socket: &mut TungsteniteStream,
        dst_head: Option<odf::Multihash>,
        force_update_if_diverged: bool,
    ) -> Result<DatasetPullSuccessResponse, PullClientError> {
        let pull_request_message = DatasetPullRequest {
            begin_after: dst_head,
            stop_at: None,
            force_update_if_diverged,
        };

        tracing::debug!("Sending pull request: {pull_request_message:?}");

        write_phase_payload(socket, pull_request_message, PullPhase::InitialRequest).await?;

        tracing::debug!("Reading pull request response");

        let dataset_pull_response =
            read_phase_payload::<DatasetPullResponse>(socket, PullPhase::InitialRequest).await?;

        match dataset_pull_response {
            Ok(success) => {
                let plan = &success.transfer_plan;
                tracing::Span::current()
                    .record("num_blocks", plan.num_blocks)
                    .record("num_objects", plan.num_objects)
                    .record(
                        "bytes",
                        plan.bytes_in_raw_blocks + plan.bytes_in_raw_objects,
                    );
                tracing::debug!(
                    num_blocks = % success.transfer_plan.num_blocks,
                    bytes_in_raw_blocks = % success.transfer_plan.bytes_in_raw_blocks,
                    num_objects = % success.transfer_plan.num_objects,
                    bytes_in_raw_objects = % success.transfer_plan.bytes_in_raw_objects,
                    "Pull response estimate",
                );
                Ok(success)
            }
            Err(DatasetPullRequestError::Internal(e)) => Err(PullClientError::Internal(
                ClientInternalError::from(e).int_err(),
            )),
            Err(DatasetPullRequestError::SeedBlockOverwriteRestricted(_)) => Err(
                PullClientError::OverwriteSeedBlock(OverwriteSeedBlockError {}),
            ),
            Err(DatasetPullRequestError::InvalidInterval(DatasetPullInvalidIntervalError {
                head,
                tail,
            })) => Err(PullClientError::InvalidInterval(
                odf::dataset::InvalidIntervalError { head, tail },
            )),
        }
    }

    #[tracing::instrument(
        level = "info",
        name = WsSmartTransferProtocolClient_pull_send_metadata_request,
        skip_all,
        fields(num_blocks = tracing::field::Empty)
    )]
    async fn pull_send_metadata_request(
        &self,
        socket: &mut TungsteniteStream,
    ) -> Result<DatasetMetadataPullResponse, PullClientError> {
        let pull_metadata_request = DatasetPullMetadataRequest {};
        tracing::debug!("Sending pull metadata request");

        write_phase_payload(socket, pull_metadata_request, PullPhase::MetadataRequest).await?;

        tracing::debug!("Reading pull metadata request response");

        let dataset_metadata_pull_response =
            read_phase_payload::<DatasetMetadataPullResponse>(socket, PullPhase::MetadataRequest)
                .await?;

        tracing::Span::current().record(
            "num_blocks",
            dataset_metadata_pull_response.blocks.num_blocks,
        );

        tracing::debug!(
            num_blocks = % dataset_metadata_pull_response.blocks.num_blocks,
            media_type = % dataset_metadata_pull_response.blocks.media_type,
            encoding = % dataset_metadata_pull_response.blocks.encoding,
            payload_length = % dataset_metadata_pull_response.blocks.payload.len(),
            "Obtained compressed objects batch",
        );

        Ok(dataset_metadata_pull_response)
    }

    async fn pull_send_objects_request(
        &self,
        socket: &mut TungsteniteStream,
        object_files: Vec<ObjectFileReference>,
    ) -> Result<DatasetPullObjectsTransferResponse, PullClientError> {
        let pull_objects_request = DatasetPullObjectsTransferRequest { object_files };
        tracing::debug!(
            num_objects = % pull_objects_request.object_files.len(),
            "Sending pull objects request",
        );

        write_phase_payload(socket, pull_objects_request, PullPhase::ObjectsRequest).await?;

        tracing::debug!("Reading pull objects request response");

        let dataset_objects_pull_response =
            read_phase_payload::<DatasetPullObjectsTransferResponse>(
                socket,
                PullPhase::ObjectsRequest,
            )
            .await?;

        tracing::debug!(
            num_objects = % dataset_objects_pull_response
                .object_transfer_strategies
                .len(),
            "Obtained transfer strategies",
        );

        dataset_objects_pull_response
            .object_transfer_strategies
            .iter()
            .for_each(|s| {
                tracing::debug!(
                    physical_hash = % s.object_file.physical_hash,
                    download_from_url = % url_without_query(&s.download_from.url),
                    pull_strategy = ? s.pull_strategy,
                    expires_at = ? s.download_from.expires_at,
                    "Detailed file download strategy",
                );
            });

        Ok(dataset_objects_pull_response)
    }

    #[tracing::instrument(
        level = "info",
        name = WsSmartTransferProtocolClient_pull_objects,
        skip_all,
        fields(num_objects = object_files.len())
    )]
    async fn pull_objects(
        &self,
        socket: &mut TungsteniteStream,
        dst: &dyn odf::Dataset,
        object_files: Vec<ObjectFileReference>,
        max_parallel_transfers: usize,
        addresses: odf::storage::RemoteAddresses,
    ) -> Result<(), SyncError> {
        // TODO: analyze sizes and split on stages
        let object_files_transfer_plan = if object_files.is_empty() {
            vec![]
        } else {
            vec![object_files]
        };

        tracing::debug!(
            "Object files transfer plan consist of {} stages",
            object_files_transfer_plan.len()
        );

        let mut stage_index = 0;
        for stage_object_files in object_files_transfer_plan {
            stage_index += 1;
            tracing::debug!(
                "Stage #{stage_index}: querying {} data objects",
                stage_object_files.len()
            );

            let requested_objects = stage_object_files.clone();
            let dataset_objects_pull_response = self
                .pull_send_objects_request(socket, stage_object_files)
                .await
                .inspect_err(|e| tracing::debug!("Pull process aborted with error: {e}"))
                .int_err()?;

            // The server chooses which objects to send; the blocks must not be
            // committed without any of the files they reference
            Self::ensure_all_objects_offered(
                requested_objects,
                &dataset_objects_pull_response.object_transfer_strategies,
            )?;

            futures::stream::iter(dataset_objects_pull_response.object_transfer_strategies)
                .map(Ok)
                .try_for_each_concurrent(/* limit */ max_parallel_transfers, |s| async move {
                    dataset_import_object_file(dst, s, addresses).await
                })
                .await?;
        }

        Ok(())
    }

    /// Fails unless the server offered every requested object under its type,
    /// which picks the repository it is stored in. An offered object that
    /// cannot be delivered fails its download instead
    fn ensure_all_objects_offered(
        requested_objects: Vec<ObjectFileReference>,
        strategies: &[PullObjectTransferStrategy],
    ) -> Result<(), CorruptedSourceError> {
        let offered: HashSet<(&ObjectType, &odf::Multihash)> = strategies
            .iter()
            .map(|strategy| {
                (
                    &strategy.object_file.object_type,
                    &strategy.object_file.physical_hash,
                )
            })
            .collect();
        let missing: Vec<ObjectFileReference> = requested_objects
            .into_iter()
            .filter(|object| !offered.contains(&(&object.object_type, &object.physical_hash)))
            .collect();

        match missing.first() {
            None => Ok(()),
            Some(first_missing) => Err(CorruptedSourceError {
                message: format!(
                    "Server did not send {} file(s) the pulled blocks reference, such as {:?} {}",
                    missing.len(),
                    first_missing.object_type,
                    first_missing.physical_hash,
                ),
                source: None,
            }),
        }
    }

    pub(super) async fn pull_flow(
        &self,
        http_src_url: &Url,
        src_access: &odf::dataset::RemoteAccess,
        dst: &SyncFromTarget,
        transfer_options: TransferOptions,
    ) -> Result<SyncFromTransfer, SyncError> {
        let remote = RemoteRequestAccess {
            headers: src_access.headers_for(http_src_url, self.dataset_credential_resolver())?,
            addresses: src_access.addresses,
        };

        let (dst_dataset, dst_head) = match dst {
            SyncFromTarget::Existing {
                dataset,
                expected_head,
            } => (Some(dataset), expected_head.as_ref()),
            SyncFromTarget::New(_) => (None, None),
        };

        // A forced pull skips the head check that would otherwise reveal a
        // different dataset, so compare the IDs before transferring anything
        if transfer_options.force_update_if_diverged
            && let Some(dst_dataset) = dst_dataset
            && let Some(mismatch) =
                Self::find_pull_dataset_id_mismatch(http_src_url, &remote, dst_dataset).await
        {
            return Err(mismatch.into());
        }

        let mut ws_stream = Self::connect(http_src_url, "pull", &remote).await?;

        let flow_result = async {
            let ws_stream = &mut ws_stream;

            let dataset_pull_result = match self
                .pull_send_request(
                    ws_stream,
                    dst_head.cloned(),
                    transfer_options.force_update_if_diverged,
                )
                .await
                .inspect_err(|e| tracing::debug!("Pull process aborted with error: {e}"))
            {
                Ok(dataset_pull_result) => dataset_pull_result,
                Err(e) => {
                    let e = match e {
                        PullClientError::InvalidInterval(e) => {
                            // The server could not find our head in its chain
                            match dst_dataset {
                                Some(dst_dataset) => {
                                    match self
                                        .compare_heads_with_remote(
                                            dst_dataset.as_metadata_chain(),
                                            http_src_url,
                                            src_access,
                                            true,
                                            &e,
                                        )
                                        .await
                                    {
                                        Some(err) => err,
                                        None => {
                                            let maybe_mismatch =
                                                Self::find_pull_dataset_id_mismatch(
                                                    http_src_url,
                                                    &remote,
                                                    dst_dataset,
                                                )
                                                .await;
                                            Self::diverged_or_id_mismatch(e, maybe_mismatch)
                                        }
                                    }
                                }
                                None => Self::diverged_or_id_mismatch(e, None),
                            }
                        }
                        PullClientError::OverwriteSeedBlock(e) => SyncError::OverwriteSeedBlock(e),
                        PullClientError::ReadFailed(_)
                        | PullClientError::WriteFailed(_)
                        | PullClientError::Internal(_) => SyncError::Internal(e.int_err()),
                    };
                    return Err(e);
                }
            };

            let sync_transfer = if dataset_pull_result.transfer_plan.num_blocks > 0 {
                let dataset_pull_metadata_response = self
                    .pull_send_metadata_request(ws_stream)
                    .await
                    .inspect_err(|e| tracing::debug!("Pull process aborted with error: {e}"))
                    .int_err()?;

                // A retry would receive the same blocks, so a batch that cannot be read is
                // a corrupted source, not a transient failure
                let mut new_blocks = decode_metadata_batch(&dataset_pull_metadata_response.blocks)
                    .map_err(|e| CorruptedSourceError {
                        message: "Server sent a metadata batch that cannot be read".to_owned(),
                        source: Some(e.into()),
                    })?;

                // Counted before the Seed of a new dataset is taken off the batch
                let num_blocks = u64::try_from(new_blocks.len()).unwrap();
                let new_head = new_blocks
                    .back()
                    .map(|(hash, _, _)| hash.clone())
                    .ok_or_else(|| CorruptedSourceError {
                        message: "Server sent no blocks for a non-empty transfer plan".to_owned(),
                        source: None,
                    })?;

                // Checked with or without `force`: an existing dataset without `HEAD`
                // receives a whole chain, `Seed` included
                if let SyncFromTarget::Existing { dataset, .. } = dst
                    && let Some(conflict) =
                        SeedConflict::find(new_blocks.front(), dataset.get_handle())
                {
                    return Err(match conflict {
                        SeedConflict::DatasetId { incoming, existing } => DatasetIdMismatchError {
                            src_dataset_id: incoming,
                            dst_dataset_id: existing,
                        }
                        .into(),
                        SeedConflict::Kind => {
                            SyncError::OverwriteSeedBlock(OverwriteSeedBlockError {})
                        }
                    });
                }

                // The commit only compares `HEAD` with the planned head, so without `force` the
                // batch itself must start there, or it would replace the local history
                if !transfer_options.force_update_if_diverged
                    && let Some((_, first_block, _)) = new_blocks.front()
                    && first_block.prev_block_hash.as_ref() != dst_head
                {
                    return Err(CorruptedSourceError {
                        message: "Server sent blocks that do not extend the local head".to_owned(),
                        source: None,
                    }
                    .into());
                }

                // The batch is non-empty: `new_head` was found in it
                let TransferTarget {
                    storage: dst_storage,
                    target,
                } = TransferTarget::prepare(
                    self.catalog(),
                    dst,
                    transfer_options.visibility_for_created_dataset,
                    || new_blocks.pop_front().unwrap(),
                )
                .await?;

                let object_files = collect_object_references_from_metadata(
                    dst_storage.as_ref(),
                    &new_blocks,
                    true,
                )
                .await?;

                self.pull_objects(
                    ws_stream,
                    dst_storage.as_ref(),
                    object_files,
                    transfer_options.max_parallel_transfers,
                    src_access.addresses,
                )
                .await?;

                append_transferred_blocks(
                    dst_storage.as_ref(),
                    Box::new(new_blocks.into_iter()),
                    odf::dataset::AppendBatchOpts::default(),
                )
                .await?;

                let increment =
                    sync_increment(dst_storage.as_metadata_chain(), dst_head, &new_head).await?;

                SyncFromTransfer::Transferred(SyncFromTransferred {
                    target,
                    new_head,
                    num_blocks,
                    increment,
                })
            } else {
                SyncFromTransfer::UpToDate
            };

            Ok::<_, SyncError>(sync_transfer)
        }
        .await;

        close_after_flow(&mut ws_stream, flow_result).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

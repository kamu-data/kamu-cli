// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

use futures::stream::{StreamExt, TryStreamExt};
use internal_error::ResultIntoInternal;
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
        name = WsSmartTransferProtocolClient_push_send_request,
        skip_all,
        fields(
            dst_head = dst_head.map(tracing::field::display),
            num_blocks = transfer_plan.num_blocks,
            num_objects = transfer_plan.num_objects,
            bytes = transfer_plan.bytes_in_raw_blocks + transfer_plan.bytes_in_raw_objects,
        )
    )]
    async fn push_send_request(
        &self,
        socket: &mut TungsteniteStream,
        transfer_plan: TransferPlan,
        dst_head: Option<&odf::Multihash>,
        force_update_if_diverged: bool,
        visibility_for_created_dataset: odf::DatasetVisibility,
    ) -> Result<DatasetPushRequestAccepted, PushClientError> {
        let push_request_message = DatasetPushRequest {
            current_head: dst_head.cloned(),
            transfer_plan,
            force_update_if_diverged,
            visibility_for_created_dataset,
        };

        tracing::debug!("Sending push request: {push_request_message:?}");

        write_phase_payload(socket, push_request_message, PushPhase::InitialRequest).await?;

        tracing::debug!("Reading push request response");

        let dataset_push_response =
            read_phase_payload::<DatasetPushResponse>(socket, PushPhase::InitialRequest).await?;

        let success = dataset_push_response?;
        tracing::debug!("Push response accepted");
        Ok(success)
    }

    #[tracing::instrument(
        level = "info",
        name = WsSmartTransferProtocolClient_push_send_metadata_request,
        skip_all,
        fields(%src_head, num_blocks = tracing::field::Empty)
    )]
    async fn push_send_metadata_request(
        &self,
        socket: &mut TungsteniteStream,
        src_dataset: &dyn odf::Dataset,
        src_head: &odf::Multihash,
        dst_head: Option<&odf::Multihash>,
        force_update_if_diverged: bool,
    ) -> Result<DatasetPushMetadataAccepted, PushClientError> {
        tracing::debug!("Sending push metadata request");

        let metadata_batch = prepare_dataset_metadata_batch(
            src_dataset.as_metadata_chain(),
            src_head,
            dst_head,
            force_update_if_diverged,
        )
        .await
        .int_err()?;

        tracing::Span::current().record("num_blocks", metadata_batch.num_blocks);

        tracing::debug!(
            num_blocks = % metadata_batch.num_blocks,
            payload_len = metadata_batch.payload.len(),
            "Metadata batch of blocks formed",
        );

        write_phase_payload(
            socket,
            DatasetPushMetadataRequest {
                new_blocks: metadata_batch,
            },
            PushPhase::MetadataRequest,
        )
        .await?;

        tracing::debug!("Reading push metadata response");

        let dataset_metadata_push_response =
            read_phase_payload::<DatasetPushMetadataResponse>(socket, PushPhase::MetadataRequest)
                .await??;

        Ok(dataset_metadata_push_response)
    }

    #[tracing::instrument(
        level = "info",
        name = WsSmartTransferProtocolClient_push_objects,
        skip_all,
        fields(num_objects = tracing::field::Empty)
    )]
    async fn push_objects(
        &self,
        socket: &mut TungsteniteStream,
        src: &dyn odf::Dataset,
        src_head: &odf::Multihash,
        dst_head: Option<&odf::Multihash>,
        transfer_options: TransferOptions,
        addresses: odf::dataset::RemoteAddresses,
    ) -> Result<(), SyncError> {
        let missing_objects = collect_object_references_from_interval(
            src,
            src_head,
            dst_head,
            transfer_options.force_update_if_diverged,
            false,
        )
        .await
        .inspect_err(|e| tracing::debug!("Push process aborted with error: {e}"))?;

        tracing::Span::current().record("num_objects", missing_objects.len());

        let push_objects_response = self
            .push_send_objects_request(socket, missing_objects)
            .await
            .inspect_err(|e| tracing::debug!("Push process aborted with error: {e}"))?;

        self.export_group_of_object_files(
            socket,
            push_objects_response,
            src,
            transfer_options,
            addresses,
        )
        .await
    }

    async fn push_send_objects_request(
        &self,
        socket: &mut TungsteniteStream,
        object_files: Vec<ObjectFileReference>,
    ) -> Result<DatasetPushObjectsTransferAccepted, PushClientError> {
        let push_objects_request = DatasetPushObjectsTransferRequest {
            object_files,
            is_truncated: false, // TODO: split on pages to avoid links expiry
        };
        tracing::debug!(
            objects_count = % push_objects_request.object_files.len(),
            "Sending push objects request"
        );

        write_phase_payload(socket, push_objects_request, PushPhase::ObjectsRequest).await?;

        tracing::debug!("Reading push objects request response");

        let dataset_objects_push_response =
            read_phase_payload::<DatasetPushObjectsTransferResponse>(
                socket,
                PushPhase::ObjectsRequest,
            )
            .await??;

        tracing::debug!(
            objects_count = % dataset_objects_push_response
                .object_transfer_strategies
                .len(),
            "Obtained transfer strategies",
        );

        dataset_objects_push_response
            .object_transfer_strategies
            .iter()
            .for_each(|s| match s.upload_to.as_ref() {
                Some(transfer_url) => {
                    tracing::debug!(
                        physical_hash = % s.object_file.physical_hash,
                        transfer_url = % url_without_query(&transfer_url.url),
                        push_strategy = ? s.push_strategy,
                        expires_at = ? transfer_url.expires_at,
                        "Object file upload strategy details"
                    );
                }
                None => {
                    tracing::debug!(
                        physical_hash = % s.object_file.physical_hash,
                        "Skipping object file upload"
                    );
                }
            });

        Ok(dataset_objects_push_response)
    }

    async fn export_group_of_object_files(
        &self,
        socket: &mut TungsteniteStream,
        push_objects_response: DatasetPushObjectsTransferAccepted,
        src: &dyn odf::Dataset,
        transfer_options: TransferOptions,
        addresses: odf::dataset::RemoteAddresses,
    ) -> Result<(), SyncError> {
        let uploaded_files_counter = AtomicI32::new(0);

        // Polled here rather than spawned, so an early return cancels the uploads
        let mut export = std::pin::pin!(
            futures::stream::iter(push_objects_response.object_transfer_strategies)
                .map(Ok)
                .try_for_each_concurrent(
                    /* limit */ transfer_options.max_parallel_transfers,
                    |s| {
                        let counter = &uploaded_files_counter;
                        async move {
                            let export_result = dataset_export_object_file(src, s, addresses).await;
                            counter.fetch_add(1, Ordering::Relaxed);
                            export_result
                        }
                    },
                )
        );

        loop {
            tokio::select! {
                progress_request = read_phase_payload::<DatasetPushObjectsUploadProgressRequest>(socket, PushPhase::ObjectsUploadProgress) => {
                    progress_request.int_err()?;
                    let uploaded_files_count: i32 = uploaded_files_counter.load(Ordering::Relaxed);
                    tracing::debug!(%uploaded_files_count, "Notifying server about the upload progress");
                    self
                        .push_send_objects_upload_progress(socket, uploaded_files_count)
                        .await
                        .int_err()?;
                }
                export_result = &mut export => {
                    export_result
                        .inspect_err(|e| tracing::error!(error = ?e, "File transfer failed"))?;
                    break;
                }
            }
        }

        tracing::debug!("Uploading group of files finished");

        self.push_send_objects_upload_complete(socket)
            .await
            .inspect_err(|e| tracing::debug!("Push process aborted with error: {e}"))
            .int_err()?;

        Ok(())
    }

    async fn push_send_objects_upload_progress(
        &self,
        socket: &mut TungsteniteStream,
        uploaded_objects_count: i32,
    ) -> Result<(), PushClientError> {
        tracing::debug!("Sending push objects upload progress");
        write_phase_payload(
            socket,
            DatasetPushObjectsUploadProgressResponse {
                details: ObjectsUploadProgressDetails::Running(
                    ObjectsUploadProgressDetailsRunning {
                        uploaded_objects_count,
                    },
                ),
            },
            PushPhase::ObjectsUploadProgress,
        )
        .await?;
        Ok(())
    }

    async fn push_send_objects_upload_complete(
        &self,
        socket: &mut TungsteniteStream,
    ) -> Result<(), PushClientError> {
        tracing::debug!("Sending push objects upload complete");
        write_phase_payload(
            socket,
            DatasetPushObjectsUploadProgressResponse {
                details: ObjectsUploadProgressDetails::Complete,
            },
            PushPhase::ObjectsUploadProgress,
        )
        .await?;
        Ok(())
    }

    #[tracing::instrument(
        level = "info",
        name = WsSmartTransferProtocolClient_push_send_complete_request,
        skip_all
    )]
    async fn push_send_complete_request(
        &self,
        socket: &mut TungsteniteStream,
    ) -> Result<(), PushClientError> {
        tracing::debug!("Sending push complete request");

        write_phase_payload(socket, DatasetPushComplete {}, PushPhase::CompleteRequest).await?;

        tracing::debug!("Reading push complete response");

        loop {
            let reply =
                read_phase_payload::<DatasetPushCompleteReply>(socket, PushPhase::CompleteRequest)
                    .await?;

            return match reply {
                // The server stops asking for progress once it reads that the
                // upload finished, but a request may already be on its way
                DatasetPushCompleteReply::StaleProgressRequest(_) => {
                    tracing::debug!(
                        "Skipping an upload progress request sent before the upload ended"
                    );
                    continue;
                }
                DatasetPushCompleteReply::Response(Ok(DatasetPushCompleteConfirmed {}))
                | DatasetPushCompleteReply::Legacy(DatasetPushCompleteLegacyConfirmed {}) => Ok(()),
                DatasetPushCompleteReply::Response(Err(e)) => Err(e.into()),
            };
        }
    }

    pub(super) async fn push_flow(
        &self,
        src: Arc<dyn odf::Dataset>,
        src_head: &odf::Multihash,
        http_dst_url: &Url,
        dst_access: &odf::dataset::RemoteAccess,
        dst_head: Option<&odf::Multihash>,
        transfer_options: TransferOptions,
    ) -> Result<SyncResult, SyncError> {
        let remote = RemoteRequestAccess {
            headers: dst_access.headers_for(http_dst_url, self.dataset_credential_resolver())?,
            addresses: dst_access.addresses,
        };

        // A forced push skips the head check that would otherwise reveal a
        // different dataset, so compare the IDs before transferring anything
        if transfer_options.force_update_if_diverged
            && dst_head.is_some()
            && let Some(mismatch) =
                Self::find_push_dataset_id_mismatch(src.as_ref(), http_dst_url, &remote).await
        {
            return Err(mismatch.into());
        }

        let transfer_plan = match prepare_dataset_transfer_plan(
            src.as_metadata_chain(),
            src_head,
            dst_head,
            transfer_options.force_update_if_diverged,
        )
        .await
        {
            Ok(transfer_plan) => transfer_plan,
            Err(PrepareDatasetTransferEstimateError::InvalidInterval(e)) => {
                // The destination head is missing from the source chain
                if let Some(err) = self
                    .compare_heads_with_remote(
                        src.as_metadata_chain(),
                        http_dst_url,
                        dst_access,
                        false,
                        &e,
                    )
                    .await
                {
                    return Err(err);
                }
                let maybe_mismatch =
                    Self::find_push_dataset_id_mismatch(src.as_ref(), http_dst_url, &remote).await;
                return Err(Self::diverged_or_id_mismatch(e, maybe_mismatch));
            }
            Err(PrepareDatasetTransferEstimateError::Internal(e)) => {
                return Err(SyncError::Internal(e));
            }
        };

        let num_blocks = transfer_plan.num_blocks;
        if num_blocks == 0 {
            return Ok(SyncResult::UpToDate);
        }

        // Read before connecting, so a failure here leaves the remote untouched
        let increment = sync_increment(src.as_metadata_chain(), dst_head, src_head).await?;

        let mut ws_stream = Self::connect(http_dst_url, "push", &remote).await?;

        let flow_result = async {
            let ws_stream = &mut ws_stream;

            self.push_send_request(
                ws_stream,
                transfer_plan,
                dst_head,
                transfer_options.force_update_if_diverged,
                transfer_options.visibility_for_created_dataset,
            )
            .await
            .inspect_err(|e| tracing::debug!("Push process aborted with error: {e}"))?;

            self.push_send_metadata_request(
                ws_stream,
                src.as_ref(),
                src_head,
                dst_head,
                transfer_options.force_update_if_diverged,
            )
            .await
            .inspect_err(|e| tracing::debug!("Push process aborted with error: {e}"))?;

            self.push_objects(
                ws_stream,
                src.as_ref(),
                src_head,
                dst_head,
                transfer_options,
                dst_access.addresses,
            )
            .await?;

            self.push_send_complete_request(ws_stream)
                .await
                .inspect_err(|e| tracing::debug!("Push process aborted with error: {e}"))?;

            Ok::<_, SyncError>(())
        }
        .await;
        close_after_flow(&mut ws_stream, flow_result).await?;

        Ok(SyncResult::Updated {
            old_head: dst_head.cloned(),
            new_head: src_head.clone(),
            num_blocks: u64::from(num_blocks),
            increment,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

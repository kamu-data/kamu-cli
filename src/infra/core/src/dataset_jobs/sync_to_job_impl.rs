// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use database_common::transaction;
use dill::{component, interface};
use futures::TryStreamExt as _;
use internal_error::ResultIntoInternal as _;
use kamu_accounts::Principal;
use kamu_core::{
    RemoteDatasetUrlResolver,
    SyncError,
    SyncListener,
    SyncOptions,
    SyncRefRemote,
    SyncResult,
    SyncService,
    SyncToJob,
    SyncToJobAttempt,
    SyncToJobError,
    SyncToPlanPayload,
    SyncToRequest,
};
use kamu_datasets::{
    DatasetOperation,
    DatasetOperationGuard,
    DatasetOperationRequest,
    ResolvedDataset,
};
use odf::dataset::MetadataChainExt as _;

use crate::SyncRequestBuilder;
use crate::utils::span_outcome::SpanOutcome;
use crate::utils::sync_increment::sync_increment;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
#[interface(dyn SyncToJob)]
pub struct SyncToJobImpl {
    catalog: dill::Catalog,
    sync_service: Arc<dyn SyncService>,
    remote_dataset_url_resolver: Arc<dyn RemoteDatasetUrlResolver>,
    dataset_factory: Arc<dyn odf::dataset::DatasetFactory>,
    principal: Arc<Principal>,
}

impl SyncToJobImpl {
    async fn plan_and_transfer(
        &self,
        src: &odf::DatasetHandle,
        dst: odf::DatasetRefRemote,
        dst_access: &odf::dataset::RemoteAccess,
        options: SyncOptions,
        maybe_listener: Option<Arc<dyn SyncListener>>,
        attempt: &SyncToJobAttempt<'_>,
    ) -> Result<SyncResult, SyncToJobError> {
        // 1: Authorize and resolve the source
        let (src_dataset, current_head) =
            transaction!(|dataset_operation_guard: Arc<dyn DatasetOperationGuard>,
                          sync_request_builder: Arc<SyncRequestBuilder>|
             -> Result<_, SyncToJobError> {
                dataset_operation_guard
                    .check_operation(
                        &self.principal,
                        &DatasetOperationRequest::new(src.clone(), DatasetOperation::SyncTo),
                    )
                    .await?;

                let (src_dataset, head) = sync_request_builder
                    .resolve_sync_source(src.as_local_ref())
                    .await?;
                src_dataset.detach_from_transaction();
                Ok((src_dataset, head))
            })?;

        // 2: Resolve the destination, which may call the remote
        let (dst, dst_head) = self.resolve_destination(dst, dst_access, options).await?;

        // 3: Plan, unless an earlier attempt planned already
        let plan = match &attempt.maybe_stored_plan {
            Some(stored_plan) if dst_head.as_ref() == Some(&stored_plan.source_head) => {
                return Self::completed_push(&src_dataset, stored_plan).await;
            }
            Some(stored_plan) => {
                Self::planned_destination(&src_dataset, &current_head, stored_plan, dst_head)
                    .await?
            }
            None => SyncToPlanPayload {
                source_head: current_head,
                expected_remote_head: dst_head,
            },
        };
        if plan.expected_remote_head.as_ref() != Some(&plan.source_head) {
            transaction!(|transaction_catalog| -> Result<_, SyncToJobError> {
                attempt
                    .hooks
                    .on_planned(&transaction_catalog, &plan)
                    .await?;
                Ok(())
            })?;
        }

        // 4: Transfer, with no transaction open; the destination commits
        let request = SyncToRequest {
            src: src_dataset,
            src_head: plan.source_head,
            dst,
            dst_head: plan.expected_remote_head,
        };
        let result = self
            .sync_service
            .sync_to(request, options, maybe_listener)
            .await?;
        Ok(result)
    }

    async fn resolve_destination(
        &self,
        dst: odf::DatasetRefRemote,
        dst_access: &odf::dataset::RemoteAccess,
        options: SyncOptions,
    ) -> Result<(SyncRefRemote, Option<odf::Multihash>), SyncError> {
        SyncRequestBuilder::resolve_sync_destination(
            self.remote_dataset_url_resolver.as_ref(),
            self.dataset_factory.as_ref(),
            dst,
            dst_access,
            options.create_if_not_exists,
        )
        .await
    }

    /// What the attempt that completed the push would have returned
    async fn completed_push(
        src_dataset: &ResolvedDataset,
        plan: &SyncToPlanPayload,
    ) -> Result<SyncResult, SyncToJobError> {
        let increment = sync_increment(
            src_dataset.as_metadata_chain(),
            plan.expected_remote_head.as_ref(),
            &plan.source_head,
        )
        .await?;
        Ok(SyncResult::Updated {
            old_head: plan.expected_remote_head.clone(),
            new_head: plan.source_head.clone(),
            num_blocks: increment.num_blocks,
            increment,
        })
    }

    /// The plan that a later attempt follows: the stored one while its head is
    /// still under the source's `HEAD` and the remote is where it expects. A
    /// first push may also have stopped after the remote created the dataset
    /// from its `Seed`, which it commits on its own; the attempt then pushes
    /// the rest on top of it. A source reset away from the planned head fails
    /// as a moved `HEAD`, so that the next attempt plans again
    async fn planned_destination(
        src_dataset: &ResolvedDataset,
        src_head: &odf::Multihash,
        stored_plan: &SyncToPlanPayload,
        dst_head: Option<odf::Multihash>,
    ) -> Result<SyncToPlanPayload, SyncError> {
        if !Self::is_head_or_ancestor(
            src_dataset.as_metadata_chain(),
            src_head,
            &stored_plan.source_head,
        )
        .await?
        {
            return Err(odf::dataset::RefCASError {
                reference: odf::BlockRef::Head,
                expected: Some(stored_plan.source_head.clone()),
                actual: Some(src_head.clone()),
            }
            .into());
        }
        if stored_plan.expected_remote_head == dst_head {
            return Ok(stored_plan.clone());
        }
        if stored_plan.expected_remote_head.is_none()
            && let Some(dst_head) = &dst_head
            && src_dataset
                .as_metadata_chain()
                .try_get_block(dst_head)
                .await?
                .is_some_and(|block| block.sequence_number == 0)
        {
            return Ok(SyncToPlanPayload {
                source_head: stored_plan.source_head.clone(),
                expected_remote_head: Some(dst_head.clone()),
            });
        }
        Err(odf::dataset::RefCASError {
            reference: odf::BlockRef::Head,
            expected: stored_plan.expected_remote_head.clone(),
            actual: dst_head,
        }
        .into())
    }

    /// Whether `block_hash` is `head` or one of its ancestors. Reads the blocks
    /// from `head` down to the sequence number of `block_hash` only
    async fn is_head_or_ancestor(
        chain: &dyn odf::MetadataChain,
        head: &odf::Multihash,
        block_hash: &odf::Multihash,
    ) -> Result<bool, SyncError> {
        let Some(block) = chain.try_get_block(block_hash).await? else {
            return Ok(false);
        };
        let mut blocks = chain.iter_blocks_interval(head.into(), None, false);
        while let Some((hash, ancestor)) = blocks.try_next().await.int_err()? {
            if ancestor.sequence_number <= block.sequence_number {
                return Ok(hash == *block_hash);
            }
        }
        Ok(false)
    }
}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl SyncToJob for SyncToJobImpl {
    #[tracing::instrument(level = "info", name = SyncToJobImpl_run, skip_all, fields(%src, %dst, outcome))]
    async fn run(
        &self,
        src: &odf::DatasetHandle,
        dst: odf::DatasetRefRemote,
        dst_access: &odf::dataset::RemoteAccess,
        options: SyncOptions,
        maybe_listener: Option<Arc<dyn SyncListener>>,
        attempt: SyncToJobAttempt<'_>,
    ) -> Result<SyncResult, SyncToJobError> {
        let result = self
            .plan_and_transfer(src, dst, dst_access, options, maybe_listener, &attempt)
            .await;
        match &result {
            Ok(SyncResult::Updated { .. }) => SpanOutcome::Updated,
            Ok(SyncResult::UpToDate) => SpanOutcome::UpToDate,
            Err(SyncToJobError::SourceNotFound(_)) => SpanOutcome::DatasetDeleted,
            Err(SyncToJobError::Access(_)) => SpanOutcome::NotAllowed,
            Err(SyncToJobError::Sync(e)) => SpanOutcome::from(e),
            Err(SyncToJobError::Hook(e)) => SpanOutcome::from(e),
        }
        .record();
        result
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

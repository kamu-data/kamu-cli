// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::component;
use kamu_core::{
    DatasetAnyRefUnresolvedError,
    RemoteDatasetUrlResolver,
    SyncError,
    SyncRefRemote,
    SyncToRequest,
    try_resolve_head,
};
use kamu_datasets::{DatasetRegistry, DatasetRegistryExt, ResolvedDataset};

use crate::utils::url_utils::is_ipfs_protocol;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
pub struct SyncRequestBuilder {
    dataset_registry: Arc<dyn DatasetRegistry>,
    dataset_factory: Arc<dyn odf::dataset::DatasetFactory>,
    remote_dataset_url_resolver: Arc<dyn RemoteDatasetUrlResolver>,
}

#[common_macros::method_names_consts]
impl SyncRequestBuilder {
    /// Builds a push of a local dataset to a remote destination
    #[tracing::instrument(name = SyncRequestBuilder_build_sync_request, level = "debug", skip_all, fields(%src_ref, %dst_ref, %create_dst_if_not_exists))]
    pub async fn build_sync_request(
        &self,
        src_ref: odf::DatasetRef,
        dst_ref: odf::DatasetRefRemote,
        create_dst_if_not_exists: bool,
    ) -> Result<SyncToRequest, SyncError> {
        let (src, src_head) = self.resolve_sync_source(src_ref).await?;
        let (dst, dst_head) = Self::resolve_sync_destination(
            self.remote_dataset_url_resolver.as_ref(),
            self.dataset_factory.as_ref(),
            dst_ref,
            &odf::dataset::RemoteAccess::node(),
            create_dst_if_not_exists,
        )
        .await?;

        Ok(SyncToRequest {
            src,
            src_head,
            dst,
            dst_head,
        })
    }

    /// The local dataset a push sends and its head, in the caller's transaction
    pub async fn resolve_sync_source(
        &self,
        src_ref: odf::DatasetRef,
    ) -> Result<(ResolvedDataset, odf::Multihash), SyncError> {
        let src = self.dataset_registry.get_dataset_by_ref(&src_ref).await?;
        let src_head = try_resolve_head(src.as_metadata_chain())
            .await?
            .ok_or_else(|| DatasetAnyRefUnresolvedError::new(src_ref))?;
        Ok((src, src_head))
    }

    /// The remote dataset a push sends to and its head, if it has one. The head
    /// of an IPFS destination that may be created is not read: the gateway takes
    /// long to answer for a name nobody published, and the push finds out by
    /// itself. Takes no transaction-scoped component, as it may call the remote
    /// and so runs with no transaction open
    pub async fn resolve_sync_destination(
        remote_dataset_url_resolver: &dyn RemoteDatasetUrlResolver,
        dataset_factory: &dyn odf::dataset::DatasetFactory,
        remote_ref: odf::DatasetRefRemote,
        access: &odf::dataset::RemoteAccess,
        create_if_not_exists: bool,
    ) -> Result<(SyncRefRemote, Option<odf::Multihash>), SyncError> {
        let remote_dataset_url = remote_dataset_url_resolver
            .resolve_dataset_url(&remote_ref)
            .await?;

        let dataset = dataset_factory
            .get_dataset_with_access(&remote_dataset_url, access, create_if_not_exists)
            .await?;

        let maybe_head = if create_if_not_exists && is_ipfs_protocol(&remote_dataset_url) {
            None
        } else {
            try_resolve_head(dataset.as_metadata_chain()).await?
        };
        if !create_if_not_exists && maybe_head.is_none() {
            return Err(DatasetAnyRefUnresolvedError::new(remote_ref.as_any_ref()).into());
        }

        let destination = SyncRefRemote {
            url: Arc::new(remote_dataset_url),
            access: access.clone(),
            dataset,
        };
        Ok((destination, maybe_head))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

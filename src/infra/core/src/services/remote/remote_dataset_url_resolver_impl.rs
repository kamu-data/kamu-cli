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
use internal_error::ResultIntoInternal;
use kamu_core::*;
use url::Url;

use crate::RemoteAliasResolverApiHelper;
use crate::utils::url_utils::{ensure_trailing_slash, is_odf_protocol, odf_to_transport_protocol};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
#[interface(dyn RemoteDatasetUrlResolver)]
pub struct RemoteDatasetUrlResolverImpl {
    remote_repo_reg: Arc<dyn RemoteRepositoryRegistry>,
    access_token_resolver: Arc<dyn odf::dataset::OdfServerAccessTokenResolver>,
}

impl RemoteDatasetUrlResolverImpl {
    /// The URL, or the server to ask for the account that the reference omits
    fn resolve_locally(
        &self,
        remote_ref: &odf::DatasetRefRemote,
    ) -> Result<LocalResolution, ResolveRemoteSourceError> {
        match remote_ref {
            // TODO: the reference can be resolved if using ODF protocol.
            // However, it is still difficult with simple folder repositories without index.
            odf::DatasetRefRemote::ID(_, _) => Err(RemoteDatasetByIdUnsupportedError {
                remote_ref: remote_ref.clone(),
            }
            .into()),
            odf::DatasetRefRemote::Url(url) => {
                let mut dataset_url = url.as_ref().clone();
                ensure_trailing_slash(&mut dataset_url);
                Ok(LocalResolution::Url(dataset_url))
            }
            odf::DatasetRefRemote::Alias(alias)
            | odf::DatasetRefRemote::Handle(odf::metadata::DatasetHandleRemote { alias, .. }) => {
                let remote_repo = self.remote_repo_reg.get_repository(&alias.repo_name)?;
                if !is_odf_protocol(&remote_repo.url) {
                    return Ok(LocalResolution::Url(
                        remote_repo
                            .url
                            .join(&format!("{}/", alias.local_alias()))
                            .unwrap(),
                    ));
                }
                let transfer_url = odf_to_transport_protocol(&remote_repo.url)?;
                if alias.account_name.is_none() {
                    return Ok(LocalResolution::AccountUnknown {
                        odf_transfer_url: transfer_url,
                        dataset_name: alias.dataset_name.clone(),
                    });
                }
                Ok(LocalResolution::Url(Self::odf_dataset_url(
                    &transfer_url,
                    alias.account_name.as_ref(),
                    &alias.dataset_name,
                )?))
            }
        }
    }

    fn odf_dataset_url(
        odf_transfer_url: &Url,
        maybe_account_name: Option<&odf::AccountName>,
        dataset_name: &odf::DatasetName,
    ) -> Result<Url, ResolveRemoteSourceError> {
        let mut remote_url = RemoteAliasResolverApiHelper::combine_remote_url(
            odf_transfer_url,
            maybe_account_name,
            dataset_name,
        )?;
        ensure_trailing_slash(&mut remote_url);
        Ok(remote_url)
    }
}

#[async_trait::async_trait]
impl RemoteDatasetUrlResolver for RemoteDatasetUrlResolverImpl {
    #[tracing::instrument(level = "debug", skip_all, fields(%remote_ref))]
    async fn resolve_dataset_url(
        &self,
        remote_ref: &odf::DatasetRefRemote,
    ) -> Result<Url, ResolveRemoteSourceError> {
        let (odf_transfer_url, dataset_name) = match self.resolve_locally(remote_ref)? {
            LocalResolution::Url(url) => return Ok(url),
            LocalResolution::AccountUnknown {
                odf_transfer_url,
                dataset_name,
            } => (odf_transfer_url, dataset_name),
        };

        let maybe_access_token = self
            .access_token_resolver
            .resolve_odf_dataset_access_token(&odf_transfer_url);
        let maybe_account_name = RemoteAliasResolverApiHelper::resolve_remote_account_name(
            &odf_transfer_url,
            maybe_access_token.as_ref(),
        )
        .await
        .int_err()?;
        Self::odf_dataset_url(
            &odf_transfer_url,
            maybe_account_name.as_ref(),
            &dataset_name,
        )
    }

    fn resolve_dataset_url_without_calls(
        &self,
        remote_ref: &odf::DatasetRefRemote,
    ) -> Result<Option<Url>, ResolveRemoteSourceError> {
        match self.resolve_locally(remote_ref)? {
            LocalResolution::Url(url) => Ok(Some(url)),
            LocalResolution::AccountUnknown { .. } => Ok(None),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the repository registry alone tells about the URL of a remote dataset
enum LocalResolution {
    Url(Url),
    /// The server at the transfer URL has to say whether it has accounts
    AccountUnknown {
        odf_transfer_url: Url,
        dataset_name: odf::DatasetName,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

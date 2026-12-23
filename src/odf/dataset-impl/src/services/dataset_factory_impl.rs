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
#[cfg(feature = "http")]
use internal_error::InternalError;
#[cfg(any(feature = "http", feature = "lfs"))]
use internal_error::{ErrorIntoInternal, ResultIntoInternal};
use odf_dataset::*;
#[cfg(any(feature = "http", feature = "lfs", feature = "s3"))]
use odf_storage::{
    MetadataBlockRepositoryCachingInMem,
    MetadataBlockRepositoryImpl,
    ReferenceRepositoryImpl,
    RemoteAddresses,
};
#[cfg(feature = "http")]
use odf_storage_http::*;
#[cfg(feature = "lfs")]
use odf_storage_lfs::*;
#[cfg(feature = "s3")]
use s3_utils::{S3Context, S3Metrics};
use url::Url;

#[cfg(any(feature = "http", feature = "lfs", feature = "s3"))]
use crate::MetadataChainReferenceRepositoryImpl;
#[cfg(any(feature = "http", feature = "lfs", feature = "s3"))]
use crate::{DatasetImpl, MetadataChainImpl};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct DatasetFactoryImpl {
    #[cfg(feature = "http")]
    ipfs_gateway: IpfsGateway,
    #[cfg(feature = "http")]
    access_token_resolver: Arc<dyn OdfServerAccessTokenResolver>,
    #[cfg(feature = "s3")]
    maybe_s3_metrics: Option<Arc<S3Metrics>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// TODO: Make digest configurable
#[cfg(feature = "lfs")]
type DatasetImplLocalFS = DatasetImpl<
    MetadataChainImpl<
        MetadataBlockRepositoryCachingInMem<
            MetadataBlockRepositoryImpl<ObjectRepositoryLocalFSSha3>,
        >,
        MetadataChainReferenceRepositoryImpl<ReferenceRepositoryImpl<NamedObjectRepositoryLocalFS>>,
    >,
    ObjectRepositoryLocalFSSha3,
    ObjectRepositoryLocalFSSha3,
    NamedObjectRepositoryLocalFS,
>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "s3")]
#[component(pub)]
#[interface(dyn DatasetFactory)]
impl DatasetFactoryImpl {
    #[allow(
        clippy::needless_pass_by_value,
        reason = "the gateway is moved into the struct only with the `http` feature"
    )]
    #[allow(
        unused_variables,
        reason = "parameters are used only by feature-gated storage backends"
    )]
    pub fn new(
        ipfs_gateway: IpfsGateway,
        access_token_resolver: Arc<dyn OdfServerAccessTokenResolver>,
        maybe_s3_metrics: Option<Arc<S3Metrics>>,
    ) -> Self {
        Self {
            #[cfg(feature = "http")]
            ipfs_gateway,
            #[cfg(feature = "http")]
            access_token_resolver,
            maybe_s3_metrics,
        }
    }
}

#[cfg(not(feature = "s3"))]
#[component(pub)]
#[interface(dyn DatasetFactory)]
impl DatasetFactoryImpl {
    #[expect(clippy::needless_pass_by_value)]
    #[expect(unused_variables)]
    pub fn new(
        ipfs_gateway: IpfsGateway,
        access_token_resolver: Arc<dyn OdfServerAccessTokenResolver>,
    ) -> Self {
        Self {
            #[cfg(feature = "http")]
            ipfs_gateway,
            #[cfg(feature = "http")]
            access_token_resolver,
        }
    }
}

impl DatasetFactoryImpl {
    #[cfg(feature = "lfs")]
    pub fn get_local_fs(layout: DatasetLayout) -> DatasetImplLocalFS {
        use super::DatasetLfsBuilderDefault;

        DatasetImpl::new(
            MetadataChainImpl::new(
                DatasetLfsBuilderDefault::build_meta_block_repo(layout.blocks_dir),
                MetadataChainReferenceRepositoryImpl::new(
                    DatasetLfsBuilderDefault::build_refs_repo(layout.refs_dir),
                ),
            ),
            DatasetLfsBuilderDefault::build_data_repo(layout.data_dir),
            DatasetLfsBuilderDefault::build_checkpoint_repo(layout.checkpoints_dir),
            DatasetLfsBuilderDefault::build_info_repo(layout.info_dir),
            Url::from_directory_path(&layout.root_dir).unwrap(),
        )
    }

    /// Opens the dataset at `base_url`, every request of which goes to its
    /// host, at an address of `addresses`
    #[cfg(feature = "http")]
    fn get_http(
        base_url: &Url,
        header_map: http::HeaderMap,
        addresses: RemoteAddresses,
    ) -> Result<impl Dataset + use<>, UnsupportedProtocolError> {
        addresses
            .check_ip_host(base_url)
            .map_err(|e| UnsupportedProtocolError::refused_address(base_url, &e))?;

        // When joining url without trailing '/', last path part is being dropped
        let mut base_url = base_url.clone();
        if !base_url.path().ends_with('/') {
            base_url.set_path(&format!("{}/", base_url.path()));
        }

        let client = http_client_for(&header_map, addresses);

        Ok(DatasetImpl::new(
            MetadataChainImpl::new(
                MetadataBlockRepositoryCachingInMem::new(MetadataBlockRepositoryImpl::new(
                    ObjectRepositoryHttp::new(
                        client.clone(),
                        base_url.join("blocks/").unwrap(),
                        header_map.clone(),
                    ),
                )),
                MetadataChainReferenceRepositoryImpl::new(ReferenceRepositoryImpl::new(
                    NamedObjectRepositoryHttp::new(
                        client.clone(),
                        base_url.join("refs/").unwrap(),
                        header_map.clone(),
                    ),
                )),
            ),
            ObjectRepositoryHttp::new(
                client.clone(),
                base_url.join("data/").unwrap(),
                header_map.clone(),
            ),
            ObjectRepositoryHttp::new(
                client.clone(),
                base_url.join("checkpoints/").unwrap(),
                header_map.clone(),
            ),
            NamedObjectRepositoryHttp::new(
                client.clone(),
                base_url.join("info/").unwrap(),
                header_map,
            ),
            base_url.clone(),
        ))
    }

    /// Creates new dataset proxy for an S3 URL
    ///
    /// Requests are signed only with the credentials `access` names, or those
    /// of this node when that is [`RemoteAccess::node`]. The host of an
    /// S3-compatible store, named by the URL or by the endpoint of `access`,
    /// must be at an address of `access` when it is checked here; the S3 client
    /// resolves it again on its own.
    ///
    /// WARNING: This function will create a new [`S3Context`] that will do
    /// credential resolution from scratch which can be very expensive.
    #[cfg(feature = "s3")]
    pub async fn get_s3_from_url(
        base_url: Url,
        access: &RemoteAccess,
        maybe_s3_metrics: Option<Arc<S3Metrics>>,
    ) -> Result<impl Dataset + use<>, UnsupportedProtocolError> {
        // TODO: PERF: We should ensure optimal credential reuse.
        //             Perhaps in future we should create a cache of S3Contexts keyed
        //             by an endpoint.

        use s3_utils::S3ContextBuilder;
        use secrecy::ExposeSecret;

        use super::DatasetS3BuilderDefault;
        Self::check_s3_store_host(&base_url, access).await?;

        let builder = S3Context::builder()
            .with_url(&base_url)
            .maybe(maybe_s3_metrics, S3ContextBuilder::with_metrics);
        let builder = match &access.credentials {
            RemoteCredentials::Node => builder,
            RemoteCredentials::Anonymous => builder.without_credentials(),
            RemoteCredentials::S3(S3Access {
                endpoint,
                region,
                keys,
            }) => {
                let builder = builder
                    .maybe(endpoint.as_ref(), S3ContextBuilder::with_endpoint)
                    .maybe(region.as_ref(), S3ContextBuilder::with_region);
                match keys {
                    Some(keys) => builder.with_credentials_from_keys(
                        keys.access_key.expose_secret(),
                        keys.secret_key.expose_secret(),
                    ),
                    None => builder.without_credentials(),
                }
            }
            RemoteCredentials::HttpHeaders(_) => {
                return Err(RemoteAccess::unsupported(&base_url));
            }
        };
        let s3_context = builder.build().await;

        Ok(DatasetImpl::new(
            MetadataChainImpl::new(
                DatasetS3BuilderDefault::build_meta_block_repo(
                    DatasetS3BuilderDefault::build_base_block_repo(&s3_context),
                ),
                MetadataChainReferenceRepositoryImpl::new(
                    DatasetS3BuilderDefault::build_refs_repo(&s3_context),
                ),
            ),
            DatasetS3BuilderDefault::build_data_repo(&s3_context),
            DatasetS3BuilderDefault::build_checkpoint_repo(&s3_context),
            DatasetS3BuilderDefault::build_info_repo(&s3_context),
            base_url,
        ))
    }

    /// Refuses an S3-compatible store whose host is outside the addresses of
    /// `access`. A bucket of AWS S3 has no such host
    #[cfg(feature = "s3")]
    async fn check_s3_store_host(
        base_url: &Url,
        access: &RemoteAccess,
    ) -> Result<(), UnsupportedProtocolError> {
        let store_url = match (&access.credentials, base_url.scheme()) {
            (_, "s3+http" | "s3+https") => Some(base_url.clone()),
            (
                RemoteCredentials::S3(S3Access {
                    endpoint: Some(endpoint),
                    ..
                }),
                _,
            ) => Some(Url::parse(endpoint).map_err(|_| RemoteAccess::unsupported(base_url))?),
            (
                RemoteCredentials::Node
                | RemoteCredentials::Anonymous
                | RemoteCredentials::HttpHeaders(_)
                | RemoteCredentials::S3(_),
                _,
            ) => None,
        };
        match store_url {
            Some(store_url) => access
                .addresses
                .check_host(&store_url)
                .await
                .map_err(|e| UnsupportedProtocolError::refused_address(base_url, &e)),
            None => Ok(()),
        }
    }

    #[cfg(feature = "http")]
    async fn get_ipfs_http(&self, base_url: Url) -> Result<impl Dataset + use<>, InternalError> {
        // Resolve IPNS DNSLink names if configured
        let dataset_url = match base_url.scheme() {
            "ipns" if self.ipfs_gateway.pre_resolve_dnslink => {
                let key = match base_url.host() {
                    Some(url::Host::Domain(k)) => Ok(k),
                    _ => Err("Malformed IPNS URL").int_err(),
                }?;

                if !key.contains('.') {
                    base_url
                } else {
                    tracing::info!(ipns_url = %base_url, "Resolving DNSLink name");
                    let cid = self.resolve_ipns_dnslink(key).await?;

                    let mut ipfs_url =
                        Url::parse(&format!("ipfs://{}{}", cid, base_url.path())).unwrap();

                    if !ipfs_url.path().ends_with('/') {
                        ipfs_url.set_path(&format!("{}/", ipfs_url.path()));
                    }

                    tracing::info!(ipns_url = %base_url, %ipfs_url, "Resolved DNSLink name");
                    ipfs_url
                }
            }
            _ => base_url,
        };

        // Re-map IPFS/IPNS urls to HTTP gateway URLs
        // Note: This is for read path only, write path is handled separately
        let dataset_url = {
            let cid = match dataset_url.host() {
                Some(url::Host::Domain(cid)) => Ok(cid),
                _ => Err("Malformed IPFS URL").int_err(),
            }?;

            let gw_url = self
                .ipfs_gateway
                .url
                .join(&format!(
                    "{}/{}{}",
                    dataset_url.scheme(),
                    cid,
                    dataset_url.path()
                ))
                .unwrap();

            tracing::info!(url = %dataset_url, gateway_url = %gw_url, "Mapping IPFS URL to the configured HTTP gateway");
            gw_url
        };

        let client = reqwest::Client::new();

        Ok(DatasetImpl::new(
            MetadataChainImpl::new(
                MetadataBlockRepositoryCachingInMem::new(MetadataBlockRepositoryImpl::new(
                    ObjectRepositoryHttp::new(
                        client.clone(),
                        dataset_url.join("blocks/").unwrap(),
                        Default::default(),
                    ),
                )),
                MetadataChainReferenceRepositoryImpl::new(ReferenceRepositoryImpl::new(
                    NamedObjectRepositoryIpfsHttp::new(
                        client.clone(),
                        dataset_url.join("refs/").unwrap(),
                    ),
                )),
            ),
            ObjectRepositoryHttp::new(
                client.clone(),
                dataset_url.join("data/").unwrap(),
                Default::default(),
            ),
            ObjectRepositoryHttp::new(
                client.clone(),
                dataset_url.join("checkpoints/").unwrap(),
                Default::default(),
            ),
            NamedObjectRepositoryIpfsHttp::new(client.clone(), dataset_url.join("info/").unwrap()),
            dataset_url.clone(),
        ))
    }

    #[cfg(feature = "http")]
    async fn resolve_ipns_dnslink(&self, domain: &str) -> Result<String, InternalError> {
        use hickory_resolver::Resolver;
        use hickory_resolver::config::ResolverConfig;
        use hickory_resolver::net::runtime::TokioRuntimeProvider;

        let r = Resolver::builder_with_config(
            ResolverConfig::default(),
            TokioRuntimeProvider::default(),
        )
        .build()
        .unwrap();
        let query = format!("_dnslink.{domain}");
        let result = r.txt_lookup(&query).await.int_err()?;

        let dnslink_re = regex::Regex::new(r"_?dnslink=/ipfs/(.*)").unwrap();

        for record in result.answers() {
            let data = record.to_string();
            tracing::debug!(%data, "Observed TXT record");

            if let Some(c) = dnslink_re.captures(&data) {
                return Ok(c.get(1).unwrap().as_str().to_owned());
            }
        }
        Err(DnsLinkResolutionError { record: query }.int_err())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// TODO: Refactor to multiple factory providers that get dispatched based on URL
// schema
#[async_trait::async_trait]
impl DatasetFactory for DatasetFactoryImpl {
    #[allow(
        unused_variables,
        reason = "parameters are used only by feature-gated storage backends"
    )]
    async fn get_dataset_with_access(
        &self,
        url: &Url,
        access: &RemoteAccess,
        create_if_not_exists: bool,
    ) -> Result<Arc<dyn Dataset>, BuildDatasetError> {
        match url.scheme() {
            "file" | "ipfs" | "ipns" | "ipfs+http" | "ipfs+https" | "ipns+http" | "ipns+https"
                if !access.is_node() =>
            {
                Err(RemoteAccess::unsupported(url).into())
            }
            #[cfg(feature = "lfs")]
            "file" => {
                let path = url
                    .to_file_path()
                    .map_err(|_| "Invalid file url".int_err())?;
                let layout = if create_if_not_exists
                    && (!path.exists() || path.read_dir().int_err()?.next().is_none())
                {
                    std::fs::create_dir_all(&path).int_err()?;
                    DatasetLayout::create(path).int_err()?
                } else {
                    DatasetLayout::new(path)
                };
                let ds = Self::get_local_fs(layout);
                Ok(Arc::new(ds) as Arc<dyn Dataset>)
            }
            #[cfg(feature = "http")]
            "http" | "https" => {
                let ds = Self::get_http(
                    url,
                    access.headers_for(url, self.access_token_resolver.as_ref())?,
                    access.addresses,
                )?;
                Ok(Arc::new(ds))
            }
            #[cfg(feature = "http")]
            "odf+http" | "odf+https" => {
                // TODO: PERF: Consider what speedups are possible in smart protocol
                let http_url = Url::parse(url.as_str().strip_prefix("odf+").unwrap()).unwrap();
                let ds = Self::get_http(
                    &http_url,
                    access.headers_for(&http_url, self.access_token_resolver.as_ref())?,
                    access.addresses,
                )?;
                Ok(Arc::new(ds))
            }
            #[cfg(feature = "http")]
            "ipfs" | "ipns" | "ipfs+http" | "ipfs+https" | "ipns+http" | "ipns+https" => {
                let ds = self.get_ipfs_http(url.clone()).await?;
                Ok(Arc::new(ds))
            }
            #[cfg(feature = "s3")]
            "s3" | "s3+http" | "s3+https" => {
                let ds = Self::get_s3_from_url(url.clone(), access, self.maybe_s3_metrics.clone())
                    .await?;
                Ok(Arc::new(ds))
            }
            _ => Err(UnsupportedProtocolError {
                message: None,
                url: url.clone(),
            }
            .into()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug)]
pub struct IpfsGateway {
    pub url: Url,
    pub pre_resolve_dnslink: bool,
}

impl Default for IpfsGateway {
    fn default() -> Self {
        Self {
            url: Url::parse("http://localhost:8080").unwrap(),
            pre_resolve_dnslink: true,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "http")]
#[derive(thiserror::Error, Debug)]
#[error("Failed to resolve DNSLink record: {record}")]
struct DnsLinkResolutionError {
    pub record: String,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

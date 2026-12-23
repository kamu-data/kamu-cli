// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;
use std::sync::Arc;

use dill::{component, interface};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_auth_rebac::{RebacService, RebacServiceExt};
use kamu_resources::{
    ApplyResourceRejection,
    ApplyResourceRejectionCategory,
    ResourceSpecPreApplyContext,
};
use kamu_task_system::{
    ConcurrencyKey,
    ResolveSyncEndpointError,
    SyncDirection,
    SyncEndpointResolver,
    SyncEndpointRights,
    TaskKindSpec,
    TaskManifestSpec,
    TaskResource,
    TaskResourceSpec,
    TaskSpecCanonicalizationError,
    TypedTaskKind,
};
use url::Url;

use crate::task_kinds::odf_task_kind_fields;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A kind that syncs a dataset with a remote endpoint, which its spec names in
/// one field, with the credentials to use
pub trait SyncTaskKind: TypedTaskKind {
    const DIRECTION: SyncDirection;

    /// The field of the endpoint
    const ENDPOINT_FIELD: &'static str;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// ODF's `SyncFrom`: pulls a remote dataset into the target
pub struct SyncFromTaskKind;

impl TypedTaskKind for SyncFromTaskKind {
    const KIND: &'static str = "SyncFrom";
    const HAS_TARGET: bool = true;
    const READ_NEEDS_MAINTAIN: bool = true;

    type Spec = odf::metadata::tasks::TaskSpecSyncFrom;

    odf_task_kind_fields!(TaskSpecSyncFrom, TaskSpecInputSyncFrom);
}

impl SyncTaskKind for SyncFromTaskKind {
    const DIRECTION: SyncDirection = SyncDirection::Pull;
    const ENDPOINT_FIELD: &'static str = "source";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// ODF's `SyncTo`: pushes the target to a remote endpoint. Pushes to one
/// address run one at a time
pub struct SyncToTaskKind;

impl SyncToTaskKind {
    /// The longest destination URL of a push, in bytes once normalized. The
    /// URL is the concurrency key, which the queue indexes, and an index entry
    /// has a size limit
    const MAX_DESTINATION_BYTES: usize = 1024;

    /// Refuses a destination URL over the limit the queue's key sets
    pub fn check_destination_length(url: &str) -> Result<(), TaskSpecCanonicalizationError> {
        if Self::normalized_url(url).len() > Self::MAX_DESTINATION_BYTES {
            return Err(TaskSpecCanonicalizationError::refused(format!(
                "the destination URL of a push must be at most {} bytes",
                Self::MAX_DESTINATION_BYTES
            )));
        }
        Ok(())
    }

    /// One form of each address of a remote dataset: the host in lower case, as
    /// for every scheme, and a trailing `/`, as a sync resolves it. A text that
    /// is no URL is left as it is
    fn normalized_url(url: &str) -> String {
        let Ok(mut url) = Url::parse(url) else {
            return url.to_string();
        };
        if let Some(host) = url.host_str().map(str::to_lowercase) {
            // A host that cannot be set keeps its case
            url.set_host(Some(&host)).ok();
        }
        if !url.path().ends_with('/') {
            url.set_path(&format!("{}/", url.path()));
        }
        url.into()
    }
}

impl TypedTaskKind for SyncToTaskKind {
    const KIND: &'static str = "SyncTo";
    const HAS_TARGET: bool = true;
    const READ_NEEDS_MAINTAIN: bool = true;

    type Spec = odf::metadata::tasks::TaskSpecSyncTo;

    odf_task_kind_fields!(TaskSpecSyncTo, TaskSpecInputSyncTo);

    fn canonicalized(spec: Self::Spec) -> Result<Self::Spec, TaskSpecCanonicalizationError> {
        Self::check_destination_length(&spec.destination.url)?;
        Ok(spec)
    }

    fn concurrency_key(spec: &TaskResourceSpec) -> Option<ConcurrencyKey> {
        let spec = Self::read(spec).ok()?;
        Some(ConcurrencyKey::new(Self::normalized_url(
            &spec.destination.url,
        )))
    }
}

impl SyncTaskKind for SyncToTaskKind {
    const DIRECTION: SyncDirection = SyncDirection::Push;
    const ENDPOINT_FIELD: &'static str = "destination";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Plugs a [`SyncTaskKind`] into the task system. Apply resolves the
/// credentials its endpoint names as the applying principal, with names
/// looked up in the task's account, and checks the address rules
pub struct SyncTaskKindSpec<K: SyncTaskKind> {
    sync_endpoint_resolver: Arc<dyn SyncEndpointResolver>,
    rebac_service: Arc<dyn RebacService>,
    _kind: PhantomData<fn() -> K>,
}

#[component(pub)]
#[interface(dyn TaskKindSpec)]
impl<K: SyncTaskKind> SyncTaskKindSpec<K> {
    pub fn new(
        sync_endpoint_resolver: Arc<dyn SyncEndpointResolver>,
        rebac_service: Arc<dyn RebacService>,
    ) -> Self {
        Self {
            sync_endpoint_resolver,
            rebac_service,
            _kind: PhantomData,
        }
    }

    fn rejected(
        category: ApplyResourceRejectionCategory,
        message: String,
    ) -> ApplyResourceRejection {
        ApplyResourceRejection { category, message }
    }

    /// The endpoint as references: a manifest's, or the handles an earlier
    /// apply stored, by their sets' IDs
    fn endpoint_input(
        spec: &TaskResourceSpec,
    ) -> Result<odf::metadata::tasks::SyncEndpointInput, serde_json::Error> {
        use serde::de::Error as _;

        let value = spec
            .params()
            .get(K::ENDPOINT_FIELD)
            .cloned()
            .ok_or_else(|| serde_json::Error::missing_field(K::ENDPOINT_FIELD))?;
        if let Ok(stored) =
            serde_json::from_value::<odf::metadata::serde::yaml::tasks::SyncEndpoint>(value.clone())
            && let Ok(stored) = odf::metadata::tasks::SyncEndpoint::try_from(stored)
        {
            return Ok(odf::metadata::tasks::SyncEndpointInput {
                url: stored.url,
                auth: stored.auth.map(Into::into),
            });
        }
        serde_json::from_value::<odf::metadata::serde::yaml::tasks::SyncEndpointInput>(value)?
            .try_into()
            .map_err(serde_json::Error::custom)
    }

    /// The node, or an administrator account
    async fn is_administrator(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
    ) -> Result<bool, InternalError> {
        // A principal of a type this node has no accounts for is no administrator
        let Ok(principal) = Principal::try_from(principal) else {
            return Ok(false);
        };
        self.rebac_service
            .is_principal_admin(&principal)
            .await
            .int_err()
    }

    async fn resolve_endpoint(
        &self,
        endpoint: odf::metadata::tasks::SyncEndpointInput,
        context: &ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<Result<odf::metadata::tasks::SyncEndpoint, ApplyResourceRejection>, InternalError>
    {
        use ApplyResourceRejectionCategory as C;
        use ResolveSyncEndpointError as E;

        let rights = if self.is_administrator(context.principal).await? {
            SyncEndpointRights::ALL
        } else {
            SyncEndpointRights::NONE
        };
        match self
            .sync_endpoint_resolver
            .resolve(
                context.principal,
                endpoint,
                context.account_id,
                rights,
                K::DIRECTION,
            )
            .await
        {
            Ok(endpoint) => Ok(Ok(endpoint)),
            Err(E::InvalidCredentialRef(e)) => Ok(Err(Self::rejected(
                C::BusinessValidationFailed,
                e.to_string(),
            ))),
            Err(E::CredentialNotFound(e)) => Ok(Err(Self::rejected(
                C::ReferencedObjectMissing,
                e.to_string(),
            ))),
            Err(E::Rejected(e)) => Ok(Err(Self::rejected(
                C::BusinessValidationFailed,
                e.to_string(),
            ))),
            Err(E::Internal(e)) => Err(e),
        }
    }
}

#[async_trait::async_trait]
impl<K: SyncTaskKind> TaskKindSpec for SyncTaskKindSpec<K> {
    fn kind(&self) -> &'static str {
        K::KIND
    }

    fn has_target(&self) -> bool {
        K::HAS_TARGET
    }

    fn check_manifest(
        &self,
        manifest: &TaskManifestSpec,
    ) -> Result<(), TaskSpecCanonicalizationError> {
        K::check_manifest(manifest)
    }

    async fn prepare(
        &self,
        spec: TaskResourceSpec,
        context: &ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<Result<TaskResourceSpec, ApplyResourceRejection>, InternalError> {
        use ApplyResourceRejectionCategory as C;

        let endpoint = match Self::endpoint_input(&spec) {
            Ok(endpoint) => endpoint,
            Err(e) => {
                return Ok(Err(Self::rejected(
                    C::BusinessValidationFailed,
                    e.to_string(),
                )));
            }
        };
        let endpoint = match self.resolve_endpoint(endpoint, context).await? {
            Ok(endpoint) => endpoint,
            Err(rejection) => return Ok(Err(rejection)),
        };

        let mut params = spec.params().clone();
        params.insert(
            K::ENDPOINT_FIELD.to_string(),
            serde_json::to_value(odf::metadata::serde::yaml::tasks::SyncEndpoint::from(
                endpoint,
            ))
            .int_err()?,
        );
        let spec = TaskResourceSpec::new(
            spec.kind(),
            spec.common().clone(),
            spec.target().cloned(),
            params,
        );
        Ok(K::canonicalized_spec(&spec)
            .map_err(|e| Self::rejected(C::BusinessValidationFailed, e.to_string())))
    }

    fn concurrency_key(&self, spec: &TaskResourceSpec) -> Option<ConcurrencyKey> {
        K::concurrency_key(spec)
    }

    fn read_needs_maintain(&self) -> bool {
        K::READ_NEEDS_MAINTAIN
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;
use std::sync::Arc;

use internal_error::InternalError;
use kamu_auth_rebac::RebacService;
use kamu_configuration::{ConfigValueResolver, ResolveValueHandleError};
use kamu_datasets::{DatasetEntryService, DatasetPermissionChecker, ResolveDatasetHandleError};
use kamu_resources::{
    ApplyResourceRejection,
    ApplyResourceRejectionCategory,
    ResourceSpecPreApply,
    ResourceSpecPreApplyContext,
    ResourceSpecPreApplyOutcome,
};
use kamu_task_system::{
    SyncDirection,
    SyncEndpointRules,
    TaskManifestSpec,
    TaskResource,
    TaskResourceSpec,
    TaskResourceSpecInput,
};

use crate::TaskTargetAccessHelper;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TaskSpecPreApply {
    dataset_entry_service: Arc<dyn DatasetEntryService>,
    config_value_resolver: Arc<dyn ConfigValueResolver>,
    target_access_helper: TaskTargetAccessHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn ResourceSpecPreApply<TaskResource>)]
impl TaskSpecPreApply {
    pub fn new(
        dataset_entry_service: Arc<dyn DatasetEntryService>,
        config_value_resolver: Arc<dyn ConfigValueResolver>,
        dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
        rebac_service: Arc<dyn RebacService>,
    ) -> Self {
        Self {
            dataset_entry_service,
            config_value_resolver,
            target_access_helper: TaskTargetAccessHelper::new(
                dataset_permission_checker,
                rebac_service,
            ),
        }
    }

    fn rejected(
        category: ApplyResourceRejectionCategory,
        message: impl Into<String>,
    ) -> ResourceSpecPreApplyOutcome<TaskResource> {
        ResourceSpecPreApplyOutcome::Rejected(ApplyResourceRejection {
            category,
            message: message.into(),
        })
    }

    /// Resolves the target as the applying principal sees it: a dataset they
    /// cannot read is reported missing, the same as one that does not exist
    async fn resolve_target(
        &self,
        target_ref: &odf::metadata::datasets::DatasetRef,
        context: &ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<Result<odf::DatasetHandle, ApplyResourceRejection>, InternalError> {
        let maybe_handle = match self
            .find_target(target_ref, context, &context.account.name)
            .await?
        {
            Ok(maybe_handle) => maybe_handle,
            Err(rejection) => return Ok(Err(rejection)),
        };
        if let Some(handle) = maybe_handle
            && self
                .target_access_helper
                .may_read(context.principal, &handle)
                .await?
        {
            return Ok(Ok(handle));
        }

        Ok(Err(ApplyResourceRejection {
            category: ApplyResourceRejectionCategory::ReferencedObjectMissing,
            message: format!(
                "target dataset {} not found",
                Self::describe(target_ref, &context.account.name)
            ),
        }))
    }

    /// A reference with an ID or DID picks the dataset by that alone, as its
    /// name and account go stale when the dataset is renamed. While it picks
    /// the stored target, the stored target is kept, so a re-apply stays
    /// identical. A reference by name is resolved again.
    async fn find_target(
        &self,
        target_ref: &odf::metadata::datasets::DatasetRef,
        context: &ResourceSpecPreApplyContext<'_, TaskResource>,
        bare_name_account: &odf::AccountName,
    ) -> Result<Result<Option<odf::DatasetHandle>, ApplyResourceRejection>, InternalError> {
        let by_identity = target_ref.id.is_some() || target_ref.did.is_some();
        let lookup_ref = if by_identity {
            odf::metadata::datasets::DatasetRef {
                account: None,
                name: None,
                ..target_ref.clone()
            }
        } else {
            target_ref.clone()
        };

        let stored_target = context
            .maybe_current_spec
            .and_then(TaskResourceSpec::target)
            .filter(|stored| by_identity && lookup_ref.matches(stored));
        if let Some(stored) = stored_target {
            return Ok(Ok(Some(stored.clone())));
        }

        match self
            .dataset_entry_service
            .resolve_dataset_handle(&lookup_ref, Some(bare_name_account))
            .await
        {
            Ok(maybe_handle) => Ok(Ok(maybe_handle)),
            Err(ResolveDatasetHandleError::InvalidRef(err)) => Ok(Err(ApplyResourceRejection {
                category: ApplyResourceRejectionCategory::BusinessValidationFailed,
                message: err.to_string(),
            })),
            Err(ResolveDatasetHandleError::Internal(err)) => Err(err),
        }
    }

    /// The remote endpoint of a sync spec, with its credentials as references.
    /// A stored spec refers to them by their sets' IDs, which are resolved again
    /// for the one who applies it
    fn sync_endpoint(
        new_spec: &TaskResourceSpecInput,
    ) -> Option<(odf::metadata::tasks::SyncEndpointInput, SyncDirection)> {
        use odf::metadata::tasks::{TaskSpec as Odf, TaskSpecInput as OdfInput};

        let stored = |endpoint: &odf::metadata::tasks::SyncEndpoint| {
            odf::metadata::tasks::SyncEndpointInput {
                url: endpoint.url.clone(),
                auth: endpoint.auth.clone().map(Into::into),
            }
        };
        match new_spec {
            TaskResourceSpecInput::Manifest(TaskManifestSpec::Odf(OdfInput::SyncFrom(spec))) => {
                Some((spec.source.clone(), SyncDirection::Pull))
            }
            TaskResourceSpecInput::Manifest(TaskManifestSpec::Odf(OdfInput::SyncTo(spec))) => {
                Some((spec.destination.clone(), SyncDirection::Push))
            }
            TaskResourceSpecInput::Canonical(TaskResourceSpec::Odf(Odf::SyncFrom(spec))) => {
                Some((stored(&spec.source), SyncDirection::Pull))
            }
            TaskResourceSpecInput::Canonical(TaskResourceSpec::Odf(Odf::SyncTo(spec))) => {
                Some((stored(&spec.destination), SyncDirection::Push))
            }
            TaskResourceSpecInput::Manifest(_) | TaskResourceSpecInput::Canonical(_) => None,
        }
    }

    /// The credentials of a sync endpoint, each value resolved to a handle as
    /// the applying principal sees it, and checked with the endpoint's URL
    async fn resolve_sync_auth(
        &self,
        endpoint: odf::metadata::tasks::SyncEndpointInput,
        direction: SyncDirection,
        context: &ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<Option<odf::metadata::tasks::SyncAuth>, SyncAuthResolutionError> {
        use odf::metadata::tasks::{SyncAuth, SyncAuthInput};

        let resolve = |value_ref| self.resolve_value(value_ref, context);
        let resolve_key = async |maybe_key| match maybe_key {
            Some(key) => resolve(key).await.map(Some),
            None => Ok(None),
        };
        let maybe_auth = match endpoint.auth {
            None => None,
            Some(SyncAuthInput::Bearer(auth)) => {
                Some(SyncAuth::Bearer(odf::metadata::tasks::SyncAuthBearer {
                    token: resolve(auth.token).await?,
                }))
            }
            Some(SyncAuthInput::Aws(auth)) => {
                Some(SyncAuth::Aws(odf::metadata::tasks::SyncAuthAws {
                    endpoint: auth.endpoint,
                    region: auth.region,
                    access_key: resolve_key(auth.access_key).await?,
                    secret_key: resolve_key(auth.secret_key).await?,
                }))
            }
            Some(SyncAuthInput::Headers(auth)) => {
                let mut headers = Vec::with_capacity(auth.headers.len());
                for header in auth.headers {
                    headers.push(odf::metadata::tasks::SyncAuthHeader {
                        name: header.name,
                        value: resolve(header.value).await?,
                    });
                }
                Some(SyncAuth::Headers(odf::metadata::tasks::SyncAuthHeaders {
                    headers,
                }))
            }
        };

        let is_administrator = self
            .target_access_helper
            .is_administrator(context.principal)
            .await?;
        SyncEndpointRules::check(
            &endpoint.url,
            maybe_auth.as_ref(),
            is_administrator,
            direction,
        )
        .map_err(|e| {
            SyncAuthResolutionError::Rejected(ApplyResourceRejection {
                category: ApplyResourceRejectionCategory::BusinessValidationFailed,
                message: e.to_string(),
            })
        })?;
        Ok(maybe_auth)
    }

    /// A value the applying principal may not use is reported missing, the same
    /// as one that does not exist. A name is looked up in the task's account
    async fn resolve_value(
        &self,
        value_ref: odf::metadata::config::ValueRef,
        context: &ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<odf::metadata::config::ValueHandle, SyncAuthResolutionError> {
        use ApplyResourceRejectionCategory as C;

        let rejected = |category, error: &dyn Error| {
            SyncAuthResolutionError::Rejected(ApplyResourceRejection {
                category,
                message: error.to_string(),
            })
        };
        self.config_value_resolver
            .resolve_value_handle(context.principal, &value_ref, context.account_id)
            .await
            .map_err(|e| match e {
                ResolveValueHandleError::InvalidRef(e) => rejected(C::BusinessValidationFailed, &e),
                ResolveValueHandleError::NotFound(e) => rejected(C::ReferencedObjectMissing, &e),
                ResolveValueHandleError::Internal(e) => SyncAuthResolutionError::Internal(e),
            })
    }

    /// How a message names the reference: by what resolution matched first
    fn describe(
        target_ref: &odf::metadata::datasets::DatasetRef,
        bare_name_account: &odf::AccountName,
    ) -> String {
        if let Some(id) = &target_ref.id {
            return format!("'{id}'");
        }
        if let Some(did) = &target_ref.did {
            return format!("'{did}'");
        }
        let account = target_ref.account.as_ref().map_or_else(
            || bare_name_account.to_string(),
            |account| match (&account.name, &account.did) {
                (Some(name), _) => name.to_string(),
                (None, Some(did)) => did.to_string(),
                (None, None) => bare_name_account.to_string(),
            },
        );
        let name = target_ref.name.as_ref().map_or("", |name| name.as_str());
        format!("'{account}/{name}'")
    }
}

#[async_trait::async_trait]
impl ResourceSpecPreApply<TaskResource> for TaskSpecPreApply {
    async fn pre_apply(
        &self,
        new_spec: TaskResourceSpecInput,
        context: ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<ResourceSpecPreApplyOutcome<TaskResource>, InternalError> {
        use ApplyResourceRejectionCategory as C;

        let target_ref = new_spec.target_ref();
        let maybe_sync_endpoint = Self::sync_endpoint(&new_spec);
        let spec = match new_spec.into_unresolved() {
            Ok(spec) => spec,
            Err(err) => return Ok(Self::rejected(C::BusinessValidationFailed, err.to_string())),
        };

        let target = if spec.has_target_field() {
            let Some(target_ref) = target_ref else {
                return Ok(Self::rejected(
                    C::BusinessValidationFailed,
                    format!("a task of kind '{}' needs a target", spec.kind()),
                ));
            };
            match self.resolve_target(&target_ref, &context).await? {
                Ok(target) => Some(target),
                Err(rejection) => return Ok(ResourceSpecPreApplyOutcome::Rejected(rejection)),
            }
        } else {
            None
        };

        let maybe_sync_auth = match maybe_sync_endpoint {
            Some((endpoint, direction)) => {
                match self.resolve_sync_auth(endpoint, direction, &context).await {
                    Ok(maybe_auth) => maybe_auth,
                    Err(SyncAuthResolutionError::Rejected(rejection)) => {
                        return Ok(ResourceSpecPreApplyOutcome::Rejected(rejection));
                    }
                    Err(SyncAuthResolutionError::Internal(e)) => return Err(e),
                }
            }
            None => None,
        };

        match spec.canonicalized(target) {
            Ok(mut spec) => {
                use odf::metadata::tasks::TaskSpec as Odf;
                match &mut spec {
                    TaskResourceSpec::Odf(Odf::SyncFrom(sync)) => {
                        sync.source.auth = maybe_sync_auth;
                    }
                    TaskResourceSpec::Odf(Odf::SyncTo(sync)) => {
                        sync.destination.auth = maybe_sync_auth;
                    }
                    TaskResourceSpec::Odf(
                        Odf::Ingest(_)
                        | Odf::Transform(_)
                        | Odf::Compaction(_)
                        | Odf::Reset(_)
                        | Odf::GarbageCollection(_)
                        | Odf::Verify(_)
                        | Odf::WebhookCall(_),
                    )
                    | TaskResourceSpec::PollingIngest(_)
                    | TaskResourceSpec::ResetToMetadata(_)
                    | TaskResourceSpec::WebhookDelivery(_)
                    | TaskResourceSpec::Probe(_) => {}
                }
                Ok(ResourceSpecPreApplyOutcome::Prepared(
                    TaskResourceSpecInput::Canonical(spec),
                ))
            }
            Err(err) => Ok(Self::rejected(C::BusinessValidationFailed, err.to_string())),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why the credentials of a sync source could not be resolved
enum SyncAuthResolutionError {
    Rejected(ApplyResourceRejection),
    Internal(InternalError),
}

impl From<InternalError> for SyncAuthResolutionError {
    fn from(e: InternalError) -> Self {
        Self::Internal(e)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

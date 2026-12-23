// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use kamu_auth_rebac::RebacService;
use kamu_datasets::{DatasetEntryService, DatasetPermissionChecker, ResolveDatasetHandleError};
use kamu_resources::{
    ApplyResourceRejection,
    ApplyResourceRejectionCategory,
    ResourceSpecPreApply,
    ResourceSpecPreApplyContext,
    ResourceSpecPreApplyOutcome,
};
use kamu_task_system::{
    TaskResource,
    TaskResourceSpec,
    TaskResourceSpecInput,
    TaskSpecCanonicalizationError,
};

use crate::{TaskKindRegistry, TaskTargetAccessHelper};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Prepares a task's spec for every kind alike: its kind must have a plug-in,
/// its common fields are canonicalized and its target is resolved, then its
/// kind's plug-in prepares the rest
pub struct TaskSpecPreApply {
    dataset_entry_service: Arc<dyn DatasetEntryService>,
    task_kind_registry: Arc<TaskKindRegistry>,
    target_access_helper: TaskTargetAccessHelper,
}

#[dill::component(pub)]
#[dill::interface(dyn ResourceSpecPreApply<TaskResource>)]
impl TaskSpecPreApply {
    pub fn new(
        dataset_entry_service: Arc<dyn DatasetEntryService>,
        task_kind_registry: Arc<TaskKindRegistry>,
        dataset_permission_checker: Arc<dyn DatasetPermissionChecker>,
        rebac_service: Arc<dyn RebacService>,
    ) -> Self {
        Self {
            dataset_entry_service,
            task_kind_registry,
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

        let Some(kind) = self.task_kind_registry.get(new_spec.kind()) else {
            let error = TaskSpecCanonicalizationError::KindNotSupported {
                kind: new_spec.kind().to_string(),
            };
            return Ok(Self::rejected(
                C::BusinessValidationFailed,
                error.to_string(),
            ));
        };

        let kind_name = kind.kind();
        let (common, target_ref, params) = match new_spec {
            TaskResourceSpecInput::Manifest(manifest) => {
                if let Err(err) = kind.check_manifest(&manifest) {
                    return Ok(Self::rejected(C::BusinessValidationFailed, err.to_string()));
                }
                match manifest.common.into_unresolved() {
                    Ok(common) => (common, manifest.target, manifest.params),
                    Err(err) => {
                        return Ok(Self::rejected(C::BusinessValidationFailed, err.to_string()));
                    }
                }
            }
            TaskResourceSpecInput::Canonical(spec) => (
                spec.common().clone(),
                spec.target().cloned().map(Into::into),
                spec.params().clone(),
            ),
        };
        let common = match common.canonicalized() {
            Ok(common) => common,
            Err(err) => return Ok(Self::rejected(C::BusinessValidationFailed, err.to_string())),
        };

        let target = match (kind.has_target(), target_ref) {
            (true, Some(target_ref)) => match self.resolve_target(&target_ref, &context).await? {
                Ok(target) => Some(target),
                Err(rejection) => return Ok(ResourceSpecPreApplyOutcome::Rejected(rejection)),
            },
            (true, None) => {
                return Ok(Self::rejected(
                    C::BusinessValidationFailed,
                    format!("a task of kind '{kind_name}' needs a target"),
                ));
            }
            (false, Some(_)) => {
                return Ok(Self::rejected(
                    C::BusinessValidationFailed,
                    format!("a task of kind '{kind_name}' takes no target"),
                ));
            }
            (false, None) => None,
        };

        let spec = TaskResourceSpec::new(kind_name, common, target, params);
        Ok(match kind.prepare(spec, &context).await? {
            // The stored spec stays when the new one means the same task, so
            // that apply sees no change
            Ok(spec) => ResourceSpecPreApplyOutcome::Prepared(TaskResourceSpecInput::Canonical(
                match context.maybe_current_spec {
                    Some(current) if kind.same_spec(current, &spec) => current.clone(),
                    Some(_) | None => spec,
                },
            )),
            Err(rejection) => ResourceSpecPreApplyOutcome::Rejected(rejection),
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

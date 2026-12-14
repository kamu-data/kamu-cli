// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::AccountService;
use kamu_datasets::{DatasetEntryService, ResolveDatasetHandleError};
use kamu_resources::{
    ApplyResourceRejection,
    ApplyResourceRejectionCategory,
    ResourceSpecPreApply,
    ResourceSpecPreApplyContext,
    ResourceSpecPreApplyOutcome,
};
use kamu_task_system::{TaskResource, TaskResourceSpec, TaskResourceSpecInput};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Canonicalizes a task spec before anything is stored: resolves the target
/// reference to a handle, refuses what the node cannot run yet, and fills the
/// defaults. The stored spec is never rewritten afterwards.
#[dill::component]
#[dill::interface(dyn ResourceSpecPreApply<TaskResource>)]
pub struct TaskSpecPreApply {
    account_service: Arc<dyn AccountService>,
    dataset_entry_service: Arc<dyn DatasetEntryService>,
}

impl TaskSpecPreApply {
    fn rejected(
        category: ApplyResourceRejectionCategory,
        message: impl Into<String>,
    ) -> ResourceSpecPreApplyOutcome<TaskResource> {
        ResourceSpecPreApplyOutcome::Rejected(ApplyResourceRejection {
            category,
            message: message.into(),
        })
    }

    /// A reference by ID or DID that matches the stored target keeps it, so a
    /// re-apply stays identical after the dataset is renamed; a reference by
    /// name is resolved again
    async fn resolve_target(
        &self,
        target_ref: &odf::metadata::datasets::DatasetRef,
        context: &ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<Result<odf::metadata::datasets::DatasetHandle, ApplyResourceRejection>, InternalError>
    {
        let stored_target = context
            .maybe_current_spec
            .and_then(TaskResourceSpec::target)
            .filter(|stored| {
                (target_ref.id.is_some() || target_ref.did.is_some()) && target_ref.matches(stored)
            });
        if let Some(stored) = stored_target {
            return Ok(Ok(stored.clone()));
        }

        let account = self
            .account_service
            .get_account_by_id(context.account_id)
            .await
            .int_err()?;

        match self
            .dataset_entry_service
            .resolve_dataset_handle(target_ref, Some(&account.account_name))
            .await
        {
            Ok(Some(handle)) => Ok(Ok(handle)),
            Ok(None) => Ok(Err(ApplyResourceRejection {
                category: ApplyResourceRejectionCategory::ReferencedObjectMissing,
                message: format!(
                    "target dataset {} not found",
                    Self::describe(target_ref, &account.account_name)
                ),
            })),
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

        let target_ref = new_spec.target_ref();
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

        match spec.canonicalized(target) {
            Ok(spec) => Ok(ResourceSpecPreApplyOutcome::Prepared(
                TaskResourceSpecInput::Canonical(spec),
            )),
            Err(err) => Ok(Self::rejected(C::BusinessValidationFailed, err.to_string())),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

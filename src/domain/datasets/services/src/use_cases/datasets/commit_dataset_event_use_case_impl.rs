// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::{component, interface};
use internal_error::{ErrorIntoInternal, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_auth_rebac::{RebacDatasetRefUnresolvedError, RebacDatasetRegistryFacade};
use kamu_datasets::{
    CheckTransformInputsError,
    CommitDatasetEventUseCase,
    DatasetPermission,
    TransformInputsAccessChecker,
};
use odf::dataset::{AppendError, CommitError, InvalidEventError};
use odf::metadata::EnumWithVariants;
use time_source::SystemTimeSource;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn CommitDatasetEventUseCase)]
pub struct CommitDatasetEventUseCaseImpl {
    rebac_dataset_registry_facade: Arc<dyn RebacDatasetRegistryFacade>,
    transform_inputs_access_checker: Arc<dyn TransformInputsAccessChecker>,
    principal: Arc<Principal>,
    system_time_source: Arc<dyn SystemTimeSource>,
}

impl CommitDatasetEventUseCaseImpl {
    async fn validate_event(
        &self,
        target: &odf::DatasetHandle,
        event: odf::MetadataEvent,
    ) -> Result<odf::MetadataEvent, CommitError> {
        if let Some(set_transform) = event.as_variant::<odf::metadata::SetTransform>() {
            use CheckTransformInputsError as E;
            match self
                .transform_inputs_access_checker
                .check(&self.principal, target, set_transform)
                .await
            {
                Ok(()) => {}
                Err(E::InaccessibleInputs(e)) => {
                    return Err(AppendError::InvalidBlock(
                        InvalidEventError::new(event, e.to_string()).into(),
                    )
                    .into());
                }
                // The target was resolved for `Write` before
                Err(E::Target(e)) => return Err(e.int_err().into()),
                Err(E::Internal(e)) => return Err(e.into()),
            }
        }

        Ok(event)
    }
}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl CommitDatasetEventUseCase for CommitDatasetEventUseCaseImpl {
    #[tracing::instrument(
        level = "info",
        name = CommitDatasetEventUseCaseImpl_execute,
        skip_all,
        fields(dataset_handle),
    )]
    async fn execute(
        &self,
        dataset_handle: &odf::DatasetHandle,
        event: odf::MetadataEvent,
    ) -> Result<odf::dataset::CommitResult, CommitError> {
        tracing::info!(?event, "Initiating event commit");

        let resolved_dataset = self
            .rebac_dataset_registry_facade
            .resolve_dataset_by_ref(&dataset_handle.as_local_ref(), DatasetPermission::Write)
            .await
            .map_err(|e| {
                use RebacDatasetRefUnresolvedError as E;
                match e {
                    E::Access(e) => CommitError::Access(e),
                    e @ (E::NotFound(_) | E::Internal(_)) => CommitError::Internal(e.int_err()),
                }
            })?;
        let event = self.validate_event(dataset_handle, event).await?;

        // The event goes on top of `HEAD` as it is now
        let old_head = resolved_dataset
            .as_metadata_chain()
            .resolve_ref(&odf::BlockRef::Head)
            .await
            .int_err()?;

        let commit_result = resolved_dataset
            .commit_event(
                event,
                odf::dataset::CommitOpts {
                    system_time: Some(self.system_time_source.now()),
                    prev_block_hash: Some(Some(&old_head)),
                    update_block_ref: false,
                    ..odf::dataset::CommitOpts::default()
                },
            )
            .await?;

        resolved_dataset
            .as_metadata_chain()
            .set_ref(
                &odf::BlockRef::Head,
                Some(&old_head),
                &commit_result.new_head,
                odf::dataset::SetRefOpts {
                    validate_block_present: true,
                },
            )
            .await?;

        Ok(commit_result)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

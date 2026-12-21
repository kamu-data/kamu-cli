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
use internal_error::ErrorIntoInternal;
use kamu_accounts::Principal;
use kamu_datasets::{
    AppendDatasetMetadataBatchUseCase,
    AppendDatasetMetadataBatchUseCaseError,
    AppendDatasetMetadataBatchUseCaseOptions,
    CheckTransformInputsError,
    ResolvedDataset,
    TransformInputsAccessChecker,
};
use odf::dataset::MetadataChainExt as _;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct AppendDatasetMetadataBatchUseCaseImpl {
    principal: Arc<Principal>,
    transform_inputs_access_checker: Arc<dyn TransformInputsAccessChecker>,
}

#[component(pub)]
#[interface(dyn AppendDatasetMetadataBatchUseCase)]
impl AppendDatasetMetadataBatchUseCaseImpl {
    pub fn new(
        principal: Arc<Principal>,
        transform_inputs_access_checker: Arc<dyn TransformInputsAccessChecker>,
    ) -> Self {
        Self {
            principal,
            transform_inputs_access_checker,
        }
    }

    async fn check_activated_transform(
        &self,
        target: &ResolvedDataset,
        old_head: Option<&odf::Multihash>,
        new_head: &odf::Multihash,
    ) -> Result<(), AppendDatasetMetadataBatchUseCaseError> {
        use CheckTransformInputsError as E;

        self.transform_inputs_access_checker
            .check_activated_transform(&self.principal, target, old_head, new_head)
            .await
            .map_err(|e| match e {
                E::InaccessibleInputs(e) => e.into(),
                // The caller authorized the principal to write to the target
                E::Target(e) => e.int_err().into(),
                E::Internal(e) => e.into(),
            })
    }
}

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl AppendDatasetMetadataBatchUseCase for AppendDatasetMetadataBatchUseCaseImpl {
    #[tracing::instrument(
        level = "info",
        name = AppendDatasetMetadataBatchUseCaseImpl_execute,
        skip_all,
        fields(dataset_id = %target.get_id(), ?new_blocks_len = new_blocks_into_it.size_hint())
    )]
    async fn execute(
        &self,
        target: &ResolvedDataset,
        new_blocks_into_it: Box<
            dyn Iterator<Item = odf::dataset::HashedMetadataBlockBytesDecoded> + Send,
        >,
        options: AppendDatasetMetadataBatchUseCaseOptions,
    ) -> Result<Option<odf::Multihash>, AppendDatasetMetadataBatchUseCaseError> {
        let Some(appended) = target
            .as_metadata_chain()
            .append_batch(new_blocks_into_it, options.append_opts)
            .await?
        else {
            return Ok(None);
        };

        let expected_head = options
            .set_ref_check_ref_mode
            .expected_head(appended.base_head);

        self.check_activated_transform(target, expected_head.as_ref(), &appended.new_head)
            .await?;

        target
            .as_metadata_chain()
            .set_ref(
                &odf::BlockRef::Head,
                expected_head.as_ref(),
                &appended.new_head,
                odf::dataset::SetRefOpts {
                    validate_block_present: true,
                },
            )
            .await?;

        Ok(Some(appended.new_head))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_accounts::Principal;
use kamu_adapter_flow_dataset as afs;
use kamu_adapter_task_dataset::SyncToTaskKind;
use kamu_auth_rebac::{RebacService, RebacServiceExt};
use kamu_core::{MetadataQueryService, TransformPlanner, VerifyTransformPlanError};
use kamu_datasets::{
    CheckTransformInputsError,
    DatasetEntryService,
    InaccessibleTransformInputsError,
    ResolvedDataset,
    TransformInputsAccessChecker,
};
use kamu_flow_system as fs;
use kamu_task_system::{
    ResolveSyncEndpointError,
    SyncDirection,
    SyncEndpointResolver,
    SyncEndpointRights,
};

use super::FlowNotFound;
use crate::prelude::*;
use crate::queries::DatasetRequestState;
use crate::utils;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) async fn ensure_scheduling_permission(
    ctx: &Context<'_>,
    dataset_request_state: &DatasetRequestState,
) -> Result<()> {
    utils::check_dataset_maintain_access(ctx, dataset_request_state).await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Interface)]
#[graphql(field(
    name = "message",
    ty = "String",
    desc = "Human-readable outcome message"
))]
pub(crate) enum FlowInDatasetError {
    NotFound(FlowNotFound),
}

pub(crate) async fn check_if_flow_belongs_to_dataset(
    ctx: &Context<'_>,
    flow_id: FlowID,
    dataset_id: &odf::metadata::datasets::DatasetDid,
) -> Result<Option<FlowInDatasetError>> {
    let flow_query_service = from_catalog_n!(ctx, dyn fs::FlowQueryService);

    match flow_query_service.get_flow(flow_id.into()).await {
        Ok(flow_state) => {
            if let Some(flow_dataset_id) =
                afs::FlowScopeDataset::maybe_dataset_id_in_scope(&flow_state.flow_binding.scope)
            {
                if flow_dataset_id != *dataset_id {
                    return Ok(Some(FlowInDatasetError::NotFound(FlowNotFound { flow_id })));
                }
            } else {
                // If the flow is not bound to a dataset, treat as not found in this dataset
                return Ok(Some(FlowInDatasetError::NotFound(FlowNotFound { flow_id })));
            }
        }
        Err(e) => {
            return match e {
                fs::GetFlowError::NotFound(_) => {
                    Ok(Some(FlowInDatasetError::NotFound(FlowNotFound { flow_id })))
                }
                fs::GetFlowError::Internal(e) => Err(GqlError::Internal(e)),
            };
        }
    }

    Ok(None)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn ensure_flow_applied_to_expected_dataset_kind(
    resolved_dataset: &ResolvedDataset,
    expected_dataset_kind: odf::DatasetKind,
) -> std::result::Result<(), FlowIncompatibleDatasetKind> {
    let actual_dataset_kind = resolved_dataset.get_kind();

    if actual_dataset_kind != expected_dataset_kind {
        Err(FlowIncompatibleDatasetKind {
            expected_dataset_kind: expected_dataset_kind.into(),
            actual_dataset_kind: actual_dataset_kind.into(),
        })
    } else {
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) async fn ensure_expected_dataset_kind(
    ctx: &Context<'_>,
    dataset_request_state: &DatasetRequestState,
    dataset_flow_type: DatasetFlowType,
) -> Result<Option<FlowIncompatibleDatasetKind>> {
    let maybe_expected_kind = match dataset_flow_type {
        DatasetFlowType::Ingest | DatasetFlowType::HardCompaction => Some(odf::DatasetKind::Root),
        DatasetFlowType::ExecuteTransform => Some(odf::DatasetKind::Derivative),
        DatasetFlowType::Reset
        | DatasetFlowType::ResetToMetadata
        | DatasetFlowType::Verify
        | DatasetFlowType::Push => None,
    };

    match maybe_expected_kind {
        Some(expected_kind) => {
            let resolved_dataset = dataset_request_state.resolved_dataset(ctx).await?;
            let dataset_kind = resolved_dataset.get_kind();

            if dataset_kind != expected_kind {
                Ok(Some(FlowIncompatibleDatasetKind {
                    expected_dataset_kind: expected_kind.into(),
                    actual_dataset_kind: dataset_kind.into(),
                }))
            } else {
                Ok(None)
            }
        }
        None => Ok(None),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Check flow preconditions and set default configurations if needed
pub(crate) async fn ensure_flow_preconditions(
    ctx: &Context<'_>,
    dataset_request_state: &DatasetRequestState,
    dataset_flow_type: DatasetFlowType,
    reset_configuration: Option<&FlowConfigResetInput>,
) -> Result<Option<FlowPreconditionsNotMet>> {
    let resolved_dataset = dataset_request_state.resolved_dataset(ctx).await?;

    match dataset_flow_type {
        DatasetFlowType::Ingest => {
            let metadata_query_service = from_catalog_n!(ctx, dyn MetadataQueryService);
            let source_res = metadata_query_service
                .get_active_polling_source(resolved_dataset)
                .await
                .int_err()?;
            if source_res.is_none() {
                return Ok(Some(FlowPreconditionsNotMet::new(
                    "No SetPollingSource event defined",
                )));
            }
        }

        DatasetFlowType::ExecuteTransform => {
            let (metadata_query_service, transform_inputs_access_checker, principal) = from_catalog_n!(
                ctx,
                dyn MetadataQueryService,
                dyn TransformInputsAccessChecker,
                Principal
            );
            let source_res = metadata_query_service
                .get_active_transform(resolved_dataset)
                .await?;

            match source_res {
                Some((_, set_transform_block)) => {
                    use CheckTransformInputsError as E;
                    match transform_inputs_access_checker
                        .check(
                            &principal,
                            dataset_request_state.dataset_handle(),
                            &set_transform_block.event,
                        )
                        .await
                    {
                        Ok(()) => {}
                        Err(E::InaccessibleInputs(e)) => {
                            return Ok(Some(FlowPreconditionsNotMet::new(e.to_string())));
                        }
                        Err(E::Internal(e)) => return Err(e.into()),
                    }
                }
                None => {
                    return Ok(Some(FlowPreconditionsNotMet::new(
                        "No SetTransform event defined",
                    )));
                }
            }
        }

        // What a verification replays, or where a push goes, is not known here:
        // see `ensure_transforms_can_be_replayed` and `resolve_push_rule`
        DatasetFlowType::HardCompaction
        | DatasetFlowType::ResetToMetadata
        | DatasetFlowType::Verify
        | DatasetFlowType::Push => (),

        DatasetFlowType::Reset => {
            use odf::dataset::MetadataChainExt as _;
            let metadata_chain = resolved_dataset.as_metadata_chain();
            let Some(current_head_hash) = metadata_chain
                .try_get_ref(&odf::BlockRef::Head)
                .await
                .int_err()?
            else {
                return Ok(Some(FlowPreconditionsNotMet::new(
                    "Dataset does not contain any blocks",
                )));
            };

            if let Some(reset_configuration) = reset_configuration {
                if let Some(new_head_hash) = &reset_configuration.new_head_hash() {
                    if !metadata_chain
                        .contains_block(new_head_hash)
                        .await
                        .int_err()?
                    {
                        return Ok(Some(FlowPreconditionsNotMet::new(
                            "New head hash not found",
                        )));
                    }

                    if **new_head_hash == current_head_hash {
                        return Ok(Some(FlowPreconditionsNotMet::new(
                            "Provided head hash is already a head block",
                        )));
                    }
                }

                // The flow keeps the expected old head until it runs, so a stale one would
                // only surface as a failed task
                if let Some(old_head_hash) = &reset_configuration.old_head_hash
                    && **old_head_hash != current_head_hash
                {
                    return Ok(Some(FlowPreconditionsNotMet::new(
                        "Expected old head hash is not the current head",
                    )));
                }
            }
        }
    }
    Ok(None)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checks that the caller may read every input that a replay of the dataset's
/// transforms reads, those of transforms replaced since included. It names
/// inputs by reference: the caller may not know what an unreadable one is
/// called
pub(crate) async fn ensure_transforms_can_be_replayed(
    ctx: &Context<'_>,
    dataset_request_state: &DatasetRequestState,
) -> Result<Option<FlowPreconditionsNotMet>> {
    let target = dataset_request_state.resolved_dataset(ctx).await?;
    if target.get_kind() != odf::DatasetKind::Derivative {
        return Ok(None);
    }

    let (transform_planner, transform_inputs_access_checker, principal) = from_catalog_n!(
        ctx,
        dyn TransformPlanner,
        dyn TransformInputsAccessChecker,
        Principal
    );

    use VerifyTransformPlanError as E;
    let replayed_inputs = match transform_planner
        .get_verification_inputs(target.clone(), (None, None))
        .await
    {
        Ok(replayed_inputs) => replayed_inputs,
        Err(E::InputNotFound(e)) => {
            let error = InaccessibleTransformInputsError::from_refs([e.dataset_ref]);
            return Ok(Some(FlowPreconditionsNotMet::new(error.to_string())));
        }
        Err(
            e @ (E::RefNotFound(_)
            | E::BlockNotFound(_)
            | E::BlockVersion(_)
            | E::BlockMalformed(_)
            | E::InvalidInterval(_)
            | E::InputsChanged(_)
            | E::InputNotPulled(_)
            | E::InvalidInputInterval(_)
            | E::Access(_)
            | E::Internal(_)),
        ) => return Err(e.int_err().into()),
    };

    match transform_inputs_access_checker
        .check_replayed_inputs(&principal, target.get_handle(), &replayed_inputs)
        .await
    {
        Ok(()) => Ok(None),
        Err(CheckTransformInputsError::InaccessibleInputs(e)) => {
            Ok(Some(FlowPreconditionsNotMet::new(e.to_string())))
        }
        Err(CheckTransformInputsError::Internal(e)) => Err(e.into()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The rule of a push flow, its destination's credentials resolved to handles.
/// The caller must be allowed to use each set, which is looked up in the
/// account of the dataset's owner, and only network addresses are allowed: the
/// flow runs for its owner, whoever starts it. Only an administrator may push
/// to an address that is not public
pub(crate) async fn resolve_push_rule(
    ctx: &Context<'_>,
    dataset_request_state: &DatasetRequestState,
    push_config_input: FlowConfigPushInput,
) -> Result<std::result::Result<afs::FlowConfigRulePush, FlowPreconditionsNotMet>> {
    use ResolveSyncEndpointError as E;

    let destination = match push_config_input.destination.into_odf() {
        Ok(destination) => destination,
        Err(e) => return Ok(Err(FlowPreconditionsNotMet::new(e))),
    };
    if let Err(e) = SyncToTaskKind::check_destination_length(&destination.url) {
        return Ok(Err(FlowPreconditionsNotMet::new(e.to_string())));
    }

    let (sync_endpoint_resolver, dataset_entry_service, rebac_service, principal) = from_catalog_n!(
        ctx,
        dyn SyncEndpointResolver,
        dyn DatasetEntryService,
        dyn RebacService,
        Principal
    );
    let started_by_administrator = rebac_service
        .is_principal_admin(&principal)
        .await
        .int_err()?;
    let principal = principal.handle().int_err()?;
    let owner_id = dataset_entry_service
        .get_entry(dataset_request_state.dataset_id())
        .await
        .int_err()?
        .owner_id;

    match sync_endpoint_resolver
        .resolve(
            &principal,
            destination,
            &owner_id,
            SyncEndpointRights::of_push_flow(started_by_administrator),
            SyncDirection::Push,
        )
        .await
    {
        Ok(destination) => Ok(Ok(afs::FlowConfigRulePush {
            destination,
            force: push_config_input.force,
            create_if_not_exists: push_config_input.create_if_not_exists,
            started_by_administrator,
        })),
        Err(e @ (E::InvalidCredentialRef(_) | E::CredentialNotFound(_) | E::Rejected(_))) => {
            Ok(Err(FlowPreconditionsNotMet::new(e.to_string())))
        }
        Err(E::Internal(e)) => Err(e.into()),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Dataset does not satisfy the preconditions of the flow
#[derive(SimpleObject, Debug)]
#[graphql(complex)]
pub struct FlowPreconditionsNotMet {
    /// Description of the unmet precondition
    pub preconditions: String,
}

impl FlowPreconditionsNotMet {
    pub(crate) fn new(preconditions: impl Into<String>) -> Self {
        Self {
            preconditions: preconditions.into(),
        }
    }

    fn text(&self) -> String {
        format!("Flow didn't meet preconditions: '{}'", self.preconditions)
    }
}

#[ComplexObject]
impl FlowPreconditionsNotMet {
    /// Human-readable error message
    pub async fn message(&self) -> String {
        self.text()
    }
}

impl From<FlowPreconditionsNotMet> for GqlError {
    fn from(e: FlowPreconditionsNotMet) -> Self {
        GqlError::gql(e.text())
    }
}

/// Flow type is not applicable to this kind of dataset
#[derive(SimpleObject, Debug)]
#[graphql(complex)]
pub(crate) struct FlowIncompatibleDatasetKind {
    /// Dataset kind the flow type requires
    pub expected_dataset_kind: DatasetKind,
    /// Kind of the target dataset
    pub actual_dataset_kind: DatasetKind,
}

#[ComplexObject]
impl FlowIncompatibleDatasetKind {
    /// Human-readable error message
    pub(crate) async fn message(&self) -> String {
        let expected: &str = odf::DatasetKind::from(self.expected_dataset_kind).into();
        let actual: &str = odf::DatasetKind::from(self.actual_dataset_kind).into();
        format!("Expected a {expected} dataset, but a {actual} dataset was provided")
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

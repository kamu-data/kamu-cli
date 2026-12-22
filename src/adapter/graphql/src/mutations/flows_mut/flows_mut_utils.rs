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
use kamu_configuration::{ConfigValueResolver, ResolveValueHandleError};
use kamu_core::{MetadataQueryService, TransformPlanner, VerifyTransformPlanError};
use kamu_datasets::{
    CheckTransformInputsError,
    DatasetEntryService,
    DatasetOperation,
    DatasetOperationGuard,
    DatasetOperationRequest,
    DatasetPermissionError,
    InaccessibleTransformInput,
    InaccessibleTransformInputsError,
    ResolvedDataset,
    TransformInputsAccessChecker,
};
use kamu_flow_system as fs;
use kamu_task_system::{SyncDirection, SyncEndpointRules, TaskResourceSpec, resolve_sync_auth};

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
                        // Flow mutations are reached with `Maintain` on the dataset only
                        Err(E::Target(e)) => return Err(e.int_err().into()),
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
        // see `ensure_transforms_can_be_replayed` and `resolve_push_destination`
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
    use DatasetPermissionError as E;

    let target = dataset_request_state.resolved_dataset(ctx).await?;
    if target.get_kind() != odf::DatasetKind::Derivative {
        return Ok(None);
    }

    let (transform_planner, dataset_operation_guard, principal) = from_catalog_n!(
        ctx,
        dyn TransformPlanner,
        dyn DatasetOperationGuard,
        Principal
    );

    let replayed_inputs = match transform_planner
        .get_verification_inputs(target.clone(), (None, None))
        .await
    {
        Ok(replayed_inputs) => replayed_inputs,
        Err(VerifyTransformPlanError::InputNotFound(e)) => {
            return Ok(Some(inaccessible_replayed_inputs(vec![e.dataset_ref])));
        }
        Err(e) => return Err(e.int_err().into()),
    };

    // One request per input, so that every failure is known
    let requests = replayed_inputs
        .iter()
        .map(|input| {
            DatasetOperationRequest::new(
                target.get_handle().clone(),
                DatasetOperation::Verify {
                    replayed_inputs: vec![input.clone()],
                },
            )
        })
        .collect::<Vec<_>>();
    let verdicts = dataset_operation_guard
        .check_operations(&principal, &requests)
        .await?;

    let mut inaccessible_inputs = Vec::new();
    for (input, verdict) in replayed_inputs.iter().zip(verdicts) {
        match verdict {
            Ok(()) => {}
            Err(E::NotFound(_) | E::Access(_)) => {
                inaccessible_inputs.push(input.id.as_local_ref());
            }
            Err(E::Internal(e)) => return Err(e.into()),
        }
    }
    Ok(
        (!inaccessible_inputs.is_empty())
            .then(|| inaccessible_replayed_inputs(inaccessible_inputs)),
    )
}

fn inaccessible_replayed_inputs(inputs: Vec<odf::DatasetRef>) -> FlowPreconditionsNotMet {
    let error = InaccessibleTransformInputsError {
        inputs: inputs
            .into_iter()
            .map(|dataset_ref| InaccessibleTransformInput {
                name: dataset_ref.to_string(),
                dataset_ref,
            })
            .collect(),
    };
    FlowPreconditionsNotMet::new(error.to_string())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The destination of a push, with its credentials resolved to handles. The
/// caller must be allowed to use each set, which is looked up in the account of
/// the dataset's owner, and only network addresses are allowed: the flow runs
/// for its owner, whoever starts it
pub(crate) async fn resolve_push_destination(
    ctx: &Context<'_>,
    dataset_request_state: &DatasetRequestState,
    destination: SyncEndpointInput,
) -> Result<std::result::Result<odf::metadata::tasks::SyncEndpoint, FlowPreconditionsNotMet>> {
    let destination = match destination.into_odf() {
        Ok(destination) => destination,
        Err(e) => return Ok(Err(FlowPreconditionsNotMet::new(e))),
    };
    let maybe_auth = match destination.auth {
        Some(auth) => match resolve_push_auth(ctx, dataset_request_state, auth).await? {
            Ok(auth) => Some(auth),
            Err(e) => return Ok(Err(e)),
        },
        None => None,
    };
    if let Err(e) = SyncEndpointRules::check(
        &destination.url,
        maybe_auth.as_ref(),
        false,
        SyncDirection::Push,
    ) {
        return Ok(Err(FlowPreconditionsNotMet::new(e.to_string())));
    }
    if let Err(e) = TaskResourceSpec::check_push_destination_length(&destination.url) {
        return Ok(Err(FlowPreconditionsNotMet::new(e.to_string())));
    }

    Ok(Ok(odf::metadata::tasks::SyncEndpoint {
        url: destination.url,
        auth: maybe_auth,
    }))
}

/// The credentials of a push, each value resolved to a handle for the caller,
/// in the account of the dataset's owner
async fn resolve_push_auth(
    ctx: &Context<'_>,
    dataset_request_state: &DatasetRequestState,
    auth: odf::metadata::tasks::SyncAuthInput,
) -> Result<std::result::Result<odf::metadata::tasks::SyncAuth, FlowPreconditionsNotMet>> {
    let (config_value_resolver, dataset_entry_service, principal) = from_catalog_n!(
        ctx,
        dyn ConfigValueResolver,
        dyn DatasetEntryService,
        Principal
    );
    let principal = principal.handle().int_err()?;
    let owner_id = dataset_entry_service
        .get_entry(dataset_request_state.dataset_id())
        .await
        .int_err()?
        .owner_id;

    let (config_value_resolver, principal, owner_id) =
        (config_value_resolver.as_ref(), &principal, &owner_id);
    let resolved = resolve_sync_auth(auth, |value_ref| async move {
        config_value_resolver
            .resolve_value_handle(principal, &value_ref, owner_id)
            .await
    })
    .await;
    match resolved {
        Ok(auth) => Ok(Ok(auth)),
        Err(ResolveValueHandleError::InvalidRef(e)) => {
            Ok(Err(FlowPreconditionsNotMet::new(e.to_string())))
        }
        Err(ResolveValueHandleError::NotFound(e)) => {
            Ok(Err(FlowPreconditionsNotMet::new(e.to_string())))
        }
        Err(ResolveValueHandleError::Internal(e)) => Err(e.into()),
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
    pub fn new(preconditions: impl Into<String>) -> Self {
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

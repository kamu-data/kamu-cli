// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_adapter_flow_dataset::FlowScopeDataset;
use kamu_flow_system::{FlowBinding, FlowTriggerRule, FlowTriggerService, FlowTriggerStopPolicy};

use super::{
    FlowIncompatibleDatasetKind,
    FlowPreconditionsNotMet,
    FlowTypeIsNotSupported,
    ensure_expected_dataset_kind,
    ensure_flow_preconditions,
};
use crate::prelude::*;
use crate::queries::DatasetRequestState;
use crate::{LoggedInGuard, utils};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct DatasetFlowTriggersMut<'a> {
    dataset_request_state: &'a DatasetRequestState,
}

/// Mutations that manage flow triggers of a dataset
#[common_macros::method_names_consts(const_value_prefix = "Gql::")]
#[Object]
impl<'a> DatasetFlowTriggersMut<'a> {
    #[graphql(skip)]
    pub fn new(dataset_request_state: &'a DatasetRequestState) -> Self {
        Self {
            dataset_request_state,
        }
    }

    /// Creates or replaces the trigger of a flow type
    #[tracing::instrument(level = "info", name = DatasetFlowTriggersMut_set_trigger, skip_all)]
    #[graphql(guard = "LoggedInGuard::new()")]
    pub async fn set_trigger(
        &self,
        ctx: &Context<'_>,
        dataset_flow_type: DatasetFlowType,
        trigger_rule_input: FlowTriggerRuleInput,
        trigger_stop_policy_input: FlowTriggerStopPolicyInput,
    ) -> Result<SetFlowTriggerResult> {
        if let Err(err) = trigger_rule_input.check_type_compatible(dataset_flow_type) {
            return Ok(SetFlowTriggerResult::TypeIsNotSupported(err));
        }

        if let Some(e) =
            ensure_expected_dataset_kind(ctx, self.dataset_request_state, dataset_flow_type).await?
        {
            return Ok(SetFlowTriggerResult::IncompatibleDatasetKind(e));
        }

        let trigger_rule: FlowTriggerRule = match trigger_rule_input.try_into() {
            Ok(rule) => rule,
            Err(e) => return Ok(SetFlowTriggerResult::InvalidTriggerInput(e)),
        };

        let triggest_stop_policy: FlowTriggerStopPolicy = match trigger_stop_policy_input.try_into()
        {
            Ok(policy) => policy,
            Err(e) => return Ok(SetFlowTriggerResult::InvalidTriggerStopPolicyInput(e)),
        };

        if let Some(e) =
            ensure_flow_preconditions(ctx, self.dataset_request_state, dataset_flow_type, None)
                .await?
        {
            return Ok(SetFlowTriggerResult::PreconditionsNotMet(e));
        }

        let flow_trigger_service = from_catalog_n!(ctx, dyn FlowTriggerService);

        let flow_binding = FlowBinding::new(
            encode_dataset_flow_type(dataset_flow_type),
            FlowScopeDataset::make_scope(self.dataset_request_state.dataset_id()),
        );

        let res = flow_trigger_service
            .set_trigger(
                utils::system_time_now(ctx),
                flow_binding,
                trigger_rule,
                triggest_stop_policy,
            )
            .await
            .int_err()?;

        Ok(SetFlowTriggerResult::Success(SetFlowTriggerSuccess {
            trigger: res.into(),
        }))
    }

    /// Pauses the trigger of a flow type
    #[tracing::instrument(level = "info", name = DatasetFlowTriggersMut_pause_flow, skip_all)]
    #[graphql(guard = "LoggedInGuard::new()")]
    pub async fn pause_flow(
        &self,
        ctx: &Context<'_>,
        dataset_flow_type: DatasetFlowType,
    ) -> Result<bool> {
        let flow_trigger_service = from_catalog_n!(ctx, dyn FlowTriggerService);

        let flow_binding = FlowBinding::new(
            encode_dataset_flow_type(dataset_flow_type),
            FlowScopeDataset::make_scope(self.dataset_request_state.dataset_id()),
        );

        flow_trigger_service
            .pause_flow_trigger(utils::system_time_now(ctx), &flow_binding)
            .await?;

        Ok(true)
    }

    /// Pauses triggers of all flow types of the dataset
    #[tracing::instrument(level = "info", name = DatasetFlowTriggersMut_pause_flows, skip_all)]
    #[graphql(guard = "LoggedInGuard::new()")]
    pub async fn pause_flows(&self, ctx: &Context<'_>) -> Result<bool> {
        let flow_trigger_service = from_catalog_n!(ctx, dyn FlowTriggerService);

        let flow_scope = FlowScopeDataset::make_scope(self.dataset_request_state.dataset_id());
        flow_trigger_service
            .pause_flow_triggers_for_scopes(utils::system_time_now(ctx), &[flow_scope])
            .await?;

        Ok(true)
    }

    /// Resumes the trigger of a flow type. Fails if the flow no longer meets
    /// the preconditions of setting its trigger
    #[tracing::instrument(level = "info", name = DatasetFlowTriggersMut_resume_flow, skip_all)]
    #[graphql(guard = "LoggedInGuard::new()")]
    pub async fn resume_flow(
        &self,
        ctx: &Context<'_>,
        dataset_flow_type: DatasetFlowType,
    ) -> Result<bool> {
        let flow_trigger_service = from_catalog_n!(ctx, dyn FlowTriggerService);

        let flow_binding = FlowBinding::new(
            encode_dataset_flow_type(dataset_flow_type),
            FlowScopeDataset::make_scope(self.dataset_request_state.dataset_id()),
        );

        // A trigger of a removed scope is hidden from `find_trigger`, yet resuming
        // revives it
        let maybe_trigger = flow_trigger_service.find_trigger(&flow_binding).await?;
        if !maybe_trigger.is_some_and(|trigger| trigger.is_active()) {
            self.ensure_resumable(ctx, [dataset_flow_type]).await?;
        }

        flow_trigger_service
            .resume_flow_trigger(utils::system_time_now(ctx), &flow_binding)
            .await?;

        Ok(true)
    }

    /// Resumes triggers of all flow types of the dataset. Fails, resuming
    /// none, if one of them no longer meets the preconditions of setting it
    #[tracing::instrument(level = "info", name = DatasetFlowTriggersMut_resume_flows, skip_all)]
    #[graphql(guard = "LoggedInGuard::new()")]
    pub async fn resume_flows(&self, ctx: &Context<'_>) -> Result<bool> {
        let flow_trigger_service = from_catalog_n!(ctx, dyn FlowTriggerService);

        let flow_scope = FlowScopeDataset::make_scope(self.dataset_request_state.dataset_id());
        // Resumes only the triggers `find_trigger` sees
        let mut resumed_flow_types = Vec::new();
        for flow_type in unpack_all_dataset_flow_types() {
            let flow_binding = FlowBinding::new(&flow_type, flow_scope.clone());
            if let Some(trigger) = flow_trigger_service.find_trigger(&flow_binding).await?
                && !trigger.is_active()
            {
                resumed_flow_types.push(decode_dataset_flow_type(&flow_type));
            }
        }
        self.ensure_resumable(ctx, resumed_flow_types).await?;

        flow_trigger_service
            .resume_flow_triggers_for_scopes(utils::system_time_now(ctx), &[flow_scope])
            .await?;

        Ok(true)
    }
}

impl DatasetFlowTriggersMut<'_> {
    /// A trigger resumes only while its flow meets the preconditions of setting
    /// it
    async fn ensure_resumable(
        &self,
        ctx: &Context<'_>,
        dataset_flow_types: impl IntoIterator<Item = DatasetFlowType>,
    ) -> Result<()> {
        for dataset_flow_type in dataset_flow_types {
            if let Some(e) =
                ensure_flow_preconditions(ctx, self.dataset_request_state, dataset_flow_type, None)
                    .await?
            {
                return Err(e.into());
            }
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Outcome of setting a flow trigger
#[derive(Interface)]
#[graphql(field(
    name = "message",
    ty = "String",
    desc = "Human-readable outcome message"
))]
pub enum SetFlowTriggerResult {
    Success(SetFlowTriggerSuccess),
    IncompatibleDatasetKind(FlowIncompatibleDatasetKind),
    PreconditionsNotMet(FlowPreconditionsNotMet),
    TypeIsNotSupported(FlowTypeIsNotSupported),
    InvalidTriggerInput(FlowInvalidTriggerInputError),
    InvalidTriggerStopPolicyInput(FlowInvalidTriggerStopPolicyInputError),
}

/// Flow trigger was set
#[derive(SimpleObject)]
#[graphql(complex)]
pub struct SetFlowTriggerSuccess {
    /// Trigger that is now in effect
    pub trigger: FlowTrigger,
}

#[ComplexObject]
impl SetFlowTriggerSuccess {
    /// Human-readable success message
    pub async fn message(&self) -> String {
        "Success".to_string()
    }
}

/// Provided trigger rule is invalid
#[derive(SimpleObject, Debug)]
#[graphql(complex)]
pub struct FlowInvalidTriggerInputError {
    /// Explanation of what is invalid in the rule
    pub reason: String,
}

#[ComplexObject]
impl FlowInvalidTriggerInputError {
    /// Human-readable error message
    pub async fn message(&self) -> String {
        self.reason.clone()
    }
}

/// Provided trigger stop policy is invalid
#[derive(SimpleObject, Debug)]
#[graphql(complex)]
pub struct FlowInvalidTriggerStopPolicyInputError {
    /// Explanation of what is invalid in the stop policy
    pub reason: String,
}

#[ComplexObject]
impl FlowInvalidTriggerStopPolicyInputError {
    /// Human-readable error message
    pub async fn message(&self) -> String {
        self.reason.clone()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

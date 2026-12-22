// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use kamu_adapter_flow_dataset::{FLOW_TYPE_DATASET_PUSH, FlowScopeDataset};
use kamu_adapter_flow_webhook::{FLOW_TYPE_WEBHOOK_DELIVER, FlowScopeSubscription};
use kamu_datasets::DatasetRegistry;
use kamu_flow_system as fs;

use crate::prelude::*;
use crate::queries::{FlowProcessTypeFilterInput, InitiatorFilterInput};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn prepare_flows_filter_by_initiator(
    maybe_input: Option<InitiatorFilterInput>,
) -> Option<fs::InitiatorFilter> {
    match maybe_input {
        Some(initiator_filter) => match initiator_filter {
            InitiatorFilterInput::System(_) => Some(kamu_flow_system::InitiatorFilter::System),
            InitiatorFilterInput::Accounts(account_ids) => {
                Some(kamu_flow_system::InitiatorFilter::Account(
                    account_ids
                        .into_iter()
                        .map(Into::into)
                        .collect::<HashSet<_>>(),
                ))
            }
        },
        None => None,
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn prepare_flows_filter_by_types(
    maybe_input: Option<&FlowProcessTypeFilterInput>,
) -> Option<Vec<String>> {
    match maybe_input {
        Some(FlowProcessTypeFilterInput::Primary(primary_filter)) => Some(
            primary_filter
                .by_flow_types
                .as_ref()
                .filter(|flow_types| !flow_types.is_empty())
                .map(|flow_types| {
                    flow_types
                        .iter()
                        .map(|flow_type| encode_dataset_flow_type(*flow_type).to_string())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_else(unpack_all_dataset_flow_types),
        ),

        Some(FlowProcessTypeFilterInput::Webhooks(_)) => {
            Some(vec![FLOW_TYPE_WEBHOOK_DELIVER.to_string()])
        }

        None => None,
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The flow types of `by_flow_types`, all when `None`, that a caller without
/// `Maintain` sees
pub(crate) fn flow_types_visible_without_maintain(
    by_flow_types: Option<Vec<String>>,
) -> Vec<String> {
    by_flow_types
        .unwrap_or_else(|| {
            let mut flow_types = unpack_all_dataset_flow_types();
            flow_types.push(FLOW_TYPE_WEBHOOK_DELIVER.to_string());
            flow_types
        })
        .into_iter()
        .filter(|flow_type| is_flow_type_visible_without_maintain(flow_type))
        .collect()
}

/// Whether a caller without `Maintain` may see the flow, as
/// [`flow_types_visible_without_maintain`] decides
pub(crate) fn is_flow_visible_without_maintain(flow_state: &fs::FlowState) -> bool {
    is_flow_type_visible_without_maintain(&flow_state.flow_binding.flow_type)
}

/// Whether a caller without `Maintain` may see flows of this type: a push flow
/// shows where the dataset is pushed
fn is_flow_type_visible_without_maintain(flow_type: &str) -> bool {
    flow_type != FLOW_TYPE_DATASET_PUSH
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn prepare_flows_scope_query(
    maybe_input: Option<&FlowProcessTypeFilterInput>,
    dataset_id_refs: &[&odf::metadata::datasets::DatasetDid],
) -> fs::FlowScopeQuery {
    match maybe_input {
        Some(FlowProcessTypeFilterInput::Webhooks(webhooks_filter)) => {
            // Particular subscriptions listed?
            if let Some(subscription_ids) = &webhooks_filter.subscription_ids
                && !subscription_ids.is_empty()
            {
                // Convert to domain-level webhook subscription IDs
                let subscription_ids = subscription_ids
                    .iter()
                    .copied()
                    .map(Into::into)
                    .collect::<Vec<_>>();

                // We want a flow scope query for these subscriptions
                // Note: we don't have to use "dataset_id_refs",
                // it would be a redundant condition at the database level
                FlowScopeSubscription::query_for_multiple_subscriptions(&subscription_ids)
            } else {
                // No particular channels listed, use all subscriptions
                // that belong to the datasets
                FlowScopeSubscription::query_for_subscriptions_of_multiple_datasets(dataset_id_refs)
            }
        }
        Some(FlowProcessTypeFilterInput::Primary(_)) => {
            // Primary flows only, use specific "type" field
            FlowScopeDataset::query_for_multiple_datasets_only(dataset_id_refs)
        }
        None => FlowScopeDataset::query_for_multiple_datasets(dataset_id_refs), /* we'll use default query */
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) async fn build_dataset_id_handle_mapping_from_processes_listing(
    ctx: &Context<'_>,
    matched_processes_listing: &fs::FlowProcessStateListing,
) -> Result<HashMap<odf::metadata::datasets::DatasetDid, odf::DatasetHandle>> {
    if matched_processes_listing.processes.is_empty() {
        return Ok(HashMap::new());
    }

    let dataset_registry = from_catalog_n!(ctx, dyn DatasetRegistry);

    let unique_dataset_ids = matched_processes_listing
        .processes
        .iter()
        .filter_map(|proc| FlowScopeDataset::maybe_dataset_id_in_scope(&proc.flow_binding().scope))
        .map(Cow::Owned)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();

    if unique_dataset_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let dataset_handles_resolution = dataset_registry
        .resolve_multiple_dataset_handles_by_ids(&unique_dataset_ids)
        .await
        .int_err()?;

    if !dataset_handles_resolution.unresolved_datasets.is_empty() {
        unreachable!("Inconsistent state: all datasets with flows must exist");
    }

    Ok(dataset_handles_resolution
        .resolved_handles
        .into_iter()
        .map(|hdl| (hdl.did.clone(), hdl))
        .collect::<HashMap<_, _>>())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) async fn build_webhook_id_subscription_mapping_from_processes_listing(
    ctx: &Context<'_>,
    matched_processes_listing: &fs::FlowProcessStateListing,
) -> Result<HashMap<kamu_webhooks::WebhookSubscriptionID, kamu_webhooks::WebhookSubscription>> {
    if matched_processes_listing.processes.is_empty() {
        return Ok(HashMap::new());
    }

    // Collect unique subscription ids from the processes
    let unique_subscription_ids = matched_processes_listing
        .processes
        .iter()
        .filter_map(|proc| {
            FlowScopeSubscription::maybe_subscription_id_in_scope(&proc.flow_binding().scope)
        })
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();

    let subscriptions_by_id =
        load_webhook_subscriptions_by_ids(ctx, &unique_subscription_ids).await?;

    if let Some(missing_subscription_id) = unique_subscription_ids
        .iter()
        .find(|id| !subscriptions_by_id.contains_key(id))
    {
        return Err(GqlError::Internal(InternalError::new(format!(
            "Webhook subscription not found: {missing_subscription_id}",
        ))));
    }

    Ok(subscriptions_by_id)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Loads webhook subscriptions in bulk, including removed ones; missing ones
/// are left out of the result
pub(crate) async fn load_webhook_subscriptions_by_ids(
    ctx: &Context<'_>,
    subscription_ids: &[kamu_webhooks::WebhookSubscriptionID],
) -> Result<
    HashMap<kamu_webhooks::WebhookSubscriptionID, kamu_webhooks::WebhookSubscription>,
    InternalError,
> {
    if subscription_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let webhook_subscription_event_store =
        from_catalog_n!(ctx, dyn kamu_webhooks::WebhookSubscriptionEventStore);

    let mut subscriptions_by_id = HashMap::with_capacity(subscription_ids.len());
    for load_result in kamu_webhooks::WebhookSubscription::try_load_multi(
        subscription_ids,
        webhook_subscription_event_store.as_ref(),
    )
    .await
    {
        match load_result {
            Ok(subscription) => {
                subscriptions_by_id.insert(subscription.id(), subscription);
            }
            Err(kamu_webhooks::LoadError::NotFound(_)) => {}
            Err(
                e @ (kamu_webhooks::LoadError::ProjectionError(_)
                | kamu_webhooks::LoadError::Internal(_)),
            ) => return Err(e.int_err()),
        }
    }

    Ok(subscriptions_by_id)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use database_common::PaginationOpts;
use event_sourcing::EventStore;

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait FlowEventStore: EventStore<FlowState> {
    /// Generates new unique flow identifier
    async fn new_flow_id(&self) -> Result<FlowID, InternalError>;

    /// The permanent resource ID of a flow, which is not stored as a resource.
    /// Assigned when the flow is first saved
    async fn find_resource_id_of_flow(
        &self,
        flow_id: FlowID,
    ) -> Result<Option<odf::ResourceID>, InternalError>;

    /// The flow with the given resource ID
    async fn find_flow_by_resource_id(
        &self,
        resource_id: &odf::ResourceID,
    ) -> Result<Option<FlowID>, InternalError>;

    /// Attempts to access the pending (unfinished) flow ID for the given
    /// binding
    async fn try_get_pending_flow(
        &self,
        flow_binding: &FlowBinding,
    ) -> Result<Option<FlowID>, InternalError>;

    /// Attempts to access all the pending flow IDs for the given scope
    async fn try_get_all_scope_pending_flows(
        &self,
        flow_scope: &FlowScope,
    ) -> Result<Vec<FlowID>, InternalError>;

    /// Returns nearest time when one or more flows are scheduled for activation
    async fn nearest_flow_activation_moment(&self) -> Result<Option<DateTime<Utc>>, InternalError>;

    /// Up to `limit` due flows with their moments, by moment then ID, paged
    /// from right after `after`
    async fn get_flows_due_for_activation(
        &self,
        up_to: DateTime<Utc>,
        after: Option<DueFlowActivation>,
        limit: usize,
    ) -> Result<Vec<DueFlowActivation>, InternalError>;

    /// Returns IDs of the flows where scope matches the pattern,
    /// in reverse chronological order based on creation time.
    /// Applies filters/pagination, if specified
    fn get_all_flow_ids_matching_scope_query(
        &self,
        flow_scope_query: FlowScopeQuery,
        filters: &FlowFilters,
        order: &FlowOrder,
        pagination: PaginationOpts,
    ) -> FlowIDStream<'_>;

    /// Returns number of flows associated matching filters, if specified
    async fn get_count_flows_matching_scope_query(
        &self,
        flow_scope_query: &FlowScopeQuery,
        filters: &FlowFilters,
    ) -> Result<usize, InternalError>;

    /// Returns IDs of the flow initiators, where flow scope matches the pattern
    fn list_scoped_flow_initiators(&self, scope_query: FlowScopeQuery) -> InitiatorIDStream<'_>;

    /// Returns distinct scopes of the flows, where scope matches the pattern
    async fn list_flow_scopes_matching_scope_query(
        &self,
        flow_scope_query: FlowScopeQuery,
    ) -> Result<Vec<FlowScope>, InternalError>;

    /// Returns IDs of the flows of any type matching the given filters in
    /// reverse chronological order based on creation time
    fn get_all_flow_ids(
        &self,
        filters: &FlowFilters,
        order: &FlowOrder,
        pagination: PaginationOpts,
    ) -> FlowIDStream<'_>;

    /// Returns number of all flows, matching filters
    async fn get_count_all_flows(&self, filters: &FlowFilters) -> Result<usize, InternalError>;

    /// Returns stream of flow states for the given flow IDs
    fn get_stream(&self, flow_ids: Vec<FlowID>) -> FlowStateStream<'_>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A flow due for activation, and the moment it was scheduled for
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct DueFlowActivation {
    pub flow_id: FlowID,
    pub activation_time: DateTime<Utc>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Debug, Clone)]
pub struct FlowFilters {
    pub by_flow_types: Option<Vec<String>>,
    pub by_flow_statuses: Option<Vec<FlowStatus>>,
    pub by_initiator: Option<InitiatorFilter>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowOrder {
    pub rules: Vec<FlowOrderRule>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowOrderRule {
    pub field: FlowOrderField,
    pub direction: FlowOrderDirection,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FlowOrderField {
    Status,
    LastEventTime,
    ScheduledForActivationAt,
    FlowId,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum FlowOrderDirection {
    Asc,
    Desc,
}

impl FlowOrder {
    pub fn queued() -> Self {
        Self {
            rules: vec![
                FlowOrderRule {
                    field: FlowOrderField::Status,
                    direction: FlowOrderDirection::Asc,
                },
                FlowOrderRule {
                    field: FlowOrderField::LastEventTime,
                    direction: FlowOrderDirection::Desc,
                },
                FlowOrderRule {
                    field: FlowOrderField::FlowId,
                    direction: FlowOrderDirection::Desc,
                },
            ],
        }
    }

    pub fn scheduled_activation() -> Self {
        Self {
            rules: vec![
                FlowOrderRule {
                    field: FlowOrderField::ScheduledForActivationAt,
                    direction: FlowOrderDirection::Asc,
                },
                FlowOrderRule {
                    field: FlowOrderField::FlowId,
                    direction: FlowOrderDirection::Asc,
                },
            ],
        }
    }

    pub fn creation_time_desc() -> Self {
        Self {
            rules: vec![FlowOrderRule {
                field: FlowOrderField::FlowId,
                direction: FlowOrderDirection::Desc,
            }],
        }
    }
}

impl Default for FlowOrder {
    fn default() -> Self {
        Self::queued()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub enum InitiatorFilter {
    System,
    Account(HashSet<odf::AccountID>),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Bound;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::PaginationOpts;
use dill::*;
use kamu_flow_system::*;
use kamu_wakeup_listener_inmem::InMemoryWakeupHub;
use uuid::Uuid;

use crate::flow_event_data_helper::FlowEventDataHelper;
use crate::{FLOW_ACTIVATION_SCHEDULED_CHANNEL, InMemoryFlowSystemEventBridge};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct InMemoryFlowEventStore {
    inner: InMemoryEventStore<FlowState, State>,
    flow_system_event_store: Arc<InMemoryFlowSystemEventBridge>,
    wakeup_hub: Arc<InMemoryWakeupHub>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
struct State {
    events: Vec<FlowEvent>,
    last_flow_id: Option<FlowID>,
    all_flows_by_scope: HashMap<FlowScope, Vec<FlowID>>,
    all_flows: Vec<FlowID>,
    flow_search_index: HashMap<FlowID, FlowIndexEntry>,
    flow_binding_by_flow_id: HashMap<FlowID, FlowBinding>,
    resource_id_by_flow_id: HashMap<FlowID, odf::ResourceID>,
    flow_id_by_resource_id: HashMap<odf::ResourceID, FlowID>,
    flows_by_scheduled_for_activation_time: BTreeMap<DateTime<Utc>, BTreeSet<FlowID>>,
    scheduled_for_activation_time_by_flow_id: HashMap<FlowID, DateTime<Utc>>,
}

impl State {
    fn next_flow_id(&mut self) -> FlowID {
        let next_flow_id = if let Some(last_flow_id) = self.last_flow_id {
            let id: u64 = last_flow_id.into();
            FlowID::new(id + 1)
        } else {
            FlowID::new(0)
        };
        self.last_flow_id = Some(next_flow_id);
        next_flow_id
    }

    fn matches_flow(&self, flow_id: FlowID, filters: &FlowFilters) -> bool {
        if let Some(index_entry) = self.flow_search_index.get(&flow_id) {
            index_entry.matches_flow_filters(filters)
        } else {
            false
        }
    }
}

impl EventStoreState<FlowState> for State {
    fn events_count(&self) -> usize {
        self.events.len()
    }

    fn get_events(&self) -> &[FlowEvent] {
        &self.events
    }

    fn add_event(&mut self, event: FlowEvent) {
        self.events.push(event);
    }
}

struct FlowIndexEntry {
    pub flow_binding: FlowBinding,
    pub flow_status: FlowStatus,
    pub initiator: Option<odf::AccountID>,
}

impl FlowIndexEntry {
    pub fn matches_flow_filters(&self, filters: &FlowFilters) -> bool {
        self.flow_type_matches(filters.by_flow_types.as_deref())
            && self.flow_statuses_matches(filters.by_flow_statuses.as_ref())
            && self.initiator_matches(filters.by_initiator.as_ref())
    }

    fn flow_type_matches(&self, maybe_flow_type_filter: Option<&[String]>) -> bool {
        match maybe_flow_type_filter {
            None => true,
            Some(flow_types) => flow_types.contains(&self.flow_binding.flow_type),
        }
    }

    fn flow_statuses_matches(&self, maybe_flow_status_filter: Option<&Vec<FlowStatus>>) -> bool {
        match maybe_flow_status_filter {
            None => true,
            Some(flow_status) => flow_status.contains(&self.flow_status),
        }
    }

    fn initiator_matches(&self, maybe_initiator_filter: Option<&InitiatorFilter>) -> bool {
        match maybe_initiator_filter {
            None => true,
            Some(InitiatorFilter::System) => self.initiator.is_none(),
            Some(InitiatorFilter::Account(filter_initiator)) => {
                if let Some(initiator) = &self.initiator {
                    filter_initiator.contains(initiator)
                } else {
                    false
                }
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
#[interface(dyn FlowEventStore)]
#[scope(Singleton)]
impl InMemoryFlowEventStore {
    pub fn new(
        flow_system_event_store: Arc<InMemoryFlowSystemEventBridge>,
        wakeup_hub: Arc<InMemoryWakeupHub>,
    ) -> Self {
        Self {
            inner: InMemoryEventStore::new(),
            flow_system_event_store,
            wakeup_hub,
        }
    }

    /// Whether the event sets a new activation time for the flow
    fn schedules_activation(event: &FlowEvent) -> bool {
        match event {
            FlowEvent::ScheduledForActivation(_) => true,
            FlowEvent::TaskFinished(e) => e.next_attempt_at.is_some(),
            FlowEvent::Initiated(_)
            | FlowEvent::StartConditionUpdated(_)
            | FlowEvent::ConfigSnapshotModified(_)
            | FlowEvent::RetryPolicyModified(_)
            | FlowEvent::ActivationCauseAdded(_)
            | FlowEvent::TaskScheduled(_)
            | FlowEvent::TaskRunning(_)
            | FlowEvent::Completed(_)
            | FlowEvent::Aborted(_) => false,
        }
    }

    fn update_index(state: &mut State, event: &FlowEvent) {
        if let FlowEvent::Initiated(e) = &event {
            state
                .flow_binding_by_flow_id
                .insert(e.flow_id, e.flow_binding.clone());

            let resource_id = odf::ResourceID::new(Uuid::new_v4());
            state.resource_id_by_flow_id.insert(e.flow_id, resource_id);
            state.flow_id_by_resource_id.insert(resource_id, e.flow_id);

            state
                .all_flows_by_scope
                .entry(e.flow_binding.scope.clone())
                .or_default()
                .push(e.flow_id);

            state.flow_search_index.insert(
                event.flow_id(),
                FlowIndexEntry {
                    flow_binding: e.flow_binding.clone(),
                    flow_status: FlowStatus::Waiting,
                    initiator: e.activation_cause.initiator_account_id().cloned(),
                },
            );

            state.all_flows.push(event.flow_id());
        }
        /* Existing flow must have been indexed, update status */
        else if let Some(new_status) = event.new_status() {
            state
                .flow_search_index
                .get_mut(&event.flow_id())
                .expect("Previously unseen flow ID")
                .flow_status = new_status;
        }

        // Manage scheduled time changes: insertions and removals
        match event {
            FlowEvent::ScheduledForActivation(e) => {
                // Remove any possible previous enqueuing
                Self::remove_flow_scheduling_record(state, e.flow_id);
                // make new record
                Self::insert_flow_scheduling_record(
                    state,
                    e.flow_id,
                    e.scheduled_for_activation_at,
                );
            }
            FlowEvent::TaskFinished(e) => {
                // Will there be a retry?
                if let Some(next_attempt_at) = e.next_attempt_at {
                    // Remove any possible previous enqueuing
                    Self::remove_flow_scheduling_record(state, e.flow_id);
                    // make new record
                    Self::insert_flow_scheduling_record(state, e.flow_id, next_attempt_at);
                } else {
                    // If no next attempt is scheduled, remove the scheduling record
                    Self::remove_flow_scheduling_record(state, e.flow_id);
                }
            }
            FlowEvent::Aborted(_) | FlowEvent::TaskScheduled(_) | FlowEvent::Completed(_) => {
                Self::remove_flow_scheduling_record(state, event.flow_id());
            }
            FlowEvent::Initiated(_)
            | FlowEvent::StartConditionUpdated(_)
            | FlowEvent::ConfigSnapshotModified(_)
            | FlowEvent::RetryPolicyModified(_)
            | FlowEvent::ActivationCauseAdded(_)
            | FlowEvent::TaskRunning(_) => {}
        }
    }

    fn insert_flow_scheduling_record(
        state: &mut State,
        flow_id: FlowID,
        scheduled_for_activation_at: DateTime<Utc>,
    ) {
        // Update direct lookup
        state
            .flows_by_scheduled_for_activation_time
            .entry(scheduled_for_activation_at)
            .and_modify(|flow_ids| {
                flow_ids.insert(flow_id);
            })
            .or_insert_with(|| BTreeSet::from([flow_id]));

        // Update reverse lookup
        state
            .scheduled_for_activation_time_by_flow_id
            .insert(flow_id, scheduled_for_activation_at);
    }

    fn remove_flow_scheduling_record(state: &mut State, flow_id: FlowID) {
        if let Some(scheduled_for_activation_at) = state
            .scheduled_for_activation_time_by_flow_id
            .remove(&flow_id)
        {
            let flow_ids = state
                .flows_by_scheduled_for_activation_time
                .get_mut(&scheduled_for_activation_at)
                .unwrap();
            flow_ids.remove(&flow_id);
            if flow_ids.is_empty() {
                state
                    .flows_by_scheduled_for_activation_time
                    .remove(&scheduled_for_activation_at);
            }
        }
    }

    fn latest_event_times(events: &[FlowEvent]) -> HashMap<FlowID, DateTime<Utc>> {
        let mut latest_event_times = HashMap::new();

        for event in events {
            match latest_event_times.entry(event.flow_id()) {
                Entry::Occupied(mut entry) => {
                    if event.event_time() > *entry.get() {
                        entry.insert(event.event_time());
                    }
                }
                Entry::Vacant(entry) => {
                    entry.insert(event.event_time());
                }
            }
        }

        latest_event_times
    }

    fn flow_status_order(status: FlowStatus) -> u8 {
        match status {
            FlowStatus::Waiting => 0,
            FlowStatus::Running => 1,
            FlowStatus::Retrying => 2,
            FlowStatus::Finished => 3,
        }
    }

    fn compare_optional<T: Ord>(
        lhs: Option<T>,
        rhs: Option<T>,
        direction: FlowOrderDirection,
    ) -> Ordering {
        match (lhs, rhs) {
            (Some(lhs), Some(rhs)) => match direction {
                FlowOrderDirection::Asc => lhs.cmp(&rhs),
                FlowOrderDirection::Desc => rhs.cmp(&lhs),
            },
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        }
    }

    fn compare_ordered_flow_ids(
        lhs: FlowID,
        rhs: FlowID,
        lhs_index: &FlowIndexEntry,
        rhs_index: &FlowIndexEntry,
        latest_event_times: &HashMap<FlowID, DateTime<Utc>>,
        state: &State,
        order: &FlowOrder,
    ) -> Ordering {
        for rule in &order.rules {
            let ordering = match rule.field {
                FlowOrderField::Status => {
                    let lhs = Self::flow_status_order(lhs_index.flow_status);
                    let rhs = Self::flow_status_order(rhs_index.flow_status);
                    match rule.direction {
                        FlowOrderDirection::Asc => lhs.cmp(&rhs),
                        FlowOrderDirection::Desc => rhs.cmp(&lhs),
                    }
                }
                FlowOrderField::LastEventTime => Self::compare_optional(
                    latest_event_times.get(&lhs).copied(),
                    latest_event_times.get(&rhs).copied(),
                    rule.direction,
                ),
                FlowOrderField::ScheduledForActivationAt => Self::compare_optional(
                    state
                        .scheduled_for_activation_time_by_flow_id
                        .get(&lhs)
                        .copied(),
                    state
                        .scheduled_for_activation_time_by_flow_id
                        .get(&rhs)
                        .copied(),
                    rule.direction,
                ),
                FlowOrderField::FlowId => match rule.direction {
                    FlowOrderDirection::Asc => lhs.cmp(&rhs),
                    FlowOrderDirection::Desc => rhs.cmp(&lhs),
                },
            };

            if ordering != Ordering::Equal {
                return ordering;
            }
        }

        Ordering::Equal
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl EventStore<FlowState> for InMemoryFlowEventStore {
    async fn total_events_stored(&self) -> Result<usize, InternalError> {
        self.inner.total_events_stored().await
    }

    fn get_all_events(&self, opts: GetEventsOpts) -> EventStream<'_, FlowEvent> {
        self.inner.get_all_events(opts)
    }

    fn get_events(&self, query: &FlowID, opts: GetEventsOpts) -> EventStream<'_, FlowEvent> {
        self.inner.get_events(query, opts)
    }

    fn get_events_multi(&self, queries: &[FlowID]) -> MultiEventStream<'_, FlowID, FlowEvent> {
        self.inner.get_events_multi(queries)
    }

    async fn save_events(
        &self,
        query: &FlowID,
        maybe_prev_stored_event_id: Option<EventID>,
        events: Vec<FlowEvent>,
    ) -> Result<EventID, SaveEventsError> {
        // Skip empty writes
        if events.is_empty() {
            return Err(SaveEventsError::NothingToSave);
        }

        // Prepare data for FlowSystemEventStore - a merged stream
        let merge_event_data =
            FlowEventDataHelper::prepare_merge_event_data(&events, FlowEvent::event_time);

        let schedules_activation = events.iter().any(Self::schedules_activation);

        // Save events to this store
        self.inner
            .save_events(query, maybe_prev_stored_event_id, events.clone())
            .await?;

        // Update in-memory indexes only once the save passed the concurrent
        // modification check, as a rejected save must leave them intact
        {
            let state = self.inner.as_state();
            let mut g = state.lock().unwrap();
            for event in &events {
                Self::update_index(&mut g, event);
            }
        }

        // Save merged events to FlowSystemEventStore
        let global_event_id = self
            .flow_system_event_store
            .save_events(FlowSystemEventSourceType::Flow, &merge_event_data);

        if schedules_activation {
            self.wakeup_hub.signal(FLOW_ACTIVATION_SCHEDULED_CHANNEL);
        }

        // Return the global event ID as the result of this operation,
        // ignore local event ID in the inner store
        Ok(global_event_id)
    }

    async fn save_events_multi(
        &self,
        items: Vec<SaveEventsItem<FlowID, FlowEvent>>,
    ) -> Result<Vec<EventID>, SaveEventsError> {
        if items.is_empty() {
            return Ok(vec![]);
        }

        // Prepare data for FlowSystemEventStore - a merged stream per item
        let merge_event_data_per_item: Vec<_> = items
            .iter()
            .map(|item| {
                FlowEventDataHelper::prepare_merge_event_data(&item.events, FlowEvent::event_time)
            })
            .collect();

        let events: Vec<FlowEvent> = items
            .iter()
            .flat_map(|item| item.events.iter().cloned())
            .collect();
        let schedules_activation = events.iter().any(Self::schedules_activation);

        // Save events to this store, all or nothing
        self.inner.save_events_multi(items).await?;

        // Update in-memory indexes only once the save passed the concurrent
        // modification check, as a rejected save must leave them intact
        {
            let state = self.inner.as_state();
            let mut g = state.lock().unwrap();
            for event in &events {
                Self::update_index(&mut g, event);
            }
        }

        // Save merged events to FlowSystemEventStore, returning global event IDs
        let global_event_ids = merge_event_data_per_item
            .iter()
            .map(|merge_event_data| {
                self.flow_system_event_store
                    .save_events(FlowSystemEventSourceType::Flow, merge_event_data)
            })
            .collect();

        if schedules_activation {
            self.wakeup_hub.signal(FLOW_ACTIVATION_SCHEDULED_CHANNEL);
        }

        Ok(global_event_ids)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl FlowEventStore for InMemoryFlowEventStore {
    async fn new_flow_id(&self) -> Result<FlowID, InternalError> {
        Ok(self.inner.as_state().lock().unwrap().next_flow_id())
    }

    async fn find_resource_id_of_flow(
        &self,
        flow_id: FlowID,
    ) -> Result<Option<odf::ResourceID>, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();
        Ok(g.resource_id_by_flow_id.get(&flow_id).copied())
    }

    async fn find_flow_by_resource_id(
        &self,
        resource_id: &odf::ResourceID,
    ) -> Result<Option<FlowID>, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();
        Ok(g.flow_id_by_resource_id.get(resource_id).copied())
    }

    async fn try_get_pending_flow(
        &self,
        flow_binding: &FlowBinding,
    ) -> Result<Option<FlowID>, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();

        let pending_filter = FlowFilters {
            by_flow_types: Some(vec![flow_binding.flow_type.clone()]),
            by_flow_statuses: Some(vec![
                FlowStatus::Waiting,
                FlowStatus::Running,
                FlowStatus::Retrying,
            ]),
            by_initiator: None,
        };

        Ok(g.all_flows_by_scope
            .get(&flow_binding.scope)
            .map(|scope_flow_ids| {
                scope_flow_ids
                    .iter()
                    .rev()
                    .find(|flow_id| g.matches_flow(**flow_id, &pending_filter))
            })
            .unwrap_or_default()
            .copied())
    }

    async fn try_get_all_scope_pending_flows(
        &self,
        flow_scope: &FlowScope,
    ) -> Result<Vec<FlowID>, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();

        let pending_flow_filter = FlowFilters {
            by_flow_types: None,
            by_flow_statuses: Some(vec![
                FlowStatus::Waiting,
                FlowStatus::Retrying,
                FlowStatus::Running,
            ]),
            by_initiator: None,
        };

        Ok(g.all_flows_by_scope
            .get(flow_scope)
            .map(|scope_flow_ids| {
                scope_flow_ids
                    .iter()
                    .rev()
                    .filter(|flow_id| g.matches_flow(**flow_id, &pending_flow_filter))
                    .copied()
                    .collect()
            })
            .unwrap_or_default())
    }

    /// Returns nearest time when one or more flows are scheduled for activation
    async fn nearest_flow_activation_moment(&self) -> Result<Option<DateTime<Utc>>, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();
        Ok(g.flows_by_scheduled_for_activation_time
            .keys()
            .next()
            .copied())
    }

    async fn get_flows_due_for_activation(
        &self,
        up_to: DateTime<Utc>,
        after: Option<DueFlowActivation>,
        limit: usize,
    ) -> Result<Vec<DueFlowActivation>, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();

        let from = match after {
            // A range starting past its end panics
            Some(after) if after.activation_time > up_to => return Ok(Vec::new()),
            Some(after) => Bound::Included(after.activation_time),
            None => Bound::Unbounded,
        };

        Ok(g.flows_by_scheduled_for_activation_time
            .range((from, Bound::Included(up_to)))
            .flat_map(|(activation_time, flow_ids)| {
                flow_ids.iter().map(|flow_id| DueFlowActivation {
                    flow_id: *flow_id,
                    activation_time: *activation_time,
                })
            })
            .filter(|due_flow| {
                after.is_none_or(|after| {
                    (due_flow.activation_time, due_flow.flow_id)
                        > (after.activation_time, after.flow_id)
                })
            })
            .take(limit)
            .collect())
    }

    async fn get_count_flows_matching_scope_query(
        &self,
        flow_scope_query: &FlowScopeQuery,
        filters: &FlowFilters,
    ) -> Result<usize, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();
        Ok(g.all_flows
            .iter()
            .filter(|flow_id| {
                g.matches_flow(**flow_id, filters)
                    && g.flow_binding_by_flow_id
                        .get(flow_id)
                        .is_some_and(|flow_binding| {
                            flow_binding.scope.matches_query(flow_scope_query)
                        })
            })
            .count())
    }

    fn get_all_flow_ids_matching_scope_query(
        &self,
        flow_scope_query: FlowScopeQuery,
        filters: &FlowFilters,
        order: &FlowOrder,
        pagination: PaginationOpts,
    ) -> FlowIDStream<'_> {
        let flow_ids_page: Vec<_> = {
            let state = self.inner.as_state();
            let g = state.lock().unwrap();

            let latest_event_times = Self::latest_event_times(&g.events);

            let mut ordered_flows: Vec<_> = g
                .all_flows
                .iter()
                .copied()
                .filter(|flow_id| {
                    let flow_binding = g.flow_binding_by_flow_id.get(flow_id).unwrap();
                    flow_binding.scope.matches_query(&flow_scope_query)
                        && g.matches_flow(*flow_id, filters)
                })
                .collect();

            ordered_flows.sort_by(|lhs, rhs| {
                Self::compare_ordered_flow_ids(
                    *lhs,
                    *rhs,
                    g.flow_search_index.get(lhs).unwrap(),
                    g.flow_search_index.get(rhs).unwrap(),
                    &latest_event_times,
                    &g,
                    order,
                )
            });

            ordered_flows
                .into_iter()
                .skip(pagination.offset)
                .take(pagination.limit)
                .map(Ok)
                .collect()
        };

        Box::pin(futures::stream::iter(flow_ids_page))
    }

    fn list_scoped_flow_initiators(
        &self,
        flow_scope_query: FlowScopeQuery,
    ) -> InitiatorIDStream<'_> {
        let flow_initiators: Vec<_> = {
            let state = self.inner.as_state();
            let g = state.lock().unwrap();
            let mut unique_initiators = HashSet::new();

            g.all_flows
                .iter()
                .filter_map(|flow_id| {
                    // Check if flow matches the scope query
                    let flow_binding = g.flow_binding_by_flow_id.get(flow_id).unwrap();
                    if !flow_binding.scope.matches_query(&flow_scope_query) {
                        return None;
                    }

                    let search_index_maybe = g.flow_search_index.get(flow_id);
                    if let Some(search_index) = search_index_maybe
                        && let Some(initiator_id) = &search_index.initiator
                    {
                        let is_added = unique_initiators.insert(initiator_id);
                        if is_added {
                            return Some(Ok(initiator_id.clone()));
                        }
                        return None;
                    }
                    None
                })
                .collect()
        };

        Box::pin(futures::stream::iter(flow_initiators))
    }

    fn get_all_flow_ids(
        &self,
        filters: &FlowFilters,
        order: &FlowOrder,
        pagination: PaginationOpts,
    ) -> FlowIDStream<'_> {
        let flow_ids_page: Vec<_> = {
            let state = self.inner.as_state();
            let g = state.lock().unwrap();

            let latest_event_times = Self::latest_event_times(&g.events);

            let mut flow_ids: Vec<_> = g
                .all_flows
                .iter()
                .copied()
                .filter(|flow_id| g.matches_flow(*flow_id, filters))
                .collect();

            flow_ids.sort_by(|lhs, rhs| {
                Self::compare_ordered_flow_ids(
                    *lhs,
                    *rhs,
                    g.flow_search_index.get(lhs).unwrap(),
                    g.flow_search_index.get(rhs).unwrap(),
                    &latest_event_times,
                    &g,
                    order,
                )
            });

            flow_ids
                .into_iter()
                .skip(pagination.offset)
                .take(pagination.limit)
                .map(Ok)
                .collect()
        };
        Box::pin(futures::stream::iter(flow_ids_page))
    }

    async fn get_count_all_flows(&self, filters: &FlowFilters) -> Result<usize, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();
        Ok(g.all_flows
            .iter()
            .filter(|flow_id| g.matches_flow(**flow_id, filters))
            .count())
    }

    fn get_stream(&self, flow_ids: Vec<FlowID>) -> FlowStateStream<'_> {
        Box::pin(async_stream::try_stream! {
            const CHUNK_SIZE: usize = 256;
            for chunk in flow_ids.chunks(CHUNK_SIZE) {
                let flows = Flow::load_multi(
                    chunk,
                    self
                ).await.int_err()?;
                for flow in flows {
                    yield flow.int_err()?.into();
                }
            }
        })
    }

    async fn list_flow_scopes_matching_scope_query(
        &self,
        flow_scope_query: FlowScopeQuery,
    ) -> Result<Vec<FlowScope>, InternalError> {
        let state = self.inner.as_state();
        let g = state.lock().unwrap();

        let flow_scopes = g
            .all_flows
            .iter()
            .map(|flow_id| &g.flow_binding_by_flow_id.get(flow_id).unwrap().scope)
            .filter(|flow_scope| flow_scope.matches_query(&flow_scope_query))
            .cloned()
            .collect::<HashSet<_>>();

        Ok(flow_scopes.into_iter().collect())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::num::NonZeroUsize;

use chrono::{DateTime, Utc};
use database_common::{
    PaginationOpts,
    TransactionRefT,
    sqlite_datetime_text,
    sqlite_generate_placeholders_list,
};
use dill::*;
use futures::TryStreamExt;
use kamu_flow_system::*;
use serde_json::json;
use sqlx::{AssertSqlSafe, Sqlite};
use uuid::Uuid;

use crate::helpers::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const SYSTEM_INITIATOR: &str = "<system>";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component]
#[interface(dyn FlowEventStore)]
pub struct SqliteFlowEventStore {
    transaction: TransactionRefT<Sqlite>,
}

impl SqliteFlowEventStore {
    fn prepare_initiator_filter(by_initiator: &InitiatorFilter) -> Vec<String> {
        match by_initiator {
            InitiatorFilter::System => vec![SYSTEM_INITIATOR.to_string()],
            InitiatorFilter::Account(a) => a.iter().map(ToString::to_string).collect(),
        }
    }

    fn flow_order_clause(order: &FlowOrder) -> String {
        let mut clauses = Vec::with_capacity(order.rules.len());

        for rule in &order.rules {
            match (rule.field, rule.direction) {
                // SQLite stores flow status as text. Lexical descending order already matches
                // the semantic queue order: waiting, running, retrying, finished.
                (FlowOrderField::Status, FlowOrderDirection::Asc) => {
                    clauses.push("flow_status DESC".to_string());
                }
                (FlowOrderField::Status, FlowOrderDirection::Desc) => {
                    clauses.push("flow_status ASC".to_string());
                }
                (FlowOrderField::LastEventTime, FlowOrderDirection::Asc) => {
                    clauses.push("last_event_id ASC".to_string());
                }
                (FlowOrderField::LastEventTime, FlowOrderDirection::Desc) => {
                    clauses.push("last_event_id DESC".to_string());
                }
                (FlowOrderField::ScheduledForActivationAt, FlowOrderDirection::Asc) => clauses
                    .push(
                        "scheduled_for_activation_at IS NULL ASC, scheduled_for_activation_at ASC"
                            .to_string(),
                    ),
                (FlowOrderField::ScheduledForActivationAt, FlowOrderDirection::Desc) => clauses
                    .push(
                        "scheduled_for_activation_at IS NOT NULL DESC, \
                         scheduled_for_activation_at DESC"
                            .to_string(),
                    ),
                (FlowOrderField::FlowId, FlowOrderDirection::Asc) => {
                    clauses.push("flow_id ASC".to_string());
                }
                (FlowOrderField::FlowId, FlowOrderDirection::Desc) => {
                    clauses.push("flow_id DESC".to_string());
                }
            }
        }

        clauses.join(", ")
    }

    async fn register_flow(
        &self,
        tr: &mut database_common::TransactionGuard<'_, Sqlite>,
        e: &FlowEventInitiated,
    ) -> Result<(), InternalError> {
        let connection_mut = tr.connection_mut().await?;

        let initiator = e
            .activation_cause
            .initiator_account_id()
            .map_or_else(|| SYSTEM_INITIATOR.to_string(), ToString::to_string);

        let flow_id: i64 = e.flow_id.try_into().unwrap();
        let resource_id = Uuid::new_v4();

        let scope_json_str = serde_jcs::to_string(&e.flow_binding.scope).int_err()?;

        sqlx::query!(
            r#"
            INSERT INTO flows (flow_id, resource_id, flow_type, scope_data, initiator, flow_status, last_event_id)
                VALUES ($1, $2, $3, $4, $5, 'waiting', NULL)
            "#,
            flow_id,
            resource_id,
            e.flow_binding.flow_type,
            scope_json_str,
            initiator,
        )
        .execute(connection_mut)
        .await
        .int_err()?;

        Ok(())
    }

    async fn update_flow_from_events(
        &self,
        tr: &mut database_common::TransactionGuard<'_, Sqlite>,
        flow_id: FlowID,
        events: &[FlowEvent],
        maybe_prev_stored_event_id: Option<EventID>,
        last_event_id: EventID,
    ) -> Result<(), SaveEventsError> {
        let flow_id: i64 = flow_id.try_into().unwrap();
        let last_event_id: i64 = last_event_id.into();
        let maybe_prev_stored_event_id: Option<i64> = maybe_prev_stored_event_id.map(Into::into);

        // Determine if we have a status change between these events
        let mut maybe_latest_status = None;
        let mut maybe_scheduled_for_activation_at = None;
        let mut reset_scheduled_for_activation_at = false;

        for event in events {
            if let Some(new_status) = event.new_status() {
                maybe_latest_status = Some(new_status);
            }
            match event {
                FlowEvent::ScheduledForActivation(e) => {
                    maybe_scheduled_for_activation_at = Some(e.scheduled_for_activation_at);
                }
                FlowEvent::TaskFinished(e) => {
                    if let Some(next_activation_time) = e.next_attempt_at {
                        maybe_scheduled_for_activation_at = Some(next_activation_time);
                    }
                }
                FlowEvent::Aborted(_) | FlowEvent::TaskScheduled(_) => {
                    maybe_scheduled_for_activation_at = None;
                    reset_scheduled_for_activation_at = true;
                }
                FlowEvent::Initiated(_)
                | FlowEvent::StartConditionUpdated(_)
                | FlowEvent::ConfigSnapshotModified(_)
                | FlowEvent::RetryPolicyModified(_)
                | FlowEvent::ActivationCauseAdded(_)
                | FlowEvent::TaskRunning(_)
                | FlowEvent::Completed(_) => {
                    reset_scheduled_for_activation_at = false;
                }
            }

            if maybe_scheduled_for_activation_at.is_none() && !reset_scheduled_for_activation_at {
                #[derive(Debug, sqlx::FromRow, PartialEq, Eq)]
                pub struct ActivationRow {
                    pub activation_time: Option<DateTime<Utc>>,
                }

                let connection_mut = tr.connection_mut().await?;
                maybe_scheduled_for_activation_at = sqlx::query_as!(
                    ActivationRow,
                    r#"
                    SELECT scheduled_for_activation_at as "activation_time: _"
                        FROM flows WHERE flow_id = $1
                    "#,
                    flow_id
                )
                .map(|result| result.activation_time)
                .fetch_one(connection_mut)
                .await
                .int_err()?;
            }
        }

        let connection_mut = tr.connection_mut().await?;
        let rows = sqlx::query!(
            r#"
            UPDATE flows
                SET flow_status = CASE WHEN $2 IS NOT NULL THEN $2 ELSE flow_status END,
                last_event_id = $3,
                scheduled_for_activation_at = $4
            WHERE flow_id = $1 AND (
                last_event_id IS NULL AND CAST($5 as INT8) IS NULL OR
                last_event_id IS NOT NULL AND CAST($5 as INT8) IS NOT NULL AND last_event_id = $5
            )
            RETURNING flow_id
            "#,
            flow_id,
            maybe_latest_status,
            last_event_id,
            maybe_scheduled_for_activation_at,
            maybe_prev_stored_event_id,
        )
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        // If a previously stored event id does not match the expected,
        // this means we've just detected a concurrent modification (version conflict)
        if rows.len() != 1 {
            return Err(SaveEventsError::concurrent_modification());
        }

        Ok(())
    }

    async fn save_events_impl(
        &self,
        tr: &mut database_common::TransactionGuard<'_, Sqlite>,
        events: &[FlowEvent],
    ) -> Result<EventID, SaveEventsError> {
        let events_json = serde_json::to_string(
            &events
                .iter()
                .map(|event| {
                    let event_flow_id: i64 = event.flow_id().try_into().unwrap();
                    Ok(json!({
                        "flow_id": event_flow_id,
                        "event_time": sqlite_datetime_text(&event.event_time()),
                        "event_type": event.typename(),
                        "event_payload": serde_json::to_value(event).int_err()?.to_string(),
                    }))
                })
                .collect::<Result<Vec<_>, InternalError>>()?,
        )
        .int_err()?;

        let connection_mut = tr.connection_mut().await?;
        sqlx::query!(
            r#"
            INSERT INTO flow_events (flow_id, event_time, event_type, event_payload)
            SELECT value ->> 'flow_id',
                   value ->> 'event_time',
                   value ->> 'event_type',
                   value ->> 'event_payload'
            FROM json_each($1)
            ORDER BY key
            "#,
            events_json,
        )
        .execute(connection_mut)
        .await
        .int_err()?;

        let connection_mut = tr.connection_mut().await?;
        let actual_last_event_id =
            sqlx::query_scalar!("SELECT val FROM flow_event_global_counter WHERE name = 'global'")
                .fetch_one(connection_mut)
                .await
                .int_err()?;

        Ok(EventID::new(actual_last_event_id))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl EventStore<FlowState> for SqliteFlowEventStore {
    fn get_all_events(&self, opts: GetEventsOpts) -> EventStream<'_, FlowEvent> {
        let maybe_from_id = opts.from.map(EventID::into_inner);
        let maybe_to_id = opts.to.map(EventID::into_inner);

        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;
            let connection_mut = tr
                .connection_mut()
                .await?;

            #[derive(Debug, sqlx::FromRow, PartialEq, Eq)]
            pub struct EventModel {
                pub event_id: i64,
                pub event_payload: sqlx::types::JsonValue
            }

            let mut query_stream = sqlx::query_as!(
                EventModel,
                r#"
                SELECT event_id, event_payload as "event_payload: _"
                FROM flow_events
                WHERE
                    (cast($1 as INT8) IS NULL OR event_id > $1) AND
                    (cast($2 as INT8) IS NULL OR event_id <= $2)
                ORDER BY event_id ASC
                "#,
                maybe_from_id,
                maybe_to_id,
            ).try_map(|event_row| {
                let event = serde_json::from_value::<FlowEvent>(event_row.event_payload)
                    .map_err(|e| sqlx::Error::Decode(Box::new(e)))?;

                Ok((EventID::new(event_row.event_id), event))
            })
            .fetch(connection_mut)
            .map_err(|e| GetEventsError::Internal(e.int_err()));

            while let Some((event_id, event)) = query_stream.try_next().await? {
                yield Ok((event_id, event));
            }
        })
    }

    fn get_events(&self, flow_id: &FlowID, opts: GetEventsOpts) -> EventStream<'_, FlowEvent> {
        let flow_id: i64 = (*flow_id).try_into().unwrap();
        let maybe_from_id = opts.from.map(EventID::into_inner);
        let maybe_to_id = opts.to.map(EventID::into_inner);

        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;
            let connection_mut = tr
                .connection_mut()
                .await?;

            #[derive(Debug, sqlx::FromRow, PartialEq, Eq)]
            pub struct EventModel {
                pub event_id: i64,
                pub event_payload: sqlx::types::JsonValue
            }

            let mut query_stream = sqlx::query_as!(
                EventModel,
                r#"
                SELECT event_id, event_payload as "event_payload: _"
                FROM flow_events
                WHERE flow_id = $1
                    AND (cast($2 as INT8) IS NULL OR event_id > $2)
                    AND (cast($3 as INT8) IS NULL OR event_id <= $3)
                ORDER BY event_id
                "#,
                flow_id,
                maybe_from_id,
                maybe_to_id,
            ).try_map(|event_row| {
                let event = serde_json::from_value::<FlowEvent>(event_row.event_payload)
                    .map_err(|e| sqlx::Error::Decode(Box::new(e)))?;

                Ok((EventID::new(event_row.event_id), event))
            })
            .fetch(connection_mut)
            .map_err(|e| GetEventsError::Internal(e.int_err()));

            while let Some((event_id, event)) = query_stream.try_next().await? {
                yield Ok((event_id, event));
            }
        })
    }

    fn get_events_multi(&self, queries: &[FlowID]) -> MultiEventStream<'_, FlowID, FlowEvent> {
        let flow_ids: Vec<i64> = queries.iter().map(|id| (*id).try_into().unwrap()).collect();

        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;
            let connection_mut = tr
                .connection_mut()
                .await?;


            #[derive(Debug, sqlx::FromRow, PartialEq, Eq)]
            struct EventRow {
                pub flow_id: i64,
                pub event_id: i64,
                pub event_payload: serde_json::Value,
            }

            let query_str = format!(
                r#"
                SELECT
                    flow_id,
                    event_id,
                    event_payload
                FROM flow_events
                    WHERE flow_id IN ({})
                    ORDER BY event_id
                "#,
                sqlite_generate_placeholders_list(
                    flow_ids.len(),
                    NonZeroUsize::new(1).unwrap()
                )
            );

            let mut query = sqlx::query_as::<_, EventRow>(AssertSqlSafe(query_str));
            for flow_id in flow_ids {
                query = query.bind(flow_id);
            }

            let mut query_stream = query
                .fetch(connection_mut)
                .map_err(|e| GetEventsError::Internal(e.int_err()));

            while let Some(row) = query_stream.try_next().await? {
                let flow_id = FlowID::new(u64::try_from(row.flow_id).unwrap());
                let event_id = EventID::new(row.event_id);
                let event = serde_json::from_value::<FlowEvent>(row.event_payload)
                    .map_err(|e| GetEventsError::Internal(e.int_err()))?;

                yield Ok((flow_id, event_id, event));
            }
        })
    }

    async fn save_events(
        &self,
        flow_id: &FlowID,
        maybe_prev_stored_event_id: Option<EventID>,
        events: Vec<FlowEvent>,
    ) -> Result<EventID, SaveEventsError> {
        // If there is nothing to save, exit quickly
        if events.is_empty() {
            return Err(SaveEventsError::NothingToSave);
        }

        let mut tr = self.transaction.lock().await;

        // For the newly created flow, make sure it's registered before events
        let first_event = events.first().expect("Non empty event list expected");
        if let FlowEvent::Initiated(e) = first_event {
            assert_eq!(flow_id, &e.flow_id);

            // When creating a flow, there is no way something was already stored
            if maybe_prev_stored_event_id.is_some() {
                return Err(SaveEventsError::concurrent_modification());
            }

            // Make registration
            self.register_flow(&mut tr, e).await?;
        }

        // Save events one by one
        let last_event_id = self.save_events_impl(&mut tr, &events).await?;

        // Update denormalized flow record: latest status and stored event
        self.update_flow_from_events(
            &mut tr,
            *flow_id,
            &events,
            maybe_prev_stored_event_id,
            last_event_id,
        )
        .await?;

        Ok(last_event_id)
    }

    async fn total_events_stored(&self) -> Result<usize, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let result = sqlx::query!(
            r#"
            SELECT COUNT(event_id) AS events_count
                FROM flow_events
            "#,
        )
        .fetch_one(connection_mut)
        .await
        .int_err()?;

        let count = usize::try_from(result.events_count).int_err()?;
        Ok(count)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, sqlx::FromRow, PartialEq, Eq)]
pub struct NewFlow {
    pub flow_id: i64,
}

#[derive(Debug, sqlx::FromRow, PartialEq, Eq)]
pub struct RunStatsRow {
    pub last_event_time: DateTime<Utc>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl FlowEventStore for SqliteFlowEventStore {
    #[tracing::instrument(level = "debug", skip_all)]
    async fn new_flow_id(&self) -> Result<FlowID, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let created_time = Utc::now();

        let result = sqlx::query_as!(
            NewFlow,
            r#"
            INSERT INTO flow_ids(created_time) VALUES($1) RETURNING flow_id as "flow_id: _"
            "#,
            created_time
        )
        .fetch_one(connection_mut)
        .await
        .int_err()?;

        Ok(FlowID::try_from(result.flow_id).unwrap())
    }

    #[tracing::instrument(level = "debug", skip_all, fields(%flow_id))]
    async fn find_resource_id_of_flow(
        &self,
        flow_id: FlowID,
    ) -> Result<Option<odf::ResourceID>, InternalError> {
        let flow_id: i64 = flow_id.try_into().unwrap();

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let maybe_resource_id = sqlx::query_scalar!(
            r#"
            SELECT resource_id AS "resource_id!: Uuid" FROM flows WHERE flow_id = $1
            "#,
            flow_id,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        Ok(maybe_resource_id.map(odf::ResourceID::new))
    }

    #[tracing::instrument(level = "debug", skip_all, fields(%resource_id))]
    async fn find_flow_by_resource_id(
        &self,
        resource_id: &odf::ResourceID,
    ) -> Result<Option<FlowID>, InternalError> {
        let resource_id = resource_id.as_ref();

        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let maybe_flow_id = sqlx::query_scalar!(
            r#"
            SELECT flow_id FROM flows WHERE resource_id = $1
            "#,
            resource_id,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        Ok(maybe_flow_id.map(|flow_id| FlowID::try_from(flow_id).unwrap()))
    }

    #[tracing::instrument(level = "debug", skip_all, fields(?flow_binding))]
    async fn try_get_pending_flow(
        &self,
        flow_binding: &FlowBinding,
    ) -> Result<Option<FlowID>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let flow_type = flow_binding.flow_type.as_str();

        let scope_json_str = serde_jcs::to_string(&flow_binding.scope).int_err()?;

        let maybe_flow_id = sqlx::query!(
            r#"
            SELECT flow_id FROM flows
                WHERE
                    flow_type = $1 AND
                    scope_data = $2 AND
                    flow_status != 'finished'
                ORDER BY flow_id DESC
                LIMIT 1
            "#,
            flow_type,
            scope_json_str,
        )
        .fetch_optional(connection_mut)
        .await
        .int_err()?
        .map(|r| r.flow_id);

        Ok(maybe_flow_id.map(|id| FlowID::try_from(id).unwrap()))
    }

    #[tracing::instrument(level = "debug", skip_all, fields(?flow_scope))]
    async fn try_get_all_scope_pending_flows(
        &self,
        flow_scope: &FlowScope,
    ) -> Result<Vec<FlowID>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let scope_json_str = serde_jcs::to_string(flow_scope).int_err()?;

        let flow_ids = sqlx::query!(
            r#"
            SELECT flow_id FROM flows
                WHERE
                    scope_data = $1 AND
                    flow_status != 'finished'
                ORDER BY flow_id DESC
            "#,
            scope_json_str,
        )
        .map(|row| FlowID::try_from(row.flow_id).unwrap())
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        Ok(flow_ids)
    }

    #[tracing::instrument(level = "debug", skip_all)]
    async fn nearest_flow_activation_moment(&self) -> Result<Option<DateTime<Utc>>, InternalError> {
        let mut tr = self.transaction.lock().await;

        #[derive(Debug, sqlx::FromRow, PartialEq, Eq)]
        pub struct ActivationRow {
            pub activation_time: Option<DateTime<Utc>>,
        }

        let connection_mut = tr.connection_mut().await?;
        let maybe_activation_time = sqlx::query_as!(
            ActivationRow,
            r#"
            SELECT f.scheduled_for_activation_at as "activation_time: _"
                FROM flows f
                WHERE
                    f.scheduled_for_activation_at IS NOT NULL AND
                    (f.flow_status = 'waiting' OR f.flow_status = 'retrying')
                ORDER BY f.scheduled_for_activation_at
                LIMIT 1
            "#,
        )
        .map(|result| {
            result
                .activation_time
                .expect("NULL values filtered by query")
        })
        .fetch_optional(connection_mut)
        .await
        .int_err()?;

        Ok(maybe_activation_time)
    }

    #[tracing::instrument(level = "debug", skip_all)]
    async fn get_flows_due_for_activation(
        &self,
        up_to: DateTime<Utc>,
        after: Option<DueFlowActivation>,
        limit: usize,
    ) -> Result<Vec<DueFlowActivation>, InternalError> {
        let after_activation_time = after.map(|after| after.activation_time);
        let after_flow_id: Option<i64> = after.map(|after| after.flow_id.try_into().unwrap());
        let limit = i64::try_from(limit).unwrap();

        let mut tr = self.transaction.lock().await;

        let connection_mut = tr.connection_mut().await?;
        let due_flows = sqlx::query!(
            r#"
            SELECT
                f.flow_id as flow_id,
                f.scheduled_for_activation_at as "activation_time!: DateTime<Utc>"
                FROM flows f
                WHERE
                    f.scheduled_for_activation_at <= $1 AND
                    (f.flow_status = 'waiting' OR f.flow_status = 'retrying') AND
                    ($2 IS NULL OR (f.scheduled_for_activation_at, f.flow_id) > ($2, $3))
                ORDER BY f.scheduled_for_activation_at, f.flow_id
                LIMIT $4
            "#,
            up_to,
            after_activation_time,
            after_flow_id,
            limit,
        )
        .map(|row| DueFlowActivation {
            flow_id: FlowID::try_from(row.flow_id).unwrap(),
            activation_time: row.activation_time,
        })
        .fetch_all(connection_mut)
        .await
        .int_err()?;

        Ok(due_flows)
    }

    #[tracing::instrument(level = "debug", skip_all, fields(flow_scope_query))]
    fn get_all_flow_ids_matching_scope_query(
        &self,
        flow_scope_query: FlowScopeQuery,
        filters: &FlowFilters,
        order: &FlowOrder,
        pagination: PaginationOpts,
    ) -> FlowIDStream<'_> {
        let maybe_initiators = filters
            .by_initiator
            .as_ref()
            .map(Self::prepare_initiator_filter);

        let maybe_by_flow_types = filters.by_flow_types.clone();
        let maybe_by_flow_statuses = filters.by_flow_statuses.clone();
        let order_clause = Self::flow_order_clause(order);

        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;
            let connection_mut = tr.connection_mut().await?;

            let (scope_clauses, flow_types_parameter_index) =
                generate_scope_query_condition_clauses(&flow_scope_query, 6 /* 5 params + 1 */);
            let scope_values = form_scope_query_condition_values(flow_scope_query.clone());

            let statuses_parameter_index = flow_types_parameter_index
                + if let Some(flow_types) = &maybe_by_flow_types {
                    flow_types.len()
                } else {
                    0
                };
            let initiators_parameter_index = statuses_parameter_index
                + if let Some(flow_statuses) = &maybe_by_flow_statuses {
                    flow_statuses.len()
                } else {
                    0
                };

            let query_str = format!(
                r#"
                SELECT flow_id FROM flows
                WHERE
                    ({scope_clauses})
                    AND ($1 = 0 OR flow_type IN ({}))
                    AND ($2 = 0 OR flow_status IN ({}))
                    AND ($3 = 0 OR initiator IN ({}))
                ORDER BY {order_clause}
                LIMIT $4 OFFSET $5
                "#,
                maybe_by_flow_types.as_ref()
                    .map(|flow_types| sqlite_generate_placeholders_list(
                        flow_types.len(),
                        NonZeroUsize::new(flow_types_parameter_index).unwrap()
                    ))
                    .unwrap_or_default(),
                maybe_by_flow_statuses.as_ref()
                    .map(|flow_statuses| sqlite_generate_placeholders_list(
                        flow_statuses.len(),
                        NonZeroUsize::new(statuses_parameter_index).unwrap()
                    ))
                    .unwrap_or_default(),
                maybe_initiators
                    .as_ref()
                    .map(|initiators| sqlite_generate_placeholders_list(
                        initiators.len(),
                        NonZeroUsize::new(initiators_parameter_index).unwrap()
                    ))
                    .unwrap_or_default(),
            );

            let mut query = sqlx::query_scalar::<_, i64>(AssertSqlSafe(query_str))
                .bind(i32::from(maybe_by_flow_types.is_some()))
                .bind(i32::from(maybe_by_flow_statuses.is_some()))
                .bind(i32::from(maybe_initiators.is_some()))
                .bind(i64::try_from(pagination.limit).unwrap())
                .bind(i64::try_from(pagination.offset).unwrap());

            for value in scope_values {
                query = query.bind(value);
            }

            if let Some(flow_types) = maybe_by_flow_types {
                for flow_type in flow_types {
                    query = query.bind(flow_type);
                }
            }

            if let Some(statuses) = maybe_by_flow_statuses {
                for status in statuses {
                    query = query.bind(status);
                }
            }

            if let Some(initiators) = maybe_initiators {
                for initiator in initiators {
                    query = query.bind(initiator);
                }
            }

            let mut query_stream = query.fetch(connection_mut);
            while let Some(flow_id) = query_stream.try_next().await.int_err()? {
                yield Ok(FlowID::new(u64::try_from(flow_id).unwrap()));
            }
        })
    }

    #[tracing::instrument(level = "debug", skip_all, fields(?flow_scope_query))]
    async fn get_count_flows_matching_scope_query(
        &self,
        flow_scope_query: &FlowScopeQuery,
        filters: &FlowFilters,
    ) -> Result<usize, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let maybe_initiators = filters
            .by_initiator
            .as_ref()
            .map(Self::prepare_initiator_filter);

        let maybe_by_flow_types = filters.by_flow_types.as_deref();
        let maybe_by_flow_statuses = filters.by_flow_statuses.as_deref();

        let (scope_clauses, flow_types_parameter_index) =
            generate_scope_query_condition_clauses(flow_scope_query, 4 /* 3 params + 1 */);

        let statuses_parameter_index = flow_types_parameter_index
            + if let Some(flow_types) = maybe_by_flow_types {
                flow_types.len()
            } else {
                0
            };
        let initiators_parameter_index = statuses_parameter_index
            + if let Some(flow_statuses) = maybe_by_flow_statuses {
                flow_statuses.len()
            } else {
                0
            };

        let query_str = format!(
            r#"
            SELECT COUNT(flow_id) AS flows_count
            FROM flows
            WHERE
                ({scope_clauses})
                AND ($1 = 0 OR flow_type In ({}))
                AND ($2 = 0 OR flow_status IN ({}))
                AND ($3 = 0 OR initiator IN ({}))
            "#,
            maybe_by_flow_types
                .as_ref()
                .map(|flow_types| sqlite_generate_placeholders_list(
                    flow_types.len(),
                    NonZeroUsize::new(flow_types_parameter_index).unwrap()
                ))
                .unwrap_or_default(),
            maybe_by_flow_statuses
                .as_ref()
                .map(|flow_statuses| sqlite_generate_placeholders_list(
                    flow_statuses.len(),
                    NonZeroUsize::new(statuses_parameter_index).unwrap()
                ))
                .unwrap_or_default(),
            maybe_initiators
                .as_ref()
                .map(|initiators| {
                    sqlite_generate_placeholders_list(
                        initiators.len(),
                        NonZeroUsize::new(initiators_parameter_index).unwrap(),
                    )
                })
                .unwrap_or_default()
        );

        let mut query = sqlx::query_scalar::<_, i64>(AssertSqlSafe(query_str))
            .bind(i32::from(maybe_by_flow_types.is_some()))
            .bind(i32::from(maybe_by_flow_statuses.is_some()))
            .bind(i32::from(maybe_initiators.is_some()));

        for (_, values) in &flow_scope_query.attributes {
            for value in values {
                query = query.bind(value);
            }
        }

        if let Some(flow_types) = maybe_by_flow_types {
            for flow_type in flow_types {
                query = query.bind(flow_type);
            }
        }

        if let Some(statuses) = maybe_by_flow_statuses {
            for status in statuses {
                query = query.bind(status);
            }
        }

        if let Some(initiators) = maybe_initiators {
            for initiator in initiators {
                query = query.bind(initiator);
            }
        }

        let flows_count = query.fetch_one(connection_mut).await.int_err()?;
        Ok(usize::try_from(flows_count).unwrap())
    }

    #[tracing::instrument(level = "debug", skip_all, fields(?flow_scope_query))]
    fn list_scoped_flow_initiators(
        &self,
        flow_scope_query: FlowScopeQuery,
    ) -> InitiatorIDStream<'_> {
        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;
            let connection_mut = tr.connection_mut().await?;

            let (scope_clauses, _) =
                generate_scope_query_condition_clauses(&flow_scope_query, 1 /* no params + 1 */);

            let scope_values = form_scope_query_condition_values(flow_scope_query);

            let query_str = format!(
                r#"
                SELECT DISTINCT(initiator) FROM flows
                WHERE
                    ({scope_clauses})
                    AND initiator != '{SYSTEM_INITIATOR}'
                "#,
            );

            let mut query = sqlx::query_scalar::<_, String>(AssertSqlSafe(query_str));
            for value in scope_values {
                query = query.bind(value);
            }

            let mut query_stream = query.fetch(connection_mut);
            while let Some(initiator_id_str) = query_stream.try_next().await.int_err()? {
                yield Ok(odf::AccountID::from_did_str(&initiator_id_str).unwrap());
            }
        })
    }

    #[tracing::instrument(level = "debug", skip_all)]
    fn get_all_flow_ids(
        &self,
        filters: &FlowFilters,
        order: &FlowOrder,
        pagination: PaginationOpts,
    ) -> FlowIDStream<'_> {
        let maybe_by_flow_statuses = filters.by_flow_statuses.clone();

        let maybe_initiators = filters
            .by_initiator
            .as_ref()
            .map(Self::prepare_initiator_filter);

        let maybe_by_flow_types = filters.by_flow_types.clone();
        let order_clause = Self::flow_order_clause(order);

        Box::pin(async_stream::stream! {
            let mut tr = self.transaction.lock().await;

            let connection_mut = tr.connection_mut().await?;

            let flow_types_parameter_index = 6;
            let statuses_parameter_index = flow_types_parameter_index + if let Some(flow_types) = &maybe_by_flow_types {
                flow_types.len()
            } else {
                0
            };
            let initiators_parameter_index = statuses_parameter_index + if let Some(flow_statuses) = &maybe_by_flow_statuses {
                flow_statuses.len()
            } else {
                0
            };

            let query_str = format!(
                r#"
                SELECT flow_id FROM flows
                WHERE
                    ($1 = 0 OR flow_type IN ({}))
                    AND ($2 = 0 OR flow_status IN ({}))
                    AND ($3 = 0 OR initiator IN ({}))
                ORDER BY {order_clause}
                LIMIT $4 OFFSET $5
                "#,
                maybe_by_flow_types.as_ref()
                    .map(|flow_types| sqlite_generate_placeholders_list(
                        flow_types.len(),
                        NonZeroUsize::new(flow_types_parameter_index).unwrap()
                    ))
                    .unwrap_or_default(),
                maybe_by_flow_statuses.as_ref()
                    .map(|flow_statuses| sqlite_generate_placeholders_list(
                        flow_statuses.len(),
                        NonZeroUsize::new(statuses_parameter_index).unwrap()
                    ))
                    .unwrap_or_default(),
                maybe_initiators
                    .as_ref()
                    .map(|initiators| {
                        sqlite_generate_placeholders_list(initiators.len(), NonZeroUsize::new(initiators_parameter_index).unwrap())
                    })
                    .unwrap_or_default()
            );

            let mut query = sqlx::query_scalar::<_, i64>(AssertSqlSafe(query_str))
                .bind(i32::from(maybe_by_flow_types.is_some()))
                .bind(i32::from(maybe_by_flow_statuses.is_some()))
                .bind(i32::from(maybe_initiators.is_some()))
                .bind(i64::try_from(pagination.limit).unwrap())
                .bind(i64::try_from(pagination.offset).unwrap());

            if let Some(flow_types) = maybe_by_flow_types {
                for flow_type in flow_types {
                    query = query.bind(flow_type);
                }
            }

            if let Some(statuses) = maybe_by_flow_statuses {
                for status in statuses {
                    query = query.bind(status);
                }
            }

            if let Some(initiators) = maybe_initiators {
                for initiator in initiators {
                    query = query.bind(initiator);
                }
            }

            let mut query_stream = query.fetch(connection_mut);
            while let Some(flow_id) = query_stream.try_next().await.int_err()? {
                yield Ok(FlowID::new(u64::try_from(flow_id).unwrap()));
            }
        })
    }

    #[tracing::instrument(level = "debug", skip_all)]
    async fn get_count_all_flows(&self, filters: &FlowFilters) -> Result<usize, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let maybe_by_flow_statuses = filters.by_flow_statuses.clone();

        let maybe_by_flow_types = filters.by_flow_types.as_deref();

        let maybe_initiators = filters
            .by_initiator
            .as_ref()
            .map(Self::prepare_initiator_filter);

        let flow_types_parameter_index = 4;
        let statuses_parameter_index = flow_types_parameter_index
            + if let Some(flow_types) = &maybe_by_flow_types {
                flow_types.len()
            } else {
                0
            };
        let initiators_parameter_index = statuses_parameter_index
            + if let Some(flow_statuses) = &maybe_by_flow_types {
                flow_statuses.len()
            } else {
                0
            };

        let query_str = format!(
            r#"
            SELECT COUNT(flow_id) AS flows_count
            FROM flows
            WHERE
                ($1 = 0 OR flow_type IN ({}))
                AND ($2 = 0 OR flow_status IN ({}))
                AND ($3 = 0 OR initiator IN ({}))
            "#,
            maybe_by_flow_types
                .as_ref()
                .map(|flow_types| {
                    sqlite_generate_placeholders_list(
                        flow_types.len(),
                        NonZeroUsize::new(flow_types_parameter_index).unwrap(),
                    )
                })
                .unwrap_or_default(),
            maybe_by_flow_statuses
                .as_ref()
                .map(|flow_statuses| {
                    sqlite_generate_placeholders_list(
                        flow_statuses.len(),
                        NonZeroUsize::new(statuses_parameter_index).unwrap(),
                    )
                })
                .unwrap_or_default(),
            maybe_initiators
                .as_ref()
                .map(|initiators| {
                    sqlite_generate_placeholders_list(
                        initiators.len(),
                        NonZeroUsize::new(initiators_parameter_index).unwrap(),
                    )
                })
                .unwrap_or_default()
        );

        let mut query = sqlx::query_scalar::<_, i64>(AssertSqlSafe(query_str))
            .bind(i32::from(maybe_by_flow_types.is_some()))
            .bind(i32::from(maybe_by_flow_statuses.is_some()))
            .bind(i32::from(maybe_initiators.is_some()));

        if let Some(flow_types) = maybe_by_flow_types {
            for flow_type in flow_types {
                query = query.bind(flow_type);
            }
        }

        if let Some(statuses) = maybe_by_flow_statuses {
            for status in statuses {
                query = query.bind(status);
            }
        }

        if let Some(initiators) = maybe_initiators {
            for initiator in initiators {
                query = query.bind(initiator);
            }
        }

        let flows_count = query.fetch_one(connection_mut).await.int_err()?;
        Ok(usize::try_from(flows_count).unwrap())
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

    #[tracing::instrument(level = "debug", skip_all)]
    async fn list_flow_scopes_matching_scope_query(
        &self,
        flow_scope_query: FlowScopeQuery,
    ) -> Result<Vec<FlowScope>, InternalError> {
        let mut tr = self.transaction.lock().await;
        let connection_mut = tr.connection_mut().await?;

        let (scope_clauses, _) =
            generate_scope_query_condition_clauses(&flow_scope_query, 1 /* no params + 1 */);

        let query_str = format!(
            r#"
            SELECT DISTINCT scope_data
            FROM flows
            WHERE
                ({scope_clauses})
            "#,
        );

        let mut query = sqlx::query_scalar::<_, serde_json::Value>(AssertSqlSafe(query_str));
        for value in form_scope_query_condition_values(flow_scope_query) {
            query = query.bind(value);
        }

        let flow_scopes = query
            .fetch_all(connection_mut)
            .await
            .int_err()?
            .into_iter()
            .map(|scope_data| serde_json::from_value::<FlowScope>(scope_data).unwrap())
            .collect();

        Ok(flow_scopes)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

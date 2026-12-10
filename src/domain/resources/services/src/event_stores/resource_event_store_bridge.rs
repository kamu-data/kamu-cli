// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;
use std::sync::Arc;

use event_sourcing::{
    EventID,
    EventStore,
    EventStream,
    GetEventsError,
    GetEventsOpts,
    MultiEventStream,
    SaveEventsError,
    SaveEventsItem,
};
use internal_error::{InternalError, ResultIntoInternal};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio_stream::StreamExt;

use crate::ResourceExtensionSchemaRegistry;
use crate::domain::{
    EventSourcedResource,
    ResourceConditions,
    ResourceEvent,
    ResourceExtensionKind,
    ResourceHeadersInput,
    ResourceID,
    ResourceRawEvent,
    ResourceRawEventQuery,
    ResourceRawEventStore,
    ResourceSchemaId,
    ResourceSchemaProvider,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Upper bound of a stored `StatusUpdated` event as compact JSON text. Every
/// status write stores the whole status, so the bound keeps each status write
/// cheap however many conditions a resource collects. Condition types keep
/// their own values small; this bound catches what they do not
pub const RESOURCE_STATUS_EVENT_MAX_SIZE: usize = 256 * 1024;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The event store of a resource type, kept in the shared raw resource event
/// store under the type's schema. Loaded labels, annotations and conditions
/// of registered types come back typed
#[dill::component(pub)]
#[dill::interface(dyn EventStore<R::ResourceState>)]
pub struct ResourceEventStoreBridge<R: EventSourcedResource + ResourceSchemaProvider> {
    raw_event_store: Arc<dyn ResourceRawEventStore>,
    extension_schema_registry: Arc<ResourceExtensionSchemaRegistry>,
    _phantom: PhantomData<fn() -> R>,
}

impl<R> ResourceEventStoreBridge<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    ResourceEvent<R::SpecInput>: Serialize + DeserializeOwned,
{
    fn make_raw_query(id: &ResourceID) -> ResourceRawEventQuery {
        ResourceRawEventQuery {
            schema: R::type_uri().cheap_clone(),
            id: *id,
        }
    }

    fn decode_raw_event(
        &self,
        raw: ResourceRawEvent,
    ) -> Result<(EventID, ResourceEvent<R::SpecInput>), InternalError> {
        if raw.query.schema != *R::type_uri() {
            return InternalError::bail(format!(
                "Unexpected resource schema in resource event store bridge: expected='{}', \
                 actual='{}'",
                R::type_uri(),
                raw.query.schema
            ));
        }

        let event_id = raw.event_id;
        let event_type = raw.event_type.clone();
        let mut event: ResourceEvent<R::SpecInput> = serde_json::from_value(raw.payload)
            .context_int_err(format!(
                "Failed to deserialize resource event: event_id={event_id}"
            ))?;

        let decoded_event_type = event.typename();
        if event_type != decoded_event_type {
            return InternalError::bail(format!(
                "Unexpected resource event type: event_id={event_id}, \
                 expected='{decoded_event_type}', actual='{event_type}'"
            ));
        }

        self.type_extension_values(&mut event)?;

        Ok((event_id, event))
    }

    fn type_extension_values(
        &self,
        event: &mut ResourceEvent<R::SpecInput>,
    ) -> Result<(), InternalError> {
        let resource_schema = ResourceSchemaId::try_from(R::type_uri()).int_err()?;
        let registry = self.extension_schema_registry.as_ref();
        let type_headers = |headers: &mut ResourceHeadersInput| {
            if let Some(labels) = &mut headers.labels {
                registry.type_stored_values(
                    ResourceExtensionKind::Label,
                    &mut labels.entries,
                    &resource_schema,
                );
            }
            if let Some(annotations) = &mut headers.annotations {
                registry.type_stored_values(
                    ResourceExtensionKind::Annotation,
                    &mut annotations.entries,
                    &resource_schema,
                );
            }
        };
        let type_conditions = |conditions: &mut ResourceConditions| {
            registry.type_stored_values(
                ResourceExtensionKind::Condition,
                &mut conditions.entries,
                &resource_schema,
            );
        };

        match event {
            ResourceEvent::Created(created) => {
                type_headers(&mut created.headers);
                if let Some(conditions) = &mut created.initial_conditions {
                    type_conditions(conditions);
                }
            }
            ResourceEvent::HeadersUpdated(updated) => type_headers(&mut updated.new_headers),
            ResourceEvent::StatusUpdated(updated) => {
                type_conditions(&mut updated.new_status.conditions);
            }
            ResourceEvent::SpecUpdated(_)
            | ResourceEvent::DeletionRequested(_)
            | ResourceEvent::Deleted(_) => {}
        }

        Ok(())
    }

    fn encode_raw_event(
        id: &ResourceID,
        event: &ResourceEvent<R::SpecInput>,
    ) -> Result<ResourceRawEvent, InternalError> {
        if event.id() != id {
            return InternalError::bail(format!(
                "Resource event id does not match save query: expected='{id}', actual='{}'",
                event.id()
            ));
        }

        let payload = serde_json::to_value(event)
            .context_int_err(format!("Failed to serialize resource event: id={id}"))?;
        Self::check_status_event_size(id, event, &payload)?;

        Ok(ResourceRawEvent {
            event_id: EventID::new(0),
            query: Self::make_raw_query(id),
            event_time: event.event_time(),
            event_type: event.typename().to_string(),
            payload,
        })
    }

    fn check_status_event_size(
        id: &ResourceID,
        event: &ResourceEvent<R::SpecInput>,
        payload: &serde_json::Value,
    ) -> Result<(), InternalError> {
        match event {
            ResourceEvent::StatusUpdated(_) => {}
            ResourceEvent::Created(_)
            | ResourceEvent::HeadersUpdated(_)
            | ResourceEvent::SpecUpdated(_)
            | ResourceEvent::DeletionRequested(_)
            | ResourceEvent::Deleted(_) => return Ok(()),
        }

        let size = payload.to_string().len();
        if size > RESOURCE_STATUS_EVENT_MAX_SIZE {
            return InternalError::bail(format!(
                "Status event of resource '{id}' takes {size} bytes, more than the limit of \
                 {RESOURCE_STATUS_EVENT_MAX_SIZE}"
            ));
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl<R> EventStore<R::ResourceState> for ResourceEventStoreBridge<R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    ResourceEvent<R::SpecInput>: Serialize + DeserializeOwned,
{
    async fn total_events_stored(&self) -> Result<usize, InternalError> {
        self.raw_event_store
            .total_events_stored_by_schema(R::type_uri().as_str())
            .await
    }

    fn get_all_events(&self, opts: GetEventsOpts) -> EventStream<'_, ResourceEvent<R::SpecInput>> {
        Box::pin(
            self.raw_event_store
                .get_all_events_by_schema(R::type_uri().as_str(), opts)
                .map(|result| {
                    result.and_then(|(_, raw_event)| {
                        self.decode_raw_event(raw_event)
                            .map_err(GetEventsError::Internal)
                    })
                }),
        )
    }

    fn get_events(
        &self,
        query: &ResourceID,
        opts: GetEventsOpts,
    ) -> EventStream<'_, ResourceEvent<R::SpecInput>> {
        let raw_query = Self::make_raw_query(query);

        Box::pin(
            self.raw_event_store
                .get_events(&raw_query, opts)
                .map(|result| {
                    result.and_then(|(_, raw_event)| {
                        self.decode_raw_event(raw_event)
                            .map_err(GetEventsError::Internal)
                    })
                }),
        )
    }

    fn get_events_multi(
        &self,
        queries: &[ResourceID],
    ) -> MultiEventStream<'_, ResourceID, ResourceEvent<R::SpecInput>> {
        let raw_queries = queries.iter().map(Self::make_raw_query).collect::<Vec<_>>();

        Box::pin(
            self.raw_event_store
                .get_events_multi(&raw_queries)
                .map(|result| {
                    result.and_then(|(raw_query, event_id, raw_event)| {
                        let (_, event) = self
                            .decode_raw_event(raw_event)
                            .map_err(GetEventsError::Internal)?;
                        Ok((raw_query.id, event_id, event))
                    })
                }),
        )
    }

    async fn save_events(
        &self,
        query: &ResourceID,
        maybe_prev_stored_event_id: Option<EventID>,
        events: Vec<ResourceEvent<R::SpecInput>>,
    ) -> Result<EventID, SaveEventsError> {
        let raw_query = Self::make_raw_query(query);
        let raw_events = events
            .iter()
            .map(|event| Self::encode_raw_event(query, event))
            .collect::<Result<Vec<_>, _>>()
            .map_err(SaveEventsError::Internal)?;

        self.raw_event_store
            .save_events(&raw_query, maybe_prev_stored_event_id, raw_events)
            .await
    }

    async fn save_events_multi(
        &self,
        items: Vec<SaveEventsItem<ResourceID, ResourceEvent<R::SpecInput>>>,
    ) -> Result<Vec<EventID>, SaveEventsError> {
        let raw_items = items
            .into_iter()
            .map(|item| {
                let raw_query = Self::make_raw_query(&item.query);
                let raw_events = item
                    .events
                    .iter()
                    .map(|event| Self::encode_raw_event(&item.query, event))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(SaveEventsError::Internal)?;

                Ok(SaveEventsItem {
                    query: raw_query,
                    maybe_prev_stored_event_id: item.maybe_prev_stored_event_id,
                    events: raw_events,
                })
            })
            .collect::<Result<Vec<_>, SaveEventsError>>()?;

        self.raw_event_store.save_events_multi(raw_items).await
    }
}

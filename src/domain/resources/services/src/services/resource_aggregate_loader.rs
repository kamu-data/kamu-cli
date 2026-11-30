// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use event_sourcing::{Aggregate, EventStore, GetEventsError, LoadError};

use crate::domain::{EventSourcedResource, ResourceAggregateLoader, ResourceID};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ResourceAggregateLoader<R>)]
pub struct ResourceAggregateLoaderImpl<R: EventSourcedResource> {
    event_store: Arc<dyn EventStore<R::ResourceState>>,
}

#[async_trait::async_trait]
impl<R: EventSourcedResource> ResourceAggregateLoader<R> for ResourceAggregateLoaderImpl<R> {
    async fn load(&self, id: &ResourceID) -> Result<R, LoadError<R::ResourceState>> {
        Aggregate::load(id, self.event_store.as_ref())
            .await
            .map(R::from_aggregate)
    }

    async fn load_many(
        &self,
        ids: &[ResourceID],
    ) -> Result<Vec<Result<R, LoadError<R::ResourceState>>>, GetEventsError> {
        let aggregates = Aggregate::load_multi(ids, self.event_store.as_ref()).await?;
        Ok(aggregates
            .into_iter()
            .map(|aggregate| aggregate.map(R::from_aggregate))
            .collect())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

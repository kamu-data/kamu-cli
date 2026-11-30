// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;

use internal_error::{ErrorIntoInternal, InternalError};

use crate::domain::{
    ResourceDispatcherMeta,
    ResourceListColumnValueView,
    ResourcePresentation,
    ResourcePresentationDefinition,
    ResourcePresentationDispatcher,
    ResourceSchemaProvider,
    ResourceSnapshot,
    TypeUri,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ResourcePresentationDispatcher)]
#[dill::meta(ResourceDispatcherMeta {
    schema: R::SCHEMA_STR,
})]
pub struct ResourcePresentationDispatcherImpl<R: ResourcePresentation> {
    _phantom: PhantomData<fn() -> R>,
}

impl<R> ResourcePresentationDispatcher for ResourcePresentationDispatcherImpl<R>
where
    R: ResourceSchemaProvider + ResourcePresentation,
{
    fn schema(&self) -> &'static TypeUri {
        R::type_uri()
    }

    fn presentation(&self) -> ResourcePresentationDefinition {
        R::PRESENTATION.clone()
    }

    fn list_column_values_for_snapshot(
        &self,
        snapshot: &ResourceSnapshot,
    ) -> Result<Vec<ResourceListColumnValueView>, InternalError> {
        // Guards against a caller routing a snapshot to the wrong
        // dispatcher, which would otherwise surface as a confusing
        // deserialization failure — or, for two types with
        // structurally compatible specs, as silently wrong columns.
        let expected = R::type_uri();
        if snapshot.schema != *expected {
            return Err(format!(
                "Presentation dispatcher for '{expected}' received a snapshot of type '{}'",
                snapshot.schema
            )
            .int_err());
        }

        // `ResourceState: TryFrom<ResourceSnapshot>` is the same
        // conversion the typed read path uses, so columns computed
        // here agree with the ones the dispatcher produces.
        let state = R::ResourceState::try_from(snapshot.clone())?;

        Ok(R::list_column_values(&state))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use event_sourcing::ProjectionError;

use crate::{
    DeclarativeResourceState,
    ResourceEvent,
    ResourceHeaders,
    ResourceHeadersExt,
    ResourceSpecFromInput,
    ResourceState,
    ResourceStateModel,
    ResourceStatusExt,
    empty_resource_conditions,
    new_pending_resource_status_with,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn project_resource_state<TModel>(
    state: Option<TModel::State>,
    event: ResourceEvent<TModel::SpecInput>,
) -> Result<TModel::State, ProjectionError<TModel::State>>
where
    TModel: ResourceStateModel,
    TModel::Spec: ResourceSpecFromInput<TModel::SpecInput>,
{
    use ResourceEvent as E;

    match (state, event) {
        (None, E::Created(e)) => {
            let Some(spec) = spec_from_input::<TModel>(&e.spec) else {
                return Err(ProjectionError::new(None, E::Created(e)));
            };
            Ok(ResourceState::new(
                e.id,
                ResourceHeaders::from_input(e.event_time, e.id, e.headers),
                spec,
                new_pending_resource_status_with(
                    e.initial_conditions
                        .unwrap_or_else(empty_resource_conditions),
                ),
            )
            .into())
        }

        (Some(s), event) if s.headers().deleted_at.is_some() => {
            Err(ProjectionError::new(Some(s), event))
        }

        // While deletion is in progress only controllers write status and complete it
        (
            Some(s),
            event @ (E::Created(_)
            | E::HeadersUpdated(_)
            | E::SpecUpdated(_)
            | E::DeletionRequested(_)),
        ) if s.headers().deletion_requested_at.is_some() => {
            Err(ProjectionError::new(Some(s), event))
        }

        (Some(mut s), E::HeadersUpdated(e)) => {
            assert_eq!(s.id(), &e.id);

            s.headers_mut().apply_update(e.event_time, e.new_headers);
            if let Some(new_generation) = e.new_generation {
                s.headers_mut().generation = new_generation;
            }
            align_phase(&mut s);

            Ok(s)
        }

        (Some(mut s), E::SpecUpdated(e)) => {
            assert_eq!(s.id(), &e.id);

            let Some(spec) = spec_from_input::<TModel>(&e.new_spec) else {
                return Err(ProjectionError::new(Some(s), E::SpecUpdated(e)));
            };
            *s.spec_mut() = spec;
            s.headers_mut().generation = e.new_generation;
            s.headers_mut().updated_at = e.event_time;
            align_phase(&mut s);

            Ok(s)
        }

        (Some(mut s), E::StatusUpdated(e)) => {
            assert_eq!(s.id(), &e.id);

            *s.status_mut() = e.new_status;
            s.headers_mut().status_generation += 1;
            s.headers_mut().updated_at = e.event_time;
            align_phase(&mut s);

            Ok(s)
        }

        (Some(mut s), E::DeletionRequested(e)) => {
            assert_eq!(s.id(), &e.id);

            // The derived phase moves to `Deleting`, which ODF counts as a status update
            s.headers_mut().deletion_requested_at = Some(e.event_time);
            s.headers_mut().status_generation += 1;
            s.headers_mut().updated_at = e.event_time;
            align_phase(&mut s);

            Ok(s)
        }

        (Some(mut s), E::Deleted(e)) => {
            assert_eq!(s.id(), &e.id);

            let headers = s.headers_mut();
            headers.deletion_requested_at.get_or_insert(e.event_time);
            headers.deleted_at = Some(e.event_time);
            headers.status_generation += 1;
            headers.updated_at = e.event_time;
            s.status_mut().mark_deleted();
            align_phase(&mut s);

            Ok(s)
        }

        (state, event) => Err(ProjectionError::new(state, event)),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn align_phase<TState: DeclarativeResourceState>(state: &mut TState) {
    let headers = state.headers().clone();
    state.status_mut().align_phase(&headers);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Logs why a stored spec does not convert: the projection error that follows
/// carries only the event
fn spec_from_input<TModel>(input: &TModel::SpecInput) -> Option<TModel::Spec>
where
    TModel: ResourceStateModel,
    TModel::Spec: ResourceSpecFromInput<TModel::SpecInput>,
{
    TModel::Spec::try_from_input(input.clone())
        .inspect_err(|e| tracing::error!(error = ?e, "Stored resource spec does not convert"))
        .ok()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

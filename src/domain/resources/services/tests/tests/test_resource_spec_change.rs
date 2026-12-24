// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;

use chrono::Utc;
use event_sourcing::{Aggregate, Projection};
use kamu_resources::{
    DeclarativeResource,
    EventSourcedResource,
    ManagedResource,
    ResourceHeadersInput,
    ResourceSpecChangeRejectedError,
};
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    ImmutableTestResource,
    ImmutableTestResourceLifecycleError,
    ImmutableTestResourceSpec,
    ImmutableTestResourceState,
    TestResource,
    TestResourceLifecycleError,
    TestResourceSpec,
    TestTargetRef,
};
use pretty_assertions::assert_eq;

use crate::tests::utils::make_id;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_immutable_spec_accepts_only_itself() {
    let mut resource = SpecChangeHarness::immutable_resource("auto");

    assert_matches!(
        SpecChangeHarness::try_update(&mut resource, SpecChangeHarness::immutable_spec("auto")),
        Ok(())
    );
    // Refused as a change, whether or not the spec is valid
    for mode in ["other", ImmutableTestResourceSpec::INVALID_MODE] {
        assert_matches!(
            SpecChangeHarness::try_update(&mut resource, SpecChangeHarness::immutable_spec(mode)),
            Err(ImmutableTestResourceLifecycleError::SpecChangeRejected(err))
                if err == ResourceSpecChangeRejectedError::immutable()
        );
    }

    assert_eq!(resource.headers().generation, 1);
    assert_eq!(*resource.spec(), SpecChangeHarness::immutable_spec("auto"));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_type_decides_on_each_spec_change() {
    let mut resource = SpecChangeHarness::resource("open");

    for value in ["still open", "locked:1", "locked:2"] {
        assert_matches!(
            SpecChangeHarness::try_update(&mut resource, SpecChangeHarness::spec(value)),
            Ok(()),
            "{value}"
        );
    }
    assert_matches!(
        SpecChangeHarness::try_update(&mut resource, SpecChangeHarness::spec("open")),
        Err(TestResourceLifecycleError::SpecChangeRejected(_))
    );

    assert_eq!(*resource.spec(), SpecChangeHarness::spec("locked:2"));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_allowed_spec_change_is_validated() {
    let mut resource = SpecChangeHarness::resource("open");

    assert_matches!(
        SpecChangeHarness::try_update(&mut resource, SpecChangeHarness::spec("")),
        Err(TestResourceLifecycleError::SpecValidation(_))
    );

    assert_eq!(*resource.spec(), SpecChangeHarness::spec("open"));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_unchanged_spec_is_not_validated_again() {
    // Both specs were stored before the validation refused them
    let mut resource = SpecChangeHarness::resource("");
    assert_matches!(
        SpecChangeHarness::try_update(&mut resource, SpecChangeHarness::spec("")),
        Ok(())
    );

    let mode = ImmutableTestResourceSpec::INVALID_MODE;
    let mut resource = SpecChangeHarness::immutable_resource(mode);
    assert_matches!(
        SpecChangeHarness::try_update(&mut resource, SpecChangeHarness::immutable_spec(mode)),
        Ok(())
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_stored_spec_change_the_type_refuses_is_replayed() {
    // Stored while the type still allowed it
    let resource = SpecChangeHarness::immutable_resource("auto");
    let event =
        resource.make_spec_updated_event(Utc::now(), SpecChangeHarness::immutable_spec("other"), 2);

    let state = ImmutableTestResourceState::apply(Some(resource.as_ref().clone()), event).unwrap();

    assert_eq!(state.spec, SpecChangeHarness::immutable_spec("other"));
    assert_eq!(state.headers.generation, 2);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct SpecChangeHarness;

impl SpecChangeHarness {
    /// Created by a stored event, so without validation
    fn resource(value: &str) -> TestResource {
        let id = make_id();
        let event = TestResource::make_created_event(
            Utc::now(),
            id,
            Self::headers(),
            Self::spec(value),
            &BaseResourceServiceHarness::make_provenance(),
        );
        TestResource::from_aggregate(Aggregate::new(id, event).unwrap())
    }

    /// Created by a stored event, so without validation
    fn immutable_resource(mode: &str) -> ImmutableTestResource {
        let id = make_id();
        let event = ImmutableTestResource::make_created_event(
            Utc::now(),
            id,
            Self::headers(),
            Self::immutable_spec(mode),
            &BaseResourceServiceHarness::make_provenance(),
        );
        ImmutableTestResource::from_aggregate(Aggregate::new(id, event).unwrap())
    }

    fn headers() -> ResourceHeadersInput {
        BaseResourceServiceHarness::make_headers_input(
            odf::ResourceOwnerHandle::new_user_seeded("test"),
            "res-a",
        )
    }

    fn spec(value: &str) -> TestResourceSpec {
        TestResourceSpec {
            value: value.to_string(),
        }
    }

    fn immutable_spec(mode: &str) -> ImmutableTestResourceSpec {
        ImmutableTestResourceSpec {
            target: TestTargetRef::default(),
            mode: Some(mode.to_string()),
        }
    }

    fn try_update<R: ManagedResource>(
        resource: &mut R,
        new_spec: R::SpecInput,
    ) -> Result<(), R::LifecycleError> {
        let new_generation = resource.headers().generation + 1;
        resource.try_update_spec(Utc::now(), new_spec, new_generation)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

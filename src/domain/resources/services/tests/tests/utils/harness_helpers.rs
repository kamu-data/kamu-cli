// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::Utc;
use kamu_resources::{
    ApplyResourceAccessCheck,
    ApplyResourceAccountSource,
    ApplyResourceParams,
    ManagedResource,
    ResourceEvent,
    ResourceEventCreated,
    ResourceEventSpecUpdated,
    ResourceID,
};
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    TestResource,
    TestResourceSpec,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn make_resource_params(
    account: odf::ResourceOwnerHandle,
    name: &str,
) -> ApplyResourceParams<TestResource> {
    ApplyResourceParams {
        account_source: ApplyResourceAccountSource::Manifest,
        access_check: ApplyResourceAccessCheck::ByGuard,
        id: None,
        headers: BaseResourceServiceHarness::make_headers_input(account, name).into(),
        spec: TestResourceSpec {
            value: name.to_string(),
        },
        provenance: BaseResourceServiceHarness::make_provenance(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn make_id() -> ResourceID {
    ResourceID::new(uuid::Uuid::new_v4())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn make_fresh_aggregate(
    account: odf::ResourceOwnerHandle,
    name: &str,
) -> (ResourceID, TestResource) {
    let id = make_id();
    let headers = BaseResourceServiceHarness::make_headers_input(account, name);
    let spec = TestResourceSpec {
        value: name.to_string(),
    };
    let agg = TestResource::try_create(
        Utc::now(),
        id,
        headers,
        spec,
        &BaseResourceServiceHarness::make_provenance(),
    )
    .unwrap();
    (id, agg)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type TestEvent = ResourceEvent<TestResourceSpec>;

pub fn make_created_event(id: ResourceID, name: &str, value: &str) -> TestEvent {
    TestEvent::Created(ResourceEventCreated {
        event_time: Utc::now(),
        id,
        headers: BaseResourceServiceHarness::make_headers_input(
            odf::ResourceOwnerHandle::new_user_seeded("test"),
            name,
        ),
        spec: TestResourceSpec {
            value: value.to_string(),
        },
        initial_conditions: None,
    })
}

pub fn make_spec_updated_event(id: ResourceID, value: &str, new_generation: u64) -> TestEvent {
    TestEvent::SpecUpdated(ResourceEventSpecUpdated {
        event_time: Utc::now(),
        id,
        new_spec: TestResourceSpec {
            value: value.to_string(),
        },
        new_generation,
    })
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::CatalogBuilder;
use kamu_resources::{ResourceEventStore, TypedResourceQueryService};
use kamu_resources_services::testing::{
    BaseResourceServiceHarness,
    BaseResourceServiceHarnessOpts,
    TestResource,
    TestResourceState,
    register_test_resource,
};
use kamu_resources_services::{ApplyResourcePlanner, ResourceDispatcherFactory};

use crate::tests::utils::ScriptedNameSuffixGenerator;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The test resource type with an [`ApplyResourcePlanner`] built over it, for
/// suites that drive the planning steps of an apply directly
#[oop::extend(BaseResourceServiceHarness, base)]
pub struct ApplyResourcePlanningHarness {
    base: BaseResourceServiceHarness,
    catalog: dill::Catalog,
    typed_query_svc: Arc<dyn TypedResourceQueryService<TestResource>>,
    event_store: Arc<ResourceEventStore<TestResourceState>>,
    dispatcher_factory: Arc<ResourceDispatcherFactory>,
    name_suffix_generator: ScriptedNameSuffixGenerator,
}

impl ApplyResourcePlanningHarness {
    pub fn new(
        opts: BaseResourceServiceHarnessOpts,
        name_suffix_generator: ScriptedNameSuffixGenerator,
    ) -> Self {
        let base = BaseResourceServiceHarness::new_with_opts(opts);

        let mut b = CatalogBuilder::new_chained(base.catalog());
        register_test_resource(&mut b);

        let catalog = b.build();

        let typed_query_svc = catalog.get_one().unwrap();
        let event_store = catalog.get_one().unwrap();
        let dispatcher_factory = catalog.get_one().unwrap();

        Self {
            base,
            catalog,
            typed_query_svc,
            event_store,
            dispatcher_factory,
            name_suffix_generator,
        }
    }

    pub fn catalog(&self) -> &dill::Catalog {
        &self.catalog
    }

    pub fn event_store(&self) -> &ResourceEventStore<TestResourceState> {
        self.event_store.as_ref()
    }

    pub fn name_suffix_generator(&self) -> &ScriptedNameSuffixGenerator {
        &self.name_suffix_generator
    }

    pub fn make_planner(&self) -> ApplyResourcePlanner<'_, TestResource> {
        ApplyResourcePlanner::new(
            self.generic_query_svc(),
            self.typed_query_svc.as_ref(),
            self.event_store.as_ref(),
            self.dispatcher_factory.as_ref(),
            None,
            &self.name_suffix_generator,
            self.time_source(),
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

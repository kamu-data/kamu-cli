// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_configuration::VariableSetResource;
use kamu_resources_services::SimpleResourceControllerSpec;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names the main lifecycle controller of `VariableSetResource`
pub struct VariableSetControllerSpec;

impl SimpleResourceControllerSpec for VariableSetControllerSpec {
    type Resource = VariableSetResource;

    const NAME: &'static str = "dev.kamu.domain.configuration.VariableSetController";

    const REVISION: u32 = 1;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

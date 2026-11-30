// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_configuration::SecretSetResource;
use kamu_resources_services::SimpleResourceControllerSpec;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names the main lifecycle controller of `SecretSetResource`
pub struct SecretSetControllerSpec;

impl SimpleResourceControllerSpec for SecretSetControllerSpec {
    type Resource = SecretSetResource;

    const NAME: &'static str = "dev.kamu.domain.configuration.SecretSetController";

    const REVISION: u32 = 1;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

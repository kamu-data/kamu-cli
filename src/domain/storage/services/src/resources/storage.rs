// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources_services::SimpleResourceControllerSpec;
use kamu_storage::StorageResource;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names the main lifecycle controller of `StorageResource`
pub struct StorageControllerSpec;

impl SimpleResourceControllerSpec for StorageControllerSpec {
    type Resource = StorageResource;

    const NAME: &'static str = "dev.kamu.domain.storage.StorageController";

    const REVISION: u32 = 1;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

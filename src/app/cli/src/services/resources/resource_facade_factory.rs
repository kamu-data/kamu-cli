// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu_adapter_resources_facade_graphql::RemoteGraphqlResourceFacadeImpl;
use kamu_resources_facade::ResourceFacade;
use url::Url;

use crate::CLIError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait ResourceFacadeFactory: Send + Sync {
    fn get_resource_facade(
        &self,
        explicit_context_name: Option<&str>,
    ) -> Result<Arc<dyn ResourceFacade>, CLIError>;

    fn get_remote_resource_facade(&self, backend_url: &Url) -> RemoteGraphqlResourceFacadeImpl;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

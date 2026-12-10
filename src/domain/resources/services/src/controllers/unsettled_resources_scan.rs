// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use database_common::transaction;
use internal_error::InternalError;

use crate::domain::{ResourceController, ResourceID, ResourceRepository, TypeUri};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Finds the work of a controller that no message will bring: every resource
/// of its type that is not reconciled or is pending deletion, such as the
/// resources that existed before the controller, or a step a crash
/// interrupted. Run at startup, before messages are delivered.
pub struct UnsettledResourcesScan {
    catalog: dill::Catalog,
    schema: TypeUri,
}

impl UnsettledResourcesScan {
    const PAGE_SIZE: usize = 100;

    pub fn new(catalog: dill::Catalog, schema: TypeUri) -> Self {
        Self { catalog, schema }
    }

    /// Lists each page in a transaction of its own and processes its resources
    /// outside of it, since the controller opens its own. A resource the
    /// controller fails on stays unsettled and is logged: it does not stop the
    /// startup, and its next message or the next start retries it
    pub async fn run(&self, controller: &dyn ResourceController) -> Result<(), InternalError> {
        let mut after: Option<ResourceID> = None;

        loop {
            let page = transaction!(|resource_repository: Arc<dyn ResourceRepository>| {
                resource_repository
                    .find_unsettled_resource_ids(&self.schema, after.as_ref(), Self::PAGE_SIZE)
                    .await?
            });

            for id in &page {
                if let Err(err) = controller.process(id).await {
                    tracing::error!(
                        resource_id = %id,
                        schema = %self.schema,
                        error = ?err,
                        error_msg = %err,
                        "Processing an unsettled resource at startup failed"
                    );
                }
            }

            if page.len() < Self::PAGE_SIZE {
                return Ok(());
            }
            after = page.last().copied();
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

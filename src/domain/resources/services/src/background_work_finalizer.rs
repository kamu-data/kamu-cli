// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{InternalError, ResultIntoInternal};
use messaging_outbox::OutboxAgent;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Completes the background work a command, a mutating request of the e2e API
/// server, or a test write left behind: delivers the Outbox messages, which
/// runs the resource controllers on them, until none is left.
///
/// The outbox agent finds the consumers of the catalog it is registered in, so
/// the catalog passed to `finalize` is that one.
pub struct BackgroundWorkFinalizer {
    delivers_outbox: bool,
}

impl BackgroundWorkFinalizer {
    /// For a dispatching outbox, whose messages wait for its agent
    pub fn for_dispatching_outbox() -> Self {
        Self {
            delivers_outbox: true,
        }
    }

    /// For an immediate outbox, which delivered every message already
    pub fn for_immediate_outbox() -> Self {
        Self {
            delivers_outbox: false,
        }
    }

    pub async fn finalize(&self, catalog: &dill::Catalog) -> Result<(), InternalError> {
        if self.delivers_outbox {
            catalog
                .get_one::<dyn OutboxAgent>()
                .int_err()?
                .run_while_has_tasks()
                .await?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

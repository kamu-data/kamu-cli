// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{InternalError, ResultIntoInternal};

use crate::{BackgroundWorkDelivery, HousekeepingAgent};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Completes the background work a command, a mutating request of the e2e API
/// server, or a test write left behind, for a caller that does not run the
/// agents, or does not wait for them.
///
/// 1. **Delivery.** Runs the catalog's [`BackgroundWorkDelivery`], the Outbox agent, until no
///    message is left; delivering a message runs its consumers, the resource controllers among
///    them. A failure is returned, as the caller's effects are then incomplete.
/// 2. **Housekeeping**, when enabled: one batch of each enabled housekeeping job, then a delivery
///    of the messages the batches posted. A failing job is logged and skipped: the next
///    finalization retries it.
///
/// The catalog passed to `finalize` is the one the delivery and the
/// housekeeping jobs are registered in.
pub struct BackgroundWorkFinalizer {
    delivers: bool,
    runs_housekeeping: bool,
}

impl BackgroundWorkFinalizer {
    /// For a dispatching outbox, whose messages wait for its agent
    pub fn for_dispatching_outbox() -> Self {
        Self {
            delivers: true,
            runs_housekeeping: false,
        }
    }

    /// For an immediate outbox, which delivered every message already
    pub fn for_immediate_outbox() -> Self {
        Self {
            delivers: false,
            runs_housekeeping: false,
        }
    }

    /// Also runs one batch of each housekeeping job, for a process without
    /// agents, such as a CLI command
    pub fn with_housekeeping(self) -> Self {
        Self {
            runs_housekeeping: true,
            ..self
        }
    }

    pub async fn finalize(&self, catalog: &dill::Catalog) -> Result<(), InternalError> {
        self.deliver(catalog).await?;

        if self.runs_housekeeping
            && HousekeepingAgent::run_one_batch_of_enabled_jobs(catalog).await? > 0
        {
            self.deliver(catalog).await?;
        }
        Ok(())
    }

    async fn deliver(&self, catalog: &dill::Catalog) -> Result<(), InternalError> {
        if self.delivers {
            catalog
                .get_one::<dyn BackgroundWorkDelivery>()
                .int_err()?
                .deliver_pending_work()
                .await?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_datasets::DatasetOperationAuditor;
use kamu_resources::{CreationProvenance, DeclarativeResourceState};
use kamu_task_system::{TaskExecutionIdentity, TaskExecutionIdentityMode, TaskResourceState};

use crate::{TaskDatasetOperationAuditor, TaskWorkerMetrics};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The parent of the background catalog, registered in the latter. A child
/// catalog cannot replace the principal of its parent, so an execution gets a
/// catalog beside the background one, with a principal of its own
pub struct TaskExecutionParentCatalog(dill::Catalog);

impl TaskExecutionParentCatalog {
    pub fn new(catalog: dill::Catalog) -> Self {
        Self(catalog)
    }

    /// Starts a catalog of work that runs as `principal`, which it resolves as
    /// the `Principal`. Public so that the application's DI graph test can
    /// validate that the work of the task workers resolves every dependency
    /// in such a catalog, the way an execution catalog is built
    pub fn builder_as(&self, principal: Principal) -> dill::CatalogBuilder {
        let mut b = dill::CatalogBuilder::new_chained(&self.0);
        b.add_value(principal);
        b
    }

    /// The catalog an execution of the admitted `task` resolves its work from.
    /// `mode_of_node_tasks` is for the tasks that the node created
    pub(crate) fn execution_catalog(
        &self,
        task: &TaskResourceState,
        mode_of_node_tasks: TaskExecutionIdentityMode,
        metrics: Arc<TaskWorkerMetrics>,
    ) -> Result<dill::Catalog, InternalError> {
        let identity = task
            .status()
            .conditions
            .get::<TaskExecutionIdentity>()
            .transpose()
            .int_err()?
            .ok_or_else(|| {
                InternalError::new(format!("Task {} has no execution identity", task.id()))
            })?;
        let identity = Principal::try_from(&identity.principal).int_err()?;
        // Whoever creates a task may not lend it the permissions of the node
        let mode = match CreationProvenance::from_conditions(&task.status().conditions)? {
            Some(provenance) if provenance.is_internal() => mode_of_node_tasks,
            Some(_) | None => TaskExecutionIdentityMode::Enforce,
        };
        let principal = match mode {
            TaskExecutionIdentityMode::Enforce => identity.clone(),
            TaskExecutionIdentityMode::LogOnly => Principal::Node,
        };

        let mut b = self.builder_as(principal);
        b.add_value(TaskDatasetOperationAuditor {
            task_id: *task.id(),
            task_kind: task.spec().task_kind(),
            identity,
            mode,
            metrics,
        })
        .bind::<dyn DatasetOperationAuditor, TaskDatasetOperationAuditor>();
        Ok(b.build())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

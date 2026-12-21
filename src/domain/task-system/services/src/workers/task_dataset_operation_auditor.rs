// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu_accounts::Principal;
use kamu_datasets::{
    DatasetOperationAuditor,
    DatasetOperationDenial,
    DatasetOperationDenialReason,
    DatasetOperationRequest,
};
use kamu_resources::ResourceID;
use kamu_task_system::{TaskExecutionIdentityMode, TaskKind};

use crate::TaskWorkerMetrics;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Logs and counts what the identity of a task is denied while the task runs
pub(crate) struct TaskDatasetOperationAuditor {
    pub(crate) task_id: ResourceID,
    pub(crate) task_kind: TaskKind,
    pub(crate) identity: Principal,
    pub(crate) mode: TaskExecutionIdentityMode,
    pub(crate) metrics: Arc<TaskWorkerMetrics>,
}

impl DatasetOperationAuditor for TaskDatasetOperationAuditor {
    fn audited_principal(&self) -> Option<&Principal> {
        match self.mode {
            TaskExecutionIdentityMode::Enforce => None,
            TaskExecutionIdentityMode::LogOnly => Some(&self.identity),
        }
    }

    fn on_denied(&self, request: &DatasetOperationRequest, denial: &DatasetOperationDenial) {
        use DatasetOperationDenialReason as R;

        let operation: &'static str = (&request.operation).into();
        let reason: &'static str = denial.reason.into();
        let mode: &'static str = self.mode.into();
        tracing::warn!(
            task_id = %self.task_id,
            task_kind = %self.task_kind,
            identity = ?self.identity,
            operation,
            target = %request.target,
            dataset = %denial.dataset,
            permission = %denial.permission,
            reason,
            mode,
            "The identity of a task was denied a dataset operation"
        );

        match denial.reason {
            // Nobody could run the task
            R::Missing => {}
            R::Hidden | R::PermissionMissing => self.metrics.on_denied(&self.task_kind, self.mode),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use kamu_datasets::{DatasetOperation, DatasetPermission};
    use pretty_assertions::assert_eq;
    use uuid::Uuid;

    use super::*;

    #[test]
    fn test_a_missing_dataset_is_not_counted_as_a_denial() {
        use DatasetOperationDenialReason as R;

        let mode = TaskExecutionIdentityMode::Enforce;
        let target = odf::metadata::testing::handle(&"alice", &"foo", odf::DatasetKind::Root);
        let request = DatasetOperationRequest::new(target.clone(), DatasetOperation::Compaction);

        for (reason, expected) in [(R::Missing, 0), (R::Hidden, 1), (R::PermissionMissing, 1)] {
            let auditor = TaskDatasetOperationAuditor {
                task_id: ResourceID::new(Uuid::nil()),
                task_kind: TaskKind::try_new("Compaction").unwrap(),
                identity: Principal::new_test(),
                mode,
                metrics: Arc::new(TaskWorkerMetrics::new()),
            };

            auditor.on_denied(
                &request,
                &DatasetOperationDenial {
                    dataset: target.clone(),
                    permission: DatasetPermission::Maintain,
                    reason,
                },
            );

            let denials_total = &auditor.metrics.denials_total;
            assert_eq!(
                denials_total
                    .with_label_values(&["Compaction", mode.into()])
                    .get(),
                expected,
                "{reason:?}"
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::{
    DeclarativeResourceState,
    ResourceListColumnDataType,
    ResourceListColumnDefinition,
    ResourceListColumnValue,
    ResourceListColumnValueView,
    ResourceListColumnVisibility,
};

use crate::{TaskLifecycleConditions, TaskResourceState};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The columns a listing of tasks shows beside the generic ones
pub struct TaskListColumns {}

impl TaskListColumns {
    pub const DEFINITIONS: &'static [ResourceListColumnDefinition] = {
        use ResourceListColumnDataType::{DateTime, String};

        &[
            Self::column("kind", "Kind", String),
            Self::column("target", "Target", String),
            Self::column("taskStatus", "Status", String),
            Self::column("outcome", "Outcome", String),
            Self::column("createdAt", "Created", DateTime),
            Self::wide_column("startedAt", "Started", DateTime),
            Self::column("finishedAt", "Finished", DateTime),
            Self::wide_column("error", "Error", String),
        ]
    };

    const fn column(
        key: &'static str,
        header: &'static str,
        data_type: ResourceListColumnDataType,
    ) -> ResourceListColumnDefinition {
        ResourceListColumnDefinition {
            key,
            header,
            data_type,
            visibility: ResourceListColumnVisibility::Default,
        }
    }

    const fn wide_column(
        key: &'static str,
        header: &'static str,
        data_type: ResourceListColumnDataType,
    ) -> ResourceListColumnDefinition {
        ResourceListColumnDefinition {
            visibility: ResourceListColumnVisibility::WideOnly,
            ..Self::column(key, header, data_type)
        }
    }

    const MAX_ERROR_CHARS: usize = 100;

    /// A column without a value is left out. Conditions that do not decode
    /// leave theirs out too, so that one task does not fail a whole listing.
    pub fn values(state: &TaskResourceState) -> Vec<ResourceListColumnValueView> {
        let string = |value: &str| ResourceListColumnValue::String(value.to_string());
        let target = state
            .spec()
            .target()
            .map(|target| format!("{}/{}", target.account.name, target.name));

        let mut values = vec![
            ("kind", Some(string(state.spec().task_kind().as_ref()))),
            ("target", target.map(ResourceListColumnValue::String)),
            (
                "createdAt",
                Some(ResourceListColumnValue::DateTime(
                    state.headers().created_at,
                )),
            ),
        ];

        match TaskLifecycleConditions::read(&state.status().conditions) {
            Ok(conditions) => {
                let outcome = conditions.outcome.as_ref();
                let time = |time: Option<_>| time.map(ResourceListColumnValue::DateTime);
                values.extend([
                    (
                        "taskStatus",
                        Some(string(Self::status_name(conditions.status))),
                    ),
                    (
                        "outcome",
                        outcome.map(|outcome| string(Self::outcome_name(outcome))),
                    ),
                    ("startedAt", time(conditions.timing.started_at)),
                    ("finishedAt", time(conditions.timing.finished_at)),
                    (
                        "error",
                        outcome
                            .and_then(Self::describe_failure)
                            .map(ResourceListColumnValue::String),
                    ),
                ]);
            }
            Err(err) => {
                tracing::warn!(
                    error = ?err,
                    error_msg = %err,
                    task = %state.headers().id,
                    "Conditions of a listed task do not decode",
                );
            }
        }

        values
            .into_iter()
            .filter_map(|(key, value)| {
                Some(ResourceListColumnValueView {
                    key: key.to_string(),
                    value: value?,
                })
            })
            .collect()
    }

    fn status_name(status: odf::metadata::tasks::TaskStatus) -> &'static str {
        use odf::metadata::tasks::TaskStatus as S;

        match status {
            S::Pending => "Pending",
            S::Queued => "Queued",
            S::Running => "Running",
            S::Finished => "Finished",
        }
    }

    fn outcome_name(outcome: &odf::metadata::tasks::TaskOutcome) -> &'static str {
        use odf::metadata::tasks::TaskOutcome as O;

        match outcome {
            O::Success(_) => "Success",
            O::Failed(_) => "Failed",
            O::NoOp(_) => "NoOp",
            O::Cancelled(_) => "Cancelled",
        }
    }

    /// See [`crate::TaskErrorPayload::KIND`]
    fn error_kind(error: &odf::metadata::tasks::TaskError) -> Option<&str> {
        error
            .entries
            .get("kind")
            .and_then(serde_json::Value::as_str)
    }

    /// The failure on one short line
    fn describe_failure(outcome: &odf::metadata::tasks::TaskOutcome) -> Option<String> {
        let odf::metadata::tasks::TaskOutcome::Failed(odf::metadata::tasks::TaskOutcomeFailed {
            message,
            error,
            ..
        }) = outcome
        else {
            return None;
        };

        let message = message.split_whitespace().collect::<Vec<_>>().join(" ");
        let line = match error.as_ref().and_then(Self::error_kind) {
            Some(kind) => format!("{kind}: {message}"),
            None => message,
        };

        if line.chars().count() <= Self::MAX_ERROR_CHARS {
            return Some(line);
        }
        let cut = line.chars().take(Self::MAX_ERROR_CHARS - 1);
        Some(cut.chain(['…']).collect())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn test_a_failure_takes_one_short_line() {
        let describe = |message: &str| {
            TaskListColumns::describe_failure(&odf::metadata::tasks::TaskOutcome::Failed(
                odf::metadata::tasks::TaskOutcomeFailed {
                    message: message.to_string(),
                    recoverable: false,
                    error: None,
                },
            ))
            .unwrap()
        };

        assert_eq!(
            describe("query failed:\n  no column"),
            "query failed: no column"
        );
        assert_eq!(describe(&"é".repeat(100)), "é".repeat(100));
        assert_eq!(describe(&"é".repeat(101)), format!("{}…", "é".repeat(99)));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

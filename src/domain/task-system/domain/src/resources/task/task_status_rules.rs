// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::{ResourceConditions, ResourceStatus, ResourceStatusChangeRejectedError};
use odf::metadata::resources::ResourceConditionType;
use odf::metadata::tasks::{TaskOutcome, TaskStatus};

use crate::{TaskExecutionIdentity, TaskTiming};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The invariants of a task's status, checked on every condition patch.
/// Schema validation accepts any valid value and the status generation only
/// orders writes, so this is what keeps a finished task finished.
pub struct TaskStatusRules;

impl TaskStatusRules {
    pub fn validate(
        old: &ResourceStatus,
        new: &ResourceStatus,
    ) -> Result<(), ResourceStatusChangeRejectedError> {
        let old_status =
            Self::decode::<TaskStatus>(&old.conditions)?.unwrap_or(TaskStatus::Pending);
        let Some(new_status) = Self::decode::<TaskStatus>(&new.conditions)? else {
            return Err(Self::rejected("TaskStatus is required"));
        };
        if !Self::is_allowed_transition(old_status, new_status) {
            return Err(Self::rejected(format!(
                "TaskStatus cannot move from {old_status:?} to {new_status:?}"
            )));
        }

        let old_outcome = Self::decode::<TaskOutcome>(&old.conditions)?;
        let new_outcome = Self::decode::<TaskOutcome>(&new.conditions)?;
        if (new_status == TaskStatus::Finished) != new_outcome.is_some() {
            return Err(Self::rejected(
                "TaskOutcome is recorded exactly when TaskStatus becomes Finished",
            ));
        }
        Self::ensure_unchanged_once_set("TaskOutcome", old_outcome.as_ref(), new_outcome.as_ref())?;
        Self::ensure_unchanged_once_set(
            "TaskExecutionIdentity",
            Self::decode::<TaskExecutionIdentity>(&old.conditions)?.as_ref(),
            Self::decode::<TaskExecutionIdentity>(&new.conditions)?.as_ref(),
        )?;

        let old_timing = Self::decode::<TaskTiming>(&old.conditions)?.unwrap_or_default();
        let new_timing = Self::decode::<TaskTiming>(&new.conditions)?.unwrap_or_default();
        let rewritten = old_timing.rewritten_fields(&new_timing);
        if !rewritten.is_empty() {
            return Err(Self::rejected(format!(
                "TaskTiming {} cannot change once set",
                rewritten.join(", ")
            )));
        }
        if new_timing != old_timing && new_status == old_status {
            return Err(Self::rejected(
                "TaskTiming changes only with the TaskStatus transition it records",
            ));
        }

        Ok(())
    }

    /// The transitions of a task's lifecycle; writing the same status again is
    /// not a transition
    fn is_allowed_transition(from: TaskStatus, to: TaskStatus) -> bool {
        use TaskStatus::{Finished, Pending, Queued, Running};

        from == to
            || match from {
                Pending => matches!(to, Queued | Finished),
                Queued => matches!(to, Running | Finished),
                Running => matches!(to, Queued | Finished),
                Finished => false,
            }
    }

    fn ensure_unchanged_once_set<C: PartialEq>(
        condition: &str,
        old: Option<&C>,
        new: Option<&C>,
    ) -> Result<(), ResourceStatusChangeRejectedError> {
        if old.is_some() && old != new {
            return Err(Self::rejected(format!(
                "{condition} cannot change once set"
            )));
        }
        Ok(())
    }

    fn decode<C: ResourceConditionType>(
        conditions: &ResourceConditions,
    ) -> Result<Option<C>, ResourceStatusChangeRejectedError> {
        conditions
            .get::<C>()
            .transpose()
            .map_err(|err| Self::rejected(format!("{} does not decode: {err}", C::type_uri_str())))
    }

    fn rejected(reason: impl Into<String>) -> ResourceStatusChangeRejectedError {
        ResourceStatusChangeRejectedError::new(reason)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use TaskStatus::{Finished, Pending, Queued, Running};
    use chrono::{DateTime, TimeZone, Utc};
    use kamu_resources::new_pending_resource_status;
    use odf::metadata::tasks::{TaskOutcome, TaskOutcomeCancelled, TaskOutcomeNoOp, TaskStatus};

    use super::*;

    fn at(minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 0, minute, 0).unwrap()
    }

    struct Status {
        status: Option<TaskStatus>,
        outcome: Option<TaskOutcome>,
        timing: Option<TaskTiming>,
    }

    impl Status {
        fn of(status: TaskStatus) -> Self {
            Self {
                status: Some(status),
                outcome: (status == Finished).then_some(TaskOutcome::NoOp(TaskOutcomeNoOp {})),
                timing: None,
            }
        }

        fn outcome(mut self, outcome: Option<TaskOutcome>) -> Self {
            self.outcome = outcome;
            self
        }

        fn timing(mut self, timing: TaskTiming) -> Self {
            self.timing = Some(timing);
            self
        }

        fn build(self) -> ResourceStatus {
            let mut status = new_pending_resource_status();
            let conditions = &mut status.conditions;
            if let Some(task_status) = self.status {
                conditions.set(task_status);
            }
            if let Some(outcome) = self.outcome {
                conditions.set(outcome);
            }
            if let Some(timing) = self.timing {
                conditions.set(timing);
            }
            status
        }
    }

    fn check(old: Status, new: Status) -> Result<(), String> {
        TaskStatusRules::validate(&old.build(), &new.build()).map_err(|err| err.reason)
    }

    #[test]
    fn test_task_status_moves_only_along_the_lifecycle() {
        let allowed = [
            (Pending, Queued),
            (Pending, Finished),
            (Queued, Running),
            (Queued, Finished),
            (Running, Queued),
            (Running, Finished),
        ];
        let all = [Pending, Queued, Running, Finished];

        for from in all {
            for to in all {
                let expected = from == to || allowed.contains(&(from, to));
                assert_eq!(
                    check(Status::of(from), Status::of(to)).is_ok(),
                    expected,
                    "{from:?} -> {to:?}"
                );
            }
        }
    }

    #[test]
    fn test_task_status_is_required() {
        let new = Status {
            status: None,
            outcome: None,
            timing: None,
        };
        assert_eq!(
            check(Status::of(Pending), new),
            Err("TaskStatus is required".to_string())
        );
    }

    #[test]
    fn test_outcome_is_recorded_exactly_when_finished() {
        let expected =
            Err("TaskOutcome is recorded exactly when TaskStatus becomes Finished".to_string());
        assert_eq!(
            check(Status::of(Running), Status::of(Finished).outcome(None)),
            expected
        );
        assert_eq!(
            check(
                Status::of(Running),
                Status::of(Running).outcome(Some(TaskOutcome::NoOp(TaskOutcomeNoOp {})))
            ),
            expected
        );
    }

    #[test]
    fn test_outcome_never_changes_once_recorded() {
        assert_eq!(
            check(
                Status::of(Finished),
                Status::of(Finished).outcome(Some(TaskOutcome::Cancelled(TaskOutcomeCancelled {})))
            ),
            Err("TaskOutcome cannot change once set".to_string())
        );
    }

    #[test]
    fn test_execution_identity_never_changes_once_set() {
        let identity = |name: &str| TaskExecutionIdentity {
            principal: odf::metadata::auth::PrincipalHandle {
                account: None,
                r#type: odf::metadata::auth::User::type_uri().clone(),
                id: odf::metadata::resources::ResourceID::new(uuid::Uuid::from_u128(1)),
                did: None,
                name: odf::metadata::resources::ResourceName::new_unchecked(name),
            },
        };
        let mut old = Status::of(Queued).build();
        old.conditions.set(identity("alice"));
        let mut new = Status::of(Queued).build();
        new.conditions.set(identity("bob"));

        assert_eq!(
            TaskStatusRules::validate(&old, &new).map_err(|err| err.reason),
            Err("TaskExecutionIdentity cannot change once set".to_string())
        );
    }

    #[test]
    fn test_timing_is_written_once_and_only_with_a_transition() {
        let queued = TaskTiming {
            queued_at: Some(at(1)),
            ..Default::default()
        };
        let started = TaskTiming {
            started_at: Some(at(2)),
            ..queued.clone()
        };

        assert_eq!(
            check(
                Status::of(Pending),
                Status::of(Queued).timing(queued.clone())
            ),
            Ok(())
        );
        assert_eq!(
            check(
                Status::of(Queued).timing(queued.clone()),
                Status::of(Running).timing(started.clone())
            ),
            Ok(())
        );
        assert_eq!(
            check(
                Status::of(Queued).timing(queued.clone()),
                Status::of(Queued).timing(started.clone())
            ),
            Err("TaskTiming changes only with the TaskStatus transition it records".to_string())
        );
        assert_eq!(
            check(
                Status::of(Running).timing(started),
                Status::of(Queued).timing(TaskTiming {
                    queued_at: Some(at(3)),
                    ..Default::default()
                })
            ),
            Err("TaskTiming queuedAt, startedAt cannot change once set".to_string())
        );
    }
}

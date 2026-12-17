// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::{ResourceConditions, ResourceStatus, ResourceStatusChangeRejectedError};

use crate::{TaskExecutionIdentity, TaskTiming};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The invariants of a task's status, checked on every condition patch.
/// Schema validation accepts any valid value and the status generation only
/// orders writes, so this is what keeps a finished task finished.
pub(crate) struct TaskStatusRules;

impl TaskStatusRules {
    pub fn validate(
        old: &ResourceStatus,
        new: &ResourceStatus,
    ) -> Result<(), ResourceStatusChangeRejectedError> {
        let old_status = Self::decode::<odf::metadata::tasks::TaskStatus>(&old.conditions)?
            .unwrap_or(odf::metadata::tasks::TaskStatus::Pending);
        let Some(new_status) = Self::decode::<odf::metadata::tasks::TaskStatus>(&new.conditions)?
        else {
            return Err(Self::rejected("TaskStatus is required"));
        };
        if !Self::is_allowed_transition(old_status, new_status) {
            return Err(Self::rejected(format!(
                "TaskStatus cannot move from {} to {}",
                <&str>::from(old_status),
                <&str>::from(new_status)
            )));
        }

        let old_outcome = Self::decode::<odf::metadata::tasks::TaskOutcome>(&old.conditions)?;
        let new_outcome = Self::decode::<odf::metadata::tasks::TaskOutcome>(&new.conditions)?;
        if (new_status == odf::metadata::tasks::TaskStatus::Finished) != new_outcome.is_some() {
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
        Self::check_timing_transitions((old_status, &old_timing), (new_status, &new_timing))?;

        Ok(())
    }

    /// `queuedAt`, `startedAt` and `finishedAt` are recorded by the first
    /// transition into `Queued`, `Running` and `Finished`, and by no other
    /// change. `cancellationRequestedAt` is recorded only by the transition
    /// into `Finished`, whose writer sees whether deletion was requested before
    /// the task finished.
    fn check_timing_transitions(
        (old_status, old_timing): (odf::metadata::tasks::TaskStatus, &TaskTiming),
        (new_status, new_timing): (odf::metadata::tasks::TaskStatus, &TaskTiming),
    ) -> Result<(), ResourceStatusChangeRejectedError> {
        use odf::metadata::tasks::TaskStatus::{Finished, Queued, Running};

        let recorded_by_transition = [
            (
                "queuedAt",
                Queued,
                old_timing.queued_at,
                new_timing.queued_at,
            ),
            (
                "startedAt",
                Running,
                old_timing.started_at,
                new_timing.started_at,
            ),
            (
                "finishedAt",
                Finished,
                old_timing.finished_at,
                new_timing.finished_at,
            ),
        ];
        for (field, status, old, new) in recorded_by_transition {
            let entering = new_status == status && old_status != status;
            let status: &str = status.into();
            if old.is_none() && new.is_some() && !entering {
                return Err(Self::rejected(format!(
                    "TaskTiming {field} is recorded only when TaskStatus becomes {status}"
                )));
            }
            if entering && new.is_none() {
                return Err(Self::rejected(format!(
                    "TaskStatus {status} needs TaskTiming {field}"
                )));
            }
        }

        let entering_finished = new_status == Finished && old_status != Finished;
        if old_timing.cancellation_requested_at.is_none()
            && new_timing.cancellation_requested_at.is_some()
            && !entering_finished
        {
            return Err(Self::rejected(
                "TaskTiming cancellationRequestedAt is recorded only when TaskStatus becomes \
                 Finished",
            ));
        }

        Ok(())
    }

    /// The transitions of a task's lifecycle; writing the same status again is
    /// not a transition
    fn is_allowed_transition(
        from: odf::metadata::tasks::TaskStatus,
        to: odf::metadata::tasks::TaskStatus,
    ) -> bool {
        use odf::metadata::tasks::TaskStatus::{Finished, Pending, Queued, Running};

        from == to
            || match from {
                Pending => match to {
                    Queued | Finished => true,
                    Pending | Running => false,
                },
                Queued => match to {
                    Running | Finished => true,
                    Pending | Queued => false,
                },
                Running => match to {
                    Queued | Finished => true,
                    Pending | Running => false,
                },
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

    fn decode<C: odf::metadata::resources::ResourceConditionType>(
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
    use chrono::{DateTime, TimeZone, Utc};
    use kamu_resources::new_pending_resource_status;
    use odf::metadata::tasks::TaskStatus::{Finished, Pending, Queued, Running};
    use uuid::Uuid;

    use super::*;

    fn at(minute: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 1, 1, 0, minute, 0).unwrap()
    }

    struct Status {
        status: Option<odf::metadata::tasks::TaskStatus>,
        outcome: Option<odf::metadata::tasks::TaskOutcome>,
        timing: Option<TaskTiming>,
    }

    impl Status {
        fn of(status: odf::metadata::tasks::TaskStatus) -> Self {
            Self {
                status: Some(status),
                outcome: (status == Finished).then_some(odf::metadata::tasks::TaskOutcome::NoOp(
                    odf::metadata::tasks::TaskOutcomeNoOp {},
                )),
                timing: None,
            }
        }

        fn outcome(mut self, outcome: Option<odf::metadata::tasks::TaskOutcome>) -> Self {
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

    /// The timing a task in `status` has after the usual way there
    fn history(status: odf::metadata::tasks::TaskStatus) -> TaskTiming {
        match status {
            Pending => TaskTiming::default(),
            Queued => entering(history(Pending), Queued),
            Running => entering(history(Queued), Running),
            Finished => entering(history(Running), Finished),
        }
    }

    /// `timing` with the field recorded by entering `status`
    fn entering(mut timing: TaskTiming, status: odf::metadata::tasks::TaskStatus) -> TaskTiming {
        match status {
            Pending => {}
            Queued => {
                timing.queued_at.get_or_insert(at(1));
            }
            Running => {
                timing.started_at.get_or_insert(at(2));
            }
            Finished => {
                timing.finished_at.get_or_insert(at(3));
            }
        }
        timing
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
                let old_timing = history(from);
                let new_timing = if from == to {
                    old_timing.clone()
                } else {
                    entering(old_timing.clone(), to)
                };
                assert_eq!(
                    check(
                        Status::of(from).timing(old_timing),
                        Status::of(to).timing(new_timing)
                    )
                    .is_ok(),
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
                Status::of(Running).outcome(Some(odf::metadata::tasks::TaskOutcome::NoOp(
                    odf::metadata::tasks::TaskOutcomeNoOp {}
                )))
            ),
            expected
        );
    }

    #[test]
    fn test_outcome_never_changes_once_recorded() {
        assert_eq!(
            check(
                Status::of(Finished),
                Status::of(Finished).outcome(Some(odf::metadata::tasks::TaskOutcome::Cancelled(
                    odf::metadata::tasks::TaskOutcomeCancelled {}
                )))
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
                id: odf::metadata::resources::ResourceID::new(Uuid::from_u128(1)),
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
    fn test_each_timestamp_is_recorded_by_its_own_transition() {
        let queued = history(Queued);
        let started = history(Running);
        let cases = [
            (
                Status::of(Pending),
                Status::of(Queued).timing(queued.clone()),
                Ok(()),
            ),
            (
                Status::of(Queued).timing(queued.clone()),
                Status::of(Running).timing(started.clone()),
                Ok(()),
            ),
            (
                Status::of(Running).timing(started.clone()),
                Status::of(Queued).timing(started.clone()),
                Ok(()),
            ),
            (
                Status::of(Pending),
                Status::of(Queued).timing(TaskTiming {
                    finished_at: Some(at(3)),
                    ..Default::default()
                }),
                Err("TaskStatus Queued needs TaskTiming queuedAt"),
            ),
            (
                Status::of(Pending),
                Status::of(Queued).timing(TaskTiming {
                    finished_at: Some(at(3)),
                    ..queued.clone()
                }),
                Err("TaskTiming finishedAt is recorded only when TaskStatus becomes Finished"),
            ),
            (
                Status::of(Queued).timing(queued.clone()),
                Status::of(Queued).timing(started.clone()),
                Err("TaskTiming startedAt is recorded only when TaskStatus becomes Running"),
            ),
            (
                Status::of(Running).timing(started.clone()),
                Status::of(Finished).timing(started.clone()),
                Err("TaskStatus Finished needs TaskTiming finishedAt"),
            ),
            (
                Status::of(Running).timing(started.clone()),
                Status::of(Queued).timing(TaskTiming {
                    queued_at: Some(at(4)),
                    ..Default::default()
                }),
                Err("TaskTiming queuedAt, startedAt cannot change once set"),
            ),
        ];

        for (old, new, expected) in cases {
            assert_eq!(check(old, new), expected.map_err(str::to_string));
        }
    }

    #[test]
    fn test_a_cancellation_request_is_recorded_by_the_finishing_transition() {
        let requested = |timing: TaskTiming| TaskTiming {
            cancellation_requested_at: Some(at(5)),
            ..timing
        };
        let expected = Err(
            "TaskTiming cancellationRequestedAt is recorded only when TaskStatus becomes Finished"
                .to_string(),
        );

        assert_eq!(
            check(
                Status::of(Running).timing(history(Running)),
                Status::of(Finished).timing(requested(history(Finished)))
            ),
            Ok(())
        );
        assert_eq!(
            check(
                Status::of(Pending),
                Status::of(Finished).timing(requested(entering(history(Pending), Finished)))
            ),
            Ok(())
        );
        assert_eq!(
            check(
                Status::of(Running).timing(history(Running)),
                Status::of(Running).timing(requested(history(Running)))
            ),
            expected
        );
        assert_eq!(
            check(
                Status::of(Finished).timing(history(Finished)),
                Status::of(Finished).timing(requested(history(Finished)))
            ),
            expected
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::time::Duration;

use chrono::TimeDelta;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// When a delivery is sent again within its task, by the `retryPolicy` of the
/// task
#[derive(Debug, Clone)]
pub(crate) struct WebhookRetrySchedule {
    max_attempts: u32,
    min_delay: Duration,
    maybe_backoff: Option<odf::metadata::flows::RetryBackoff>,
}

impl WebhookRetrySchedule {
    /// The first failure ends the task unless the policy allows more
    const DEFAULT_MAX_ATTEMPTS: u32 = 1;

    pub(crate) fn new(maybe_policy: Option<&odf::metadata::flows::RetryPolicy>) -> Self {
        Self {
            max_attempts: maybe_policy
                .and_then(|policy| policy.max_attempts)
                .unwrap_or(Self::DEFAULT_MAX_ATTEMPTS),
            min_delay: maybe_policy
                .and_then(|policy| policy.min_delay)
                .map(Into::into)
                .unwrap_or_default(),
            maybe_backoff: maybe_policy.and_then(|policy| policy.backoff),
        }
    }

    /// How long to wait after the given number of failed attempts; `None` when
    /// that was the last one
    pub(crate) fn delay_after(&self, failed_attempts: u32) -> Option<TimeDelta> {
        use odf::metadata::flows::RetryBackoff;

        if failed_attempts >= self.max_attempts {
            return None;
        }
        let factor = match self.maybe_backoff {
            None => 1,
            Some(RetryBackoff::Linear) => failed_attempts,
            Some(RetryBackoff::Exponential) => {
                2_u32.saturating_pow(failed_attempts.saturating_sub(1))
            }
        };
        let delay = self.min_delay.saturating_mul(factor);
        Some(TimeDelta::from_std(delay).unwrap_or(TimeDelta::MAX))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use odf::metadata::flows::{RetryBackoff, RetryPolicy};
    use pretty_assertions::assert_eq;

    use super::*;

    fn delays(policy: &RetryPolicy) -> Vec<Option<i64>> {
        let schedule = WebhookRetrySchedule::new(Some(policy));
        (1..=4)
            .map(|failed_attempts| {
                schedule
                    .delay_after(failed_attempts)
                    .map(|delay| delay.num_seconds())
            })
            .collect()
    }

    #[test]
    fn test_delays_follow_the_policy() {
        let policy = |backoff| RetryPolicy {
            max_attempts: Some(4),
            min_delay: Some(Duration::from_secs(10).into()),
            backoff,
        };

        assert_eq!(delays(&policy(None)), [Some(10), Some(10), Some(10), None]);
        assert_eq!(
            delays(&policy(Some(RetryBackoff::Linear))),
            [Some(10), Some(20), Some(30), None]
        );
        assert_eq!(
            delays(&policy(Some(RetryBackoff::Exponential))),
            [Some(10), Some(20), Some(40), None]
        );
    }

    #[test]
    fn test_a_policy_may_leave_everything_out() {
        let no_delay = RetryPolicy {
            max_attempts: Some(2),
            min_delay: None,
            backoff: Some(RetryBackoff::Exponential),
        };
        assert_eq!(delays(&no_delay), [Some(0), None, None, None]);

        assert_eq!(WebhookRetrySchedule::new(None).delay_after(1), None);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

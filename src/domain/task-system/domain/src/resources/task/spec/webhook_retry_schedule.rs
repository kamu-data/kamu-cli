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
use retry_backoff::{RetryBackoff, RetryBackoffType};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// When a delivery is sent again within its task, by the `retryPolicy` of the
/// task
#[derive(Debug, Clone)]
pub struct WebhookRetrySchedule {
    max_attempts: u32,
    backoff: RetryBackoff,
}

impl WebhookRetrySchedule {
    /// The first failure ends the task unless the policy allows more
    const DEFAULT_MAX_ATTEMPTS: u32 = 1;

    /// A waiting delivery holds a worker slot, which deliveries of every
    /// account share
    pub(crate) const MAX_ATTEMPTS: u32 = 10;
    pub(crate) const MAX_TOTAL_DELAY: Duration = Duration::from_mins(1);

    pub fn new(maybe_policy: Option<&odf::metadata::flows::RetryPolicy>) -> Self {
        Self {
            max_attempts: maybe_policy
                .and_then(|policy| policy.max_attempts)
                .unwrap_or(Self::DEFAULT_MAX_ATTEMPTS),
            backoff: RetryBackoff {
                backoff_type: match maybe_policy.and_then(|policy| policy.backoff) {
                    None => RetryBackoffType::Fixed,
                    Some(odf::metadata::flows::RetryBackoff::Linear) => RetryBackoffType::Linear,
                    Some(odf::metadata::flows::RetryBackoff::Exponential) => {
                        RetryBackoffType::Exponential
                    }
                },
                min_delay: maybe_policy
                    .and_then(|policy| policy.min_delay)
                    .map(Into::into)
                    .unwrap_or_default(),
                max_delay: None,
            },
        }
    }

    /// How long to wait after the given number of failed attempts; `None` when
    /// that was the last one
    pub fn delay_after(&self, failed_attempts: u32) -> Option<TimeDelta> {
        if failed_attempts >= self.max_attempts {
            return None;
        }
        Some(TimeDelta::from_std(self.backoff.delay(failed_attempts)).unwrap_or(TimeDelta::MAX))
    }

    /// Whether the policy keeps to [`Self::MAX_ATTEMPTS`], and to
    /// [`Self::MAX_TOTAL_DELAY`] over all its retries
    pub(crate) fn is_within_limits(&self) -> bool {
        self.max_attempts <= Self::MAX_ATTEMPTS
            && (1..self.max_attempts)
                .map(|failed_attempts| self.backoff.delay(failed_attempts))
                .fold(Duration::ZERO, Duration::saturating_add)
                <= Self::MAX_TOTAL_DELAY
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
    fn test_limits_cover_the_attempts_and_the_sum_of_the_delays() {
        let is_within_limits = |max_attempts, min_delay, backoff| {
            WebhookRetrySchedule::new(Some(&RetryPolicy {
                max_attempts: Some(max_attempts),
                min_delay: Some(Duration::from_secs(min_delay).into()),
                backoff,
            }))
            .is_within_limits()
        };

        for (max_attempts, min_delay, backoff, expected) in [
            (10, 0, None, true),
            (11, 0, None, false),
            (u32::MAX, 0, None, false),
            (4, 20, None, true),
            (4, 21, None, false),
            // 10 + 20 + 30, then 40 more
            (4, 10, Some(RetryBackoff::Linear), true),
            (5, 10, Some(RetryBackoff::Linear), false),
            // 8 + 16 + 32, then 64 more
            (4, 8, Some(RetryBackoff::Exponential), true),
            (5, 8, Some(RetryBackoff::Exponential), false),
            (10, u64::MAX, Some(RetryBackoff::Exponential), false),
            // Never waited for
            (1, 3600, None, true),
        ] {
            assert_eq!(
                is_within_limits(max_attempts, min_delay, backoff),
                expected,
                "{max_attempts}, {min_delay}, {backoff:?}"
            );
        }
        assert!(WebhookRetrySchedule::new(None).is_within_limits());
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

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::ops::ControlFlow;
use std::time::Duration;

use tokio::time::{Instant, sleep_until, timeout_at};

use crate::CLIError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a command follows with a [`PollingWatch`]: how to read it, what to do
/// with each reading, and when there is nothing more to wait for
#[async_trait::async_trait]
pub trait Watched: Send {
    type Reading: Send;

    async fn read(&self) -> Result<Self::Reading, CLIError>;

    /// Reports what is new in the reading. Breaks to end the watch.
    fn observe(&mut self, reading: Self::Reading) -> Result<ControlFlow<()>, CLIError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reads something over and over, until it is done or the time is up.
///
/// The command makes the first reading itself, so that it fails on a wrong
/// request; a watch skips the readings that fail, as a server may be back by the
/// next one. A watch holds no transaction between the readings, and must not be
/// run inside one.
#[derive(Debug, Clone, Copy)]
pub struct PollingWatch {
    interval: Duration,
    deadline: Option<Instant>,
}

impl PollingWatch {
    const DEFAULT_INTERVAL: Duration = Duration::from_secs(1);

    /// Keeps the deadline within what an [`Instant`] can hold
    pub const MAX_TIMEOUT: Duration = Duration::from_hours(24 * 365);

    /// For what has no end of its own, such as a listing followed until the user
    /// interrupts it
    pub fn unbounded() -> Self {
        Self {
            interval: Self::DEFAULT_INTERVAL,
            deadline: None,
        }
    }

    /// `timeout` is at most [`Self::MAX_TIMEOUT`], which the parser of the
    /// command's option checks before the command changes anything
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            deadline: Some(Instant::now() + timeout),
            ..Self::unbounded()
        }
    }

    /// Returns once `watched` is done or the time is up; `watched` knows which.
    /// Fails only if it can't report a reading.
    pub async fn run(self, watched: &mut impl Watched) -> Result<(), CLIError> {
        while self
            .deadline
            .is_none_or(|deadline| Instant::now() < deadline)
        {
            let next_reading_at = Instant::now() + self.interval;
            sleep_until(
                self.deadline
                    .map_or(next_reading_at, |deadline| deadline.min(next_reading_at)),
            )
            .await;

            let Some(reading) = self.read(watched).await else {
                continue;
            };
            if watched.observe(reading)?.is_break() {
                break;
            }
        }
        Ok(())
    }

    /// The last reading starts at the deadline, so a reading may end up to an
    /// interval after it
    async fn read<W: Watched>(&self, watched: &W) -> Option<W::Reading> {
        let reading = match self.deadline {
            Some(deadline) => timeout_at(deadline + self.interval, watched.read()).await,
            None => Ok(watched.read().await),
        };
        match reading {
            Ok(Ok(reading)) => Some(reading),
            Ok(Err(err)) => {
                tracing::warn!(error = ?err, error_msg = %err, "Skipped a failed reading of a watch");
                None
            }
            Err(_) => {
                tracing::warn!("The last reading of a watch took too long");
                None
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use internal_error::InternalError;
    use pretty_assertions::assert_eq;

    use super::*;

    /// Counts its readings, and fails the second one
    #[derive(Default)]
    struct Countdown {
        readings: AtomicU64,
        observed: Vec<u64>,
        done_at: Option<u64>,
        reading_takes: Duration,
    }

    #[async_trait::async_trait]
    impl Watched for Countdown {
        type Reading = u64;

        async fn read(&self) -> Result<u64, CLIError> {
            tokio::time::sleep(self.reading_takes).await;
            match self.readings.fetch_add(1, Ordering::Relaxed) + 1 {
                2 => Err(InternalError::new("Server is restarting").into()),
                reading => Ok(reading),
            }
        }

        fn observe(&mut self, reading: u64) -> Result<ControlFlow<()>, CLIError> {
            self.observed.push(reading);
            Ok(if self.done_at == Some(reading) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        }
    }

    async fn watch(watch: PollingWatch, mut watched: Countdown) -> (Vec<u64>, Duration) {
        let started_at = Instant::now();
        watch.run(&mut watched).await.unwrap();
        (watched.observed, started_at.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn test_ends_when_done_despite_a_failed_reading() {
        let until_4 = || Countdown {
            done_at: Some(4),
            ..Countdown::default()
        };
        let expected = (vec![1, 3, 4], Duration::from_secs(4));

        assert_eq!(watch(PollingWatch::unbounded(), until_4()).await, expected);
        let minute = PollingWatch::with_timeout(Duration::from_mins(1));
        assert_eq!(watch(minute, until_4()).await, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn test_reads_a_last_time_at_the_deadline() {
        for (timeout_ms, expected) in [(0, vec![]), (500, vec![1]), (3500, vec![1, 3, 4])] {
            let timeout = Duration::from_millis(timeout_ms);
            assert_eq!(
                watch(PollingWatch::with_timeout(timeout), Countdown::default()).await,
                (expected, timeout)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_a_reading_that_hangs_does_not_outlive_the_deadline_for_long() {
        let hanging = Countdown {
            reading_takes: Duration::from_hours(1),
            ..Countdown::default()
        };
        assert_eq!(
            watch(PollingWatch::with_timeout(Duration::from_secs(5)), hanging).await,
            (vec![], Duration::from_secs(6))
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

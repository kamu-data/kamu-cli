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

use crate::{CLIError, WatchedReadError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a command follows with a [`PollingWatch`]: how to read it, what to do
/// with each reading, and when there is nothing more to wait for
#[async_trait::async_trait]
pub(crate) trait Watched: Send {
    type Reading: Send;

    async fn read(&mut self) -> Result<Self::Reading, WatchedReadError>;

    /// Reports what is new in the reading. Breaks to end the watch.
    fn observe(&mut self, reading: Self::Reading) -> Result<ControlFlow<()>, CLIError>;

    /// The first failed reading after a successful one. The watch goes on.
    fn report_failing(&mut self, error: &CLIError) {
        eprintln!(
            "{}: {error}. Still trying",
            console::style("Warning").yellow().bold()
        );
    }

    /// The first successful reading after a failed one
    fn report_recovered(&mut self) {
        eprintln!("{}", console::style("Reading again").green().bold());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reads something over and over, until it is done or the time is up.
///
/// The command makes the first reading itself, so that it fails on a wrong
/// request; a watch skips the readings that fail, as a server may be back by the
/// next one, and reports when they start and stop failing. Access refused right
/// after another failure ends it, as waiting does not bring access back. A watch
/// holds no transaction between the readings, and must not be run inside one.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PollingWatch {
    interval: Duration,
    deadline: Option<Instant>,
}

impl PollingWatch {
    const DEFAULT_INTERVAL: Duration = Duration::from_secs(1);

    /// Ends a reading that a server never answers
    const MAX_READING_TIME: Duration = Duration::from_secs(30);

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
    /// Fails if access is refused or a reading can't be reported.
    pub async fn run(self, watched: &mut impl Watched) -> Result<(), CLIError> {
        let mut is_failing = false;
        while self.has_time_left() {
            let next_reading_at = Instant::now() + self.interval;
            sleep_until(
                self.deadline
                    .map_or(next_reading_at, |deadline| deadline.min(next_reading_at)),
            )
            .await;

            let reading = match self.read(watched).await {
                Ok(reading) => reading,
                // Refused once, a target may only have been lost since the
                // reading looked it up
                Err(WatchedReadError::AccessRefused(err)) if is_failing => return Err(err),
                Err(WatchedReadError::AccessRefused(err) | WatchedReadError::Failed(err)) => {
                    tracing::warn!(error = ?err, error_msg = %err, "Skipped a failed reading of a watch");
                    if !is_failing && self.has_time_left() {
                        watched.report_failing(&err);
                    }
                    is_failing = true;
                    continue;
                }
            };
            if is_failing {
                watched.report_recovered();
                is_failing = false;
            }
            if watched.observe(reading)?.is_break() {
                break;
            }
        }
        Ok(())
    }

    fn has_time_left(&self) -> bool {
        self.deadline
            .is_none_or(|deadline| Instant::now() < deadline)
    }

    /// The last reading starts at the deadline, so a reading may end up to an
    /// interval after it
    async fn read<W: Watched>(&self, watched: &mut W) -> Result<W::Reading, WatchedReadError> {
        let longest = Instant::now() + Self::MAX_READING_TIME;
        let read_until = self
            .deadline
            .map_or(longest, |deadline| longest.min(deadline + self.interval));
        timeout_at(read_until, watched.read())
            .await
            .map_err(|_| CLIError::failure(ReadingTimedOutError))?
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
#[error("A reading took too long")]
struct ReadingTimedOutError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use internal_error::InternalError;
    use pretty_assertions::assert_eq;
    use tokio::time::sleep;

    use super::*;

    /// Counts its readings, fails the second and third one, and refuses access
    /// to those given
    #[derive(Default)]
    struct Countdown {
        readings: u64,
        observed: Vec<u64>,
        reports: Vec<&'static str>,
        done_at: Option<u64>,
        reading_takes: Duration,
        refused: Vec<u64>,
    }

    #[async_trait::async_trait]
    impl Watched for Countdown {
        type Reading = u64;

        async fn read(&mut self) -> Result<u64, WatchedReadError> {
            sleep(self.reading_takes).await;
            self.readings += 1;
            match self.readings {
                reading if self.refused.contains(&reading) => Err(WatchedReadError::AccessRefused(
                    CLIError::usage_error("Expired access token"),
                )),
                2 | 3 => Err(InternalError::new("Server is restarting").into()),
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

        fn report_failing(&mut self, _error: &CLIError) {
            self.reports.push("failing");
        }

        fn report_recovered(&mut self) {
            self.reports.push("recovered");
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
        let expected = (vec![1, 4], Duration::from_secs(4));

        assert_eq!(watch(PollingWatch::unbounded(), until_4()).await, expected);
        let minute = PollingWatch::with_timeout(Duration::from_mins(1));
        assert_eq!(watch(minute, until_4()).await, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn test_reports_a_streak_of_failed_readings_once() {
        let mut watched = Countdown {
            done_at: Some(5),
            ..Countdown::default()
        };
        PollingWatch::unbounded().run(&mut watched).await.unwrap();
        assert_eq!(watched.reports, ["failing", "recovered"]);
    }

    #[tokio::test(start_paused = true)]
    async fn test_reads_a_last_time_at_the_deadline() {
        for (timeout_ms, expected) in [(0, vec![]), (500, vec![1]), (3500, vec![1, 4])] {
            let timeout = Duration::from_millis(timeout_ms);
            assert_eq!(
                watch(PollingWatch::with_timeout(timeout), Countdown::default()).await,
                (expected, timeout)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_ends_when_access_is_refused_twice_in_a_row() {
        let mut refused = Countdown {
            refused: vec![5, 7, 8],
            ..Countdown::default()
        };
        let err = PollingWatch::unbounded()
            .run(&mut refused)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "Expired access token");
        assert_eq!(refused.observed, [1, 4, 6]);
    }

    #[tokio::test(start_paused = true)]
    async fn test_reports_a_reading_that_hangs() {
        let mut hanging = Countdown {
            reading_takes: Duration::from_hours(1),
            ..Countdown::default()
        };
        let watch = PollingWatch::with_timeout(Duration::from_mins(5));
        watch.run(&mut hanging).await.unwrap();
        assert_eq!(hanging.reports, ["failing"]);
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

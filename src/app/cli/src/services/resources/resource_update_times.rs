// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, TimeDelta, Utc};
use kamu_resources::ResourceSummaryView;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How far the readings of a watch have come, by the server's clock
pub(crate) struct ResourceUpdateTimes {
    /// `None` in a search of deleted resources only
    live: Option<UpdateTimes>,
    deleted: UpdateTimes,
}

impl ResourceUpdateTimes {
    /// An update is committed some time after the time it carries, so a later
    /// reading may find one older than the newest seen
    const COMMIT_LAG: TimeDelta = TimeDelta::seconds(10);

    /// Readings start at least a second apart, so this many outlast the commit
    /// lag
    const READINGS_IN_COMMIT_LAG: u32 = 10;

    /// `resources` are the newest ones there are at the start
    pub fn starting_with<'a>(
        is_live_read: bool,
        resources: impl IntoIterator<Item = &'a ResourceSummaryView>,
    ) -> Self {
        let mut times = Self {
            live: is_live_read.then(UpdateTimes::default),
            deleted: UpdateTimes::default(),
        };
        times.see(resources);
        for times in times.live.iter_mut().chain([&mut times.deleted]) {
            times.started_at = times.newest;
            times.newest_before = times.newest;
        }
        times
    }

    pub fn see<'a>(&mut self, resources: impl IntoIterator<Item = &'a ResourceSummaryView>) {
        for resource in resources {
            let times = if resource.is_deletion_requested() {
                Some(&mut self.deleted)
            } else {
                self.live.as_mut()
            };
            if let Some(times) = times
                && times.newest < Some(resource.updated_at)
            {
                times.newest = Some(resource.updated_at);
                times.readings_since_newest = 0;
            }
        }
    }

    /// Takes the results of one more reading
    pub fn see_reading(&mut self, resources: &[ResourceSummaryView]) {
        for times in self.live.iter_mut().chain([&mut self.deleted]) {
            times.newest_before = times.newest;
            times.readings_since_newest += 1;
        }
        self.see(resources);
    }

    /// Takes in the times of other targets. A reading of both must have been
    /// made since the other times began: what it did not find, and is older than
    /// either start, is no change
    pub fn merge(&mut self, other: Self) {
        if let (Some(live), Some(other_live)) = (&mut self.live, other.live) {
            live.merge(&other_live);
        }
        self.deleted.merge(&other.deleted);
    }

    pub fn is_live_read(&self) -> bool {
        self.live.is_some()
    }

    /// Where a reading of live resources may stop, if anywhere
    pub fn live_read_until(&self) -> Option<DateTime<Utc>> {
        self.live.as_ref().and_then(UpdateTimes::read_until)
    }

    /// Where a reading of deleted resources may stop, if anywhere
    pub fn deleted_read_until(&self) -> Option<DateTime<Utc>> {
        self.deleted.read_until()
    }

    /// Whether a resource not seen yet was committed after the start. All that
    /// were within the commit lag then have been seen; an older one was left
    /// out of the first listing.
    pub fn is_new(&self, resource: &ResourceSummaryView) -> bool {
        let times = if resource.is_deletion_requested() {
            Some(&self.deleted)
        } else {
            self.live.as_ref()
        };
        times
            .and_then(|times| times.started_at)
            .is_none_or(|started_at| resource.updated_at >= Self::before_commit_lag(started_at))
    }

    pub fn before_commit_lag(time: DateTime<Utc>) -> DateTime<Utc> {
        time - Self::COMMIT_LAG
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
struct UpdateTimes {
    newest: Option<DateTime<Utc>>,
    /// How many readings found nothing newer
    readings_since_newest: u32,
    /// The newest one known when the last reading began. A reading makes several
    /// searches, and what the last one finds may be newer than what the first
    /// one missed, so only this bounds the next reading
    newest_before: Option<DateTime<Utc>>,
    /// The newest one at the start, `None` if there was nothing
    started_at: Option<DateTime<Utc>>,
}

impl UpdateTimes {
    fn read_until(&self) -> Option<DateTime<Utc>> {
        // Nothing up to the newest is left to be committed. Not reading it again
        // matters after a change of many resources at once
        if self.readings_since_newest >= ResourceUpdateTimes::READINGS_IN_COMMIT_LAG {
            return self.newest.map(|newest| newest + TimeDelta::nanoseconds(1));
        }
        self.newest_before
            .map(ResourceUpdateTimes::before_commit_lag)
    }

    fn merge(&mut self, other: &Self) {
        self.newest = self.newest.max(other.newest);
        self.readings_since_newest = self.readings_since_newest.min(other.readings_since_newest);
        self.newest_before = self.newest_before.max(other.newest_before);
        self.started_at = self.started_at.max(other.started_at);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use kamu_adapter_flow_dataset::{
    FLOW_TYPE_DATASET_COMPACT,
    FLOW_TYPE_DATASET_INGEST,
    FLOW_TYPE_DATASET_PUSH,
    FLOW_TYPE_DATASET_RESET,
    FLOW_TYPE_DATASET_RESET_TO_METADATA,
    FLOW_TYPE_DATASET_TRANSFORM,
    FLOW_TYPE_DATASET_VERIFY,
};
use kamu_flow_system::{self as fs};

use crate::prelude::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

simple_scalar!(
    /// Unique identifier of a flow
    FlowID,
    fs::FlowID
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Key moments in the lifecycle of a flow
#[derive(SimpleObject, Debug)]
pub struct FlowTimingRecords {
    /// Initiation time
    pub initiated_at: DateTime<Utc>,

    /// Time when the first attempt's task was scheduled; unset while the flow
    /// waits for activation
    pub first_attempt_scheduled_at: Option<DateTime<Utc>>,

    /// Planned activation time of the next attempt; moved by manual runs,
    /// batching and retries
    pub scheduled_at: Option<DateTime<Utc>>,

    /// Recorded time of last task scheduling
    pub awaiting_executor_since: Option<DateTime<Utc>>,

    /// Recorded start of running (Running state seen at least once)
    pub running_since: Option<DateTime<Utc>>,

    /// Recorded time of finish of the latest task
    pub last_attempt_finished_at: Option<DateTime<Utc>>,

    /// Recorded time of flow completion (success or failure)
    pub completed_at: Option<DateTime<Utc>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Lifecycle status of a flow
#[derive(Enum, Debug, Copy, Clone, Eq, PartialEq)]
#[graphql(remote = "kamu_flow_system::FlowStatus")]
pub enum FlowStatus {
    /// Flow waits for its start condition or for its task to start
    Waiting,
    /// Flow task is running
    Running,
    /// Previous attempt failed and the flow waits for the next one
    Retrying,
    /// Flow has completed with an outcome
    Finished,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Kind of a flow that operates on a dataset
#[derive(Enum, Debug, Copy, Clone, Eq, PartialEq)]
pub enum DatasetFlowType {
    /// Ingests new data into a root dataset
    Ingest,
    /// Runs the transformation of a derivative dataset
    ExecuteTransform,
    /// Compacts data slices of a dataset
    HardCompaction,
    /// Moves the dataset head to an earlier block, by default its seed
    Reset,
    /// Drops the dataset's data while keeping its metadata
    ResetToMetadata,
    /// Checks the integrity of a dataset
    Verify,
    /// Pushes the dataset to a remote one
    Push,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Enum, Copy, Clone, Eq, PartialEq)]
pub enum SystemFlowType {
    GC,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn encode_dataset_flow_type(dataset_flow_type: DatasetFlowType) -> &'static str {
    match dataset_flow_type {
        DatasetFlowType::Ingest => FLOW_TYPE_DATASET_INGEST,
        DatasetFlowType::ExecuteTransform => FLOW_TYPE_DATASET_TRANSFORM,
        DatasetFlowType::HardCompaction => FLOW_TYPE_DATASET_COMPACT,
        DatasetFlowType::Reset => FLOW_TYPE_DATASET_RESET,
        DatasetFlowType::ResetToMetadata => FLOW_TYPE_DATASET_RESET_TO_METADATA,
        DatasetFlowType::Verify => FLOW_TYPE_DATASET_VERIFY,
        DatasetFlowType::Push => FLOW_TYPE_DATASET_PUSH,
    }
}

pub(crate) fn unpack_all_dataset_flow_types() -> Vec<String> {
    vec![
        FLOW_TYPE_DATASET_INGEST.to_string(),
        FLOW_TYPE_DATASET_TRANSFORM.to_string(),
        FLOW_TYPE_DATASET_COMPACT.to_string(),
        FLOW_TYPE_DATASET_RESET.to_string(),
        FLOW_TYPE_DATASET_RESET_TO_METADATA.to_string(),
        FLOW_TYPE_DATASET_VERIFY.to_string(),
        FLOW_TYPE_DATASET_PUSH.to_string(),
    ]
}

pub(crate) fn decode_dataset_flow_type(flow_type: &str) -> DatasetFlowType {
    match flow_type {
        FLOW_TYPE_DATASET_INGEST => DatasetFlowType::Ingest,
        FLOW_TYPE_DATASET_TRANSFORM => DatasetFlowType::ExecuteTransform,
        FLOW_TYPE_DATASET_COMPACT => DatasetFlowType::HardCompaction,
        FLOW_TYPE_DATASET_RESET => DatasetFlowType::Reset,
        FLOW_TYPE_DATASET_RESET_TO_METADATA => DatasetFlowType::ResetToMetadata,
        FLOW_TYPE_DATASET_VERIFY => DatasetFlowType::Verify,
        FLOW_TYPE_DATASET_PUSH => DatasetFlowType::Push,

        _ => panic!("Unexpected flow type [{flow_type}] for dataset flow"),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Time interval expressed as a number of units
#[derive(SimpleObject, InputObject, Debug, PartialEq, Eq)]
#[graphql(input_name = "TimeDeltaInput")]
pub struct TimeDelta {
    /// Number of units in the interval
    pub every: u32,
    /// Unit of the interval
    pub unit: TimeUnit,
}

/// Unit of a time interval
#[derive(Debug, Enum, Clone, Copy, PartialEq, Eq)]
pub enum TimeUnit {
    /// Minutes
    Minutes,
    /// Hours
    Hours,
    /// Days
    Days,
    /// Weeks
    Weeks,
}

impl From<chrono::Duration> for TimeDelta {
    fn from(value: chrono::Duration) -> Self {
        assert!(
            value.num_seconds() >= 0,
            "Positive or zero interval expected, but received [{value}]"
        );

        if value.is_zero() {
            return Self {
                every: 0,
                unit: TimeUnit::Minutes,
            };
        }

        let num_weeks = value.num_weeks();
        if (value - chrono::Duration::try_weeks(num_weeks).unwrap()).is_zero() {
            return Self {
                every: u32::try_from(num_weeks).unwrap(),
                unit: TimeUnit::Weeks,
            };
        }

        let num_days = value.num_days();
        if (value - chrono::Duration::try_days(num_days).unwrap()).is_zero() {
            return Self {
                every: u32::try_from(num_days).unwrap(),
                unit: TimeUnit::Days,
            };
        }

        let num_hours = value.num_hours();
        if (value - chrono::Duration::try_hours(num_hours).unwrap()).is_zero() {
            return Self {
                every: u32::try_from(num_hours).unwrap(),
                unit: TimeUnit::Hours,
            };
        }

        let num_minutes = value.num_minutes();
        if (value - chrono::Duration::try_minutes(num_minutes).unwrap()).is_zero() {
            return Self {
                every: u32::try_from(num_minutes).unwrap(),
                unit: TimeUnit::Minutes,
            };
        }

        panic!("Expecting intervals that are clearly dividable by unit, but received [{value}]");
    }
}

impl From<TimeDelta> for chrono::Duration {
    fn from(value: TimeDelta) -> Self {
        let every = i64::from(value.every);
        match value.unit {
            TimeUnit::Weeks => chrono::Duration::try_weeks(every).unwrap(),
            TimeUnit::Days => chrono::Duration::try_days(every).unwrap(),
            TimeUnit::Hours => chrono::Duration::try_hours(every).unwrap(),
            TimeUnit::Minutes => chrono::Duration::try_minutes(every).unwrap(),
        }
    }
}

impl From<&TimeDelta> for chrono::Duration {
    fn from(value: &TimeDelta) -> Self {
        let every = i64::from(value.every);
        match value.unit {
            TimeUnit::Weeks => chrono::Duration::try_weeks(every).unwrap(),
            TimeUnit::Days => chrono::Duration::try_days(every).unwrap(),
            TimeUnit::Hours => chrono::Duration::try_hours(every).unwrap(),
            TimeUnit::Minutes => chrono::Duration::try_minutes(every).unwrap(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How to react to a breaking change (history rewrite) of a dataset
#[derive(Enum, Debug, Copy, Clone, PartialEq, Eq)]
#[graphql(remote = "kamu_flow_system::BreakingChangeRule")]
pub enum FlowTriggerBreakingChangeRule {
    /// Ignore breaking changes
    NoAction,
    /// React to breaking changes, e.g. reset a derivative dataset to metadata
    Recover,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

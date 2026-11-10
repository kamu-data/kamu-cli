// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use messaging_outbox::Message;
use serde::{Deserialize, Serialize};

use crate::{
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    ResourceHeaders,
    ResourceID,
    ResourceSnapshot,
    TypeUri,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const RESOURCE_LIFECYCLE_OUTBOX_VERSION: u32 = 3;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceLifecycleMessage {
    Applied(ResourceLifecycleMessageApplied),
    ReconciliationSucceeded(ResourceLifecycleMessageReconciliationSucceeded),
    ReconciliationFailed(ResourceLifecycleMessageReconciliationFailed),
    DeletionRequested(ResourceLifecycleMessageDeletionRequested),
    Deleted(ResourceLifecycleMessageDeleted),
    StatusUpdated(ResourceLifecycleMessageStatusUpdated),
}

impl ResourceLifecycleMessage {
    pub fn applied(
        event_time: DateTime<Utc>,
        outcome: ResourceLifecycleMessageOutcome,
        resource: ResourceSnapshot,
    ) -> Self {
        Self::Applied(ResourceLifecycleMessageApplied {
            event_time,
            outcome,
            resource,
        })
    }

    pub fn reconciliation_succeeded(event_time: DateTime<Utc>, resource: ResourceSnapshot) -> Self {
        Self::ReconciliationSucceeded(ResourceLifecycleMessageReconciliationSucceeded {
            event_time,
            resource,
        })
    }

    pub fn reconciliation_failed(event_time: DateTime<Utc>, resource: ResourceSnapshot) -> Self {
        Self::ReconciliationFailed(ResourceLifecycleMessageReconciliationFailed {
            event_time,
            resource,
        })
    }

    pub fn deletion_requested(event_time: DateTime<Utc>, resources: Vec<ResourceSnapshot>) -> Self {
        debug_assert!(
            !resources.is_empty(),
            "deletion requested message must contain at least one resource"
        );

        debug_assert!(
            ResourceSnapshot::check_homogeneous(&resources),
            "all resources in a deletion requested message must share the same schema"
        );

        Self::DeletionRequested(ResourceLifecycleMessageDeletionRequested {
            event_time,
            resources,
        })
    }

    pub fn deleted(event_time: DateTime<Utc>, resources: Vec<ResourceSnapshot>) -> Self {
        debug_assert!(
            !resources.is_empty(),
            "deleted message must contain at least one resource"
        );

        debug_assert!(
            ResourceSnapshot::check_homogeneous(&resources),
            "all resources in a deleted message must share the same schema"
        );

        Self::Deleted(ResourceLifecycleMessageDeleted {
            event_time,
            resources,
        })
    }

    pub fn status_updated(
        event_time: DateTime<Utc>,
        resource: ResourceLifecycleMessageResourceRef,
        changed_conditions: BTreeMap<TypeUri, ResourceLifecycleMessageConditionChange>,
    ) -> Self {
        debug_assert!(
            !changed_conditions.is_empty(),
            "status updated message must name at least one changed condition"
        );

        Self::StatusUpdated(ResourceLifecycleMessageStatusUpdated {
            event_time,
            resource,
            changed_conditions,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl Message for ResourceLifecycleMessage {
    const PRODUCER_NAME: &'static str = MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE;

    fn version() -> u32 {
        RESOURCE_LIFECYCLE_OUTBOX_VERSION
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceLifecycleMessageOutcome {
    Created,
    Updated,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageApplied {
    pub event_time: DateTime<Utc>,
    pub outcome: ResourceLifecycleMessageOutcome,
    pub resource: ResourceSnapshot,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageReconciliationSucceeded {
    pub event_time: DateTime<Utc>,
    pub resource: ResourceSnapshot,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageReconciliationFailed {
    pub event_time: DateTime<Utc>,
    pub resource: ResourceSnapshot,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Deletion of the resources was requested, or requested again to retry a
/// failed cleanup. The resources are in the `Deleting` phase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageDeletionRequested {
    pub event_time: DateTime<Utc>,
    // all resources share the same `schema`
    pub resources: Vec<ResourceSnapshot>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The controllers cleaned up and the deletion of the resources completed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageDeleted {
    pub event_time: DateTime<Utc>,
    // all resources share the same `schema`
    pub resources: Vec<ResourceSnapshot>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Conditions of the resource were set or removed. The message names the
/// resource without its spec and status, so a large condition never travels
/// with it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageStatusUpdated {
    pub event_time: DateTime<Utc>,
    pub resource: ResourceLifecycleMessageResourceRef,
    /// Every condition the update set or removed
    pub changed_conditions: BTreeMap<TypeUri, ResourceLifecycleMessageConditionChange>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A resource named by its identity and headers, including the
/// `statusGeneration` it reached
#[serde_with::serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageResourceRef {
    pub id: ResourceID,
    pub schema: TypeUri,
    #[serde_as(as = "odf::metadata::serde::yaml::resources::ResourceHeaders")]
    pub headers: ResourceHeaders,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceLifecycleMessageConditionChange {
    /// The new value travels only for a condition whose schema is registered
    /// as carried
    Set {
        value: Option<serde_json::Value>,
    },
    Removed,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

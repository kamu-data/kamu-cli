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
use odf::metadata::resources::ResourceConditionType;
use serde::{Deserialize, Serialize};

use crate::{
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    ResourceHeaders,
    ResourceID,
    ResourcePhase,
    ResourceSnapshot,
    ResourceStatus,
    TypeUri,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const RESOURCE_LIFECYCLE_OUTBOX_VERSION: u32 = 4;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceLifecycleMessage {
    Applied(ResourceLifecycleMessageApplied),
    DeletionRequested(ResourceLifecycleMessageDeletionRequested),
    Deleted(ResourceLifecycleMessageDeleted),
    StatusUpdated(ResourceLifecycleMessageStatusUpdated),
    Purged(ResourceLifecycleMessagePurged),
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

    pub fn purged(event_time: DateTime<Utc>, schema: TypeUri, ids: Vec<ResourceID>) -> Self {
        debug_assert!(
            !ids.is_empty(),
            "purged message must contain at least one resource"
        );

        Self::Purged(ResourceLifecycleMessagePurged {
            event_time,
            schema,
            ids,
        })
    }

    pub fn status_updated(
        event_time: DateTime<Utc>,
        resource: ResourceLifecycleMessageResourceRef,
        status: &ResourceStatus,
        changed_conditions: BTreeMap<TypeUri, ResourceLifecycleMessageConditionChange>,
    ) -> Self {
        Self::StatusUpdated(ResourceLifecycleMessageStatusUpdated {
            event_time,
            resource,
            status: ResourceLifecycleMessageStatus::from(status),
            changed_conditions,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceLifecycleMessage {
    /// The resources of `schema` whose controller may have work after this
    /// message: every resource it names, unless their deletion completed
    pub fn resource_ids_to_process(&self, schema: &TypeUri) -> Vec<ResourceID> {
        let (message_schema, ids) = match self {
            Self::Applied(applied) => (&applied.resource.schema, vec![applied.resource.id]),
            Self::StatusUpdated(updated) => (&updated.resource.schema, vec![updated.resource.id]),
            Self::DeletionRequested(requested) => match requested.resources.first() {
                Some(first) => (
                    &first.schema,
                    requested
                        .resources
                        .iter()
                        .map(|resource| resource.id)
                        .collect(),
                ),
                None => return Vec::new(),
            },
            Self::Deleted(_) | Self::Purged(_) => return Vec::new(),
        };

        if message_schema == schema {
            ids
        } else {
            Vec::new()
        }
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

/// Deletion of the resources was requested, possibly again for resources
/// already being deleted. The resources are in the `Deleting` phase.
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

/// The deleted resources were purged once their retention ended: their
/// snapshots, events and everything keyed by them are gone, and they can no
/// longer be read
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessagePurged {
    pub event_time: DateTime<Utc>,
    pub schema: TypeUri,
    pub ids: Vec<ResourceID>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The status of the resource changed: a reconciliation started, succeeded or
/// failed, a cleanup failed, or a writer patched conditions. The message names
/// the resource without its spec and conditions, so a large condition never
/// travels with it
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageStatusUpdated {
    pub event_time: DateTime<Utc>,
    pub resource: ResourceLifecycleMessageResourceRef,
    pub status: ResourceLifecycleMessageStatus,
    /// Every condition the update set or removed
    pub changed_conditions: BTreeMap<TypeUri, ResourceLifecycleMessageConditionChange>,
}

impl ResourceLifecycleMessageStatusUpdated {
    /// Whether this update recorded the reconciliation of the resource's
    /// current generation. A later update of a reconciled resource, such as a
    /// condition patch, keeps the earlier `reconciledAt` and does not count
    pub fn records_reconciliation_of_current_generation(&self) -> bool {
        self.status.phase == ResourcePhase::Ready
            && self.status.reconciled_generation == Some(self.resource.headers.generation)
            && self.status.reconciled_at == Some(self.event_time)
    }

    /// The condition `C` as this update set it, when its value travels with
    /// the message
    pub fn changed_condition<C: ResourceConditionType>(
        &self,
    ) -> Option<Result<C, serde_json::Error>> {
        use ResourceLifecycleMessageConditionChange as Change;

        match self
            .changed_conditions
            .get(&TypeUri::new_unchecked(C::type_uri_str()))?
        {
            Change::Set { value } => Some(C::from_json(value.clone())),
            Change::SetEmpty | Change::Removed => None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The status fields other than the conditions, under the keys the resource
/// status uses
#[serde_with::serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceLifecycleMessageStatus {
    #[serde_as(as = "odf::meta::serde::yaml::resources::ResourcePhase")]
    pub phase: ResourcePhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciled_at: Option<DateTime<Utc>>,
}

impl From<&ResourceStatus> for ResourceLifecycleMessageStatus {
    fn from(status: &ResourceStatus) -> Self {
        Self {
            phase: status.phase,
            observed_generation: status.observed_generation,
            observed_at: status.observed_at,
            reconciled_generation: status.reconciled_generation,
            reconciled_at: status.reconciled_at,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A resource named by its identity and headers, including the
/// `statusGeneration` it reached
#[serde_with::serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceLifecycleMessageResourceRef {
    pub id: ResourceID,
    pub schema: TypeUri,
    #[serde_as(as = "odf::meta::serde::yaml::resources::ResourceHeaders")]
    pub headers: ResourceHeaders,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResourceLifecycleMessageConditionChange {
    /// Set a condition whose schema is registered as carried; the value may be
    /// JSON `null`
    Set {
        value: serde_json::Value,
    },
    /// Set a condition whose value does not travel with the message
    SetEmpty,
    Removed,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

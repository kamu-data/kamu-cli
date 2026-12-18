// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use messaging_outbox::Message;

use crate::{MESSAGE_PRODUCER_MOLECULE_ACTIVITY_SERVICE, MoleculeDataRoomActivityPayloadRecord};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const MOLECULE_ACTIVITY_MESSAGE_OUTBOX_VERSION: u32 = 1;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Represents messages related to the announcements published in Molecule
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum MoleculeActivityMessage {
    WriteRequested(MoleculeActivityMessageWriteRequested),
    Published(MoleculeActivityMessagePublished),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl MoleculeActivityMessage {
    pub fn write_requested(
        molecule_subject_account_name: odf::AccountName,
        molecule_subject_account_id: odf::AccountID,
        source_event_time: Option<DateTime<Utc>>,
        activity_record: MoleculeDataRoomActivityPayloadRecord,
    ) -> Self {
        Self::WriteRequested(MoleculeActivityMessageWriteRequested {
            molecule_subject_account_name,
            molecule_subject_account_id,
            source_event_time,
            activity_record,
        })
    }

    pub fn published(
        system_time: DateTime<Utc>,
        event_time: DateTime<Utc>,
        molecule_account_id: odf::AccountID,
        offset: u64,
        activity_record: MoleculeDataRoomActivityPayloadRecord,
    ) -> Self {
        Self::Published(MoleculeActivityMessagePublished {
            system_time,
            event_time,
            molecule_account_id,
            offset,
            activity_record,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl Message for MoleculeActivityMessage {
    const PRODUCER_NAME: &'static str = MESSAGE_PRODUCER_MOLECULE_ACTIVITY_SERVICE;

    fn version() -> u32 {
        MOLECULE_ACTIVITY_MESSAGE_OUTBOX_VERSION
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MoleculeActivityMessageWriteRequested {
    pub molecule_subject_account_name: odf::AccountName,
    pub molecule_subject_account_id: odf::AccountID,
    pub source_event_time: Option<DateTime<Utc>>,
    pub activity_record: MoleculeDataRoomActivityPayloadRecord,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MoleculeActivityMessagePublished {
    pub system_time: DateTime<Utc>,
    pub event_time: DateTime<Utc>,
    pub molecule_account_id: odf::AccountID,
    pub offset: u64,
    pub activity_record: MoleculeDataRoomActivityPayloadRecord,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

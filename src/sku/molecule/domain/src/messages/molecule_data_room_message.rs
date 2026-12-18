// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use kamu_datasets::CollectionPath;
use messaging_outbox::Message;

use crate::{MESSAGE_PRODUCER_MOLECULE_DATA_ROOM_SERVICE, MoleculeDataRoomEntry, OclId};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const MOLECULE_DATA_ROOM_MESSAGE_OUTBOX_VERSION: u32 = 2;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Represents messages related to the lifecycle of a Molecule project
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum MoleculeDataRoomMessage {
    EntryCreated(MoleculeDataRoomMessageEntryCreated),
    EntryUpdated(MoleculeDataRoomMessageEntryUpdated),
    EntryMoved(MoleculeDataRoomMessageEntryMoved),
    EntryRemoved(MoleculeDataRoomMessageEntryRemoved),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl MoleculeDataRoomMessage {
    pub fn created(
        event_time: DateTime<Utc>,
        molecule_account_id: odf::AccountID,
        project_account_id: odf::AccountID,
        ocl_id: OclId,
        data_room_entry: MoleculeDataRoomEntry,
        content_text: Option<String>,
    ) -> Self {
        Self::EntryCreated(MoleculeDataRoomMessageEntryCreated {
            event_time,
            molecule_account_id,
            project_account_id,
            ocl_id,
            data_room_entry,
            content_text,
        })
    }

    pub fn updated(
        event_time: DateTime<Utc>,
        molecule_account_id: odf::AccountID,
        project_account_id: odf::AccountID,
        ocl_id: OclId,
        data_room_entry: MoleculeDataRoomEntry,
        content_text: Option<String>,
    ) -> Self {
        Self::EntryUpdated(MoleculeDataRoomMessageEntryUpdated {
            event_time,
            molecule_account_id,
            project_account_id,
            ocl_id,
            data_room_entry,
            content_text,
        })
    }

    pub fn moved(
        event_time: DateTime<Utc>,
        molecule_account_id: odf::AccountID,
        project_account_id: odf::AccountID,
        ocl_id: OclId,
        path_from: CollectionPath,
        path_to: CollectionPath,
        data_room_entry: MoleculeDataRoomEntry,
    ) -> Self {
        Self::EntryMoved(MoleculeDataRoomMessageEntryMoved {
            event_time,
            molecule_account_id,
            project_account_id,
            ocl_id,
            path_from,
            path_to,
            data_room_entry,
        })
    }

    pub fn removed(
        event_time: DateTime<Utc>,
        molecule_account_id: odf::AccountID,
        project_account_id: odf::AccountID,
        ocl_id: OclId,
        path: CollectionPath,
    ) -> Self {
        Self::EntryRemoved(MoleculeDataRoomMessageEntryRemoved {
            event_time,
            molecule_account_id,
            project_account_id,
            ocl_id,
            path,
        })
    }

    pub fn event_time(&self) -> DateTime<Utc> {
        match self {
            MoleculeDataRoomMessage::EntryCreated(msg) => msg.event_time,
            MoleculeDataRoomMessage::EntryUpdated(msg) => msg.event_time,
            MoleculeDataRoomMessage::EntryMoved(msg) => msg.event_time,
            MoleculeDataRoomMessage::EntryRemoved(msg) => msg.event_time,
        }
    }

    pub fn molecule_account_id(&self) -> &odf::AccountID {
        match self {
            MoleculeDataRoomMessage::EntryCreated(msg) => &msg.molecule_account_id,
            MoleculeDataRoomMessage::EntryUpdated(msg) => &msg.molecule_account_id,
            MoleculeDataRoomMessage::EntryMoved(msg) => &msg.molecule_account_id,
            MoleculeDataRoomMessage::EntryRemoved(msg) => &msg.molecule_account_id,
        }
    }

    pub fn project_account_id(&self) -> &odf::AccountID {
        match self {
            MoleculeDataRoomMessage::EntryCreated(msg) => &msg.project_account_id,
            MoleculeDataRoomMessage::EntryUpdated(msg) => &msg.project_account_id,
            MoleculeDataRoomMessage::EntryMoved(msg) => &msg.project_account_id,
            MoleculeDataRoomMessage::EntryRemoved(msg) => &msg.project_account_id,
        }
    }

    pub fn ocl_id(&self) -> &OclId {
        match self {
            MoleculeDataRoomMessage::EntryCreated(msg) => &msg.ocl_id,
            MoleculeDataRoomMessage::EntryUpdated(msg) => &msg.ocl_id,
            MoleculeDataRoomMessage::EntryMoved(msg) => &msg.ocl_id,
            MoleculeDataRoomMessage::EntryRemoved(msg) => &msg.ocl_id,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl Message for MoleculeDataRoomMessage {
    const PRODUCER_NAME: &'static str = MESSAGE_PRODUCER_MOLECULE_DATA_ROOM_SERVICE;

    fn version() -> u32 {
        MOLECULE_DATA_ROOM_MESSAGE_OUTBOX_VERSION
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MoleculeDataRoomMessageEntryCreated {
    pub event_time: DateTime<Utc>,
    pub molecule_account_id: odf::AccountID,
    pub project_account_id: odf::AccountID,
    pub ocl_id: OclId,
    pub data_room_entry: MoleculeDataRoomEntry,
    pub content_text: Option<String>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MoleculeDataRoomMessageEntryUpdated {
    pub event_time: DateTime<Utc>,
    pub molecule_account_id: odf::AccountID,
    pub project_account_id: odf::AccountID,
    pub ocl_id: OclId,
    pub data_room_entry: MoleculeDataRoomEntry,
    pub content_text: Option<String>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MoleculeDataRoomMessageEntryMoved {
    pub event_time: DateTime<Utc>,
    pub molecule_account_id: odf::AccountID,
    pub project_account_id: odf::AccountID,
    pub ocl_id: OclId,
    pub path_from: CollectionPath,
    pub path_to: CollectionPath,
    pub data_room_entry: MoleculeDataRoomEntry,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MoleculeDataRoomMessageEntryRemoved {
    pub event_time: DateTime<Utc>,
    pub molecule_account_id: odf::AccountID,
    pub project_account_id: odf::AccountID,
    pub ocl_id: OclId,
    pub path: CollectionPath,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

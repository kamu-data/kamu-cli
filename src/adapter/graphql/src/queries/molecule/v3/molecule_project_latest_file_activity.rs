// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};

use crate::prelude::*;
use crate::queries::molecule::v3::OclId;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Time of a project's latest data room file activity
#[derive(SimpleObject)]
pub struct MoleculeProjectLatestFileActivity {
    /// Unique ID: OCL (On-Chain Labs)
    pub ocl_id: OclId<'static>,

    /// Event time of the latest file activity; null if the project has none
    pub latest_event_time: Option<DateTime<Utc>>,
}

page_based_connection!(
    MoleculeProjectLatestFileActivity,
    MoleculeProjectLatestFileActivityConnection,
    MoleculeProjectLatestFileActivityEdge
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

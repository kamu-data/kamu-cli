// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use internal_error::InternalError;
use kamu_accounts::AccountHandle;

use crate::{MoleculeViewGlobalActivitiesMode, OclId};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait MoleculeViewProjectsLatestFileActivityUseCase: Send + Sync {
    /// Returns the event time of the latest data room file activity of each
    /// given project; projects without file activity are absent.
    ///
    /// Reads the same data as the global activity listing, hence its mode.
    async fn execute(
        &self,
        molecule_subject: &AccountHandle,
        mode: MoleculeViewGlobalActivitiesMode,
        ocl_ids: &[OclId],
    ) -> Result<HashMap<OclId, DateTime<Utc>>, MoleculeViewProjectsLatestFileActivityError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum MoleculeViewProjectsLatestFileActivityError {
    #[error(transparent)]
    Access(
        #[from]
        #[backtrace]
        odf::AccessError,
    ),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

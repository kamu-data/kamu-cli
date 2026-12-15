// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu::domain::*;

use crate::output::{PrettySyncProgress, SyncDirection};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone)]
pub(crate) struct PrettyPushProgress {
    multi_progress: Arc<indicatif::MultiProgress>,
    tenancy_config: TenancyConfig,
}

impl PrettyPushProgress {
    pub fn new(tenancy_config: TenancyConfig) -> Self {
        Self {
            multi_progress: Arc::new(indicatif::MultiProgress::new()),
            tenancy_config,
        }
    }
}

impl SyncMultiListener for PrettyPushProgress {
    fn begin_sync(
        &self,
        src: &odf::DatasetRefAny,
        dst: &odf::DatasetRefAny,
    ) -> Option<Arc<dyn SyncListener>> {
        Some(Arc::new(PrettySyncProgress::new(
            SyncDirection::Push,
            &self.tenancy_config.display_ref(
                &src.as_local_ref(|_| self.tenancy_config == TenancyConfig::SingleTenant)
                    .expect("Expected local ref"),
            ),
            &dst.as_remote_ref(|_| true).expect("Expected remote ref"),
            self.multi_progress.clone(),
        )))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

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

use crate::output::{
    PrettyIngestProgress,
    PrettySyncProgress,
    PrettyTransformProgress,
    SyncDirection,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone)]
pub(crate) struct PrettyPullProgress {
    multi_progress: Arc<indicatif::MultiProgress>,
    fetch_uncacheable: bool,
    tenancy_config: TenancyConfig,
}

impl PrettyPullProgress {
    pub fn new(fetch_uncacheable: bool, tenancy_config: TenancyConfig) -> Self {
        Self {
            multi_progress: Arc::new(indicatif::MultiProgress::new()),
            fetch_uncacheable,
            tenancy_config,
        }
    }
}

impl PullMultiListener for PrettyPullProgress {
    fn get_ingest_listener(self: Arc<Self>) -> Option<Arc<dyn PollingIngestMultiListener>> {
        Some(self)
    }

    fn get_transform_listener(self: Arc<Self>) -> Option<Arc<dyn TransformMultiListener>> {
        Some(self)
    }

    fn get_sync_listener(self: Arc<Self>) -> Option<Arc<dyn SyncMultiListener>> {
        Some(self)
    }
}

impl PollingIngestMultiListener for PrettyPullProgress {
    fn begin_ingest(
        &self,
        dataset_handle: &odf::DatasetHandle,
    ) -> Option<Arc<dyn PollingIngestListener>> {
        Some(Arc::new(PrettyIngestProgress::new(
            dataset_handle,
            self.tenancy_config,
            self.multi_progress.clone(),
            self.fetch_uncacheable,
        )))
    }
}

impl TransformMultiListener for PrettyPullProgress {
    fn begin_transform(
        &self,
        dataset_handle: &odf::DatasetHandle,
    ) -> Option<Arc<dyn TransformListener>> {
        Some(Arc::new(PrettyTransformProgress::new(
            dataset_handle,
            self.tenancy_config,
            self.multi_progress.clone(),
        )))
    }
}

impl SyncMultiListener for PrettyPullProgress {
    fn begin_sync(
        &self,
        src: &odf::DatasetRefAny,
        dst: &odf::DatasetRefAny,
    ) -> Option<Arc<dyn SyncListener>> {
        Some(Arc::new(PrettySyncProgress::new(
            SyncDirection::Pull,
            &self.tenancy_config.display_ref(
                &dst.as_local_ref(|_| self.tenancy_config == TenancyConfig::SingleTenant)
                    .expect("Expected local ref"),
            ),
            &src.as_remote_ref(|_| true).expect("Expected remote ref"),
            self.multi_progress.clone(),
        )))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

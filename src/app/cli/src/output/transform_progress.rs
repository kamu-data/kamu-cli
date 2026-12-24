// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Display;
use std::sync::{Arc, Mutex};

use kamu::domain::*;

use crate::output::Spinner;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct PrettyTransformProgress {
    dataset_handle: odf::DatasetHandle,
    tenancy_config: TenancyConfig,
    multi_progress: Arc<indicatif::MultiProgress>,
    curr_progress: Mutex<indicatif::ProgressBar>,
}

impl PrettyTransformProgress {
    pub fn new(
        dataset_handle: &odf::DatasetHandle,
        tenancy_config: TenancyConfig,
        multi_progress: Arc<indicatif::MultiProgress>,
    ) -> Self {
        Self {
            dataset_handle: dataset_handle.clone(),
            tenancy_config,
            curr_progress: Mutex::new(multi_progress.add(Spinner::start(&Self::spinner_message(
                dataset_handle,
                tenancy_config,
                0,
                "Applying derivative transformations",
            )))),
            multi_progress,
        }
    }

    fn spinner_message<T: Display>(
        dataset_handle: &odf::DatasetHandle,
        tenancy_config: TenancyConfig,
        step: u32,
        msg: T,
    ) -> String {
        Spinner::step_message(
            step + 1,
            1,
            msg,
            tenancy_config.display_alias(dataset_handle),
        )
    }
}

impl TransformListener for PrettyTransformProgress {
    fn success(&self, result: &TransformResult) {
        let msg = match result {
            TransformResult::UpToDate => {
                console::style("Dataset is up-to-date".to_owned()).yellow()
            }
            TransformResult::Updated { new_head, .. } => console::style(format!(
                "Committed new block {}",
                new_head.as_multibase().short()
            ))
            .green(),
        };
        self.curr_progress
            .lock()
            .unwrap()
            .finish_with_message(Self::spinner_message(
                &self.dataset_handle,
                self.tenancy_config,
                0,
                msg,
            ));
    }

    fn error(&self, _error: &PullError) {
        self.curr_progress
            .lock()
            .unwrap()
            .finish_with_message(Self::spinner_message(
                &self.dataset_handle,
                self.tenancy_config,
                0,
                console::style("Failed to update derivative dataset").red(),
            ));
    }

    fn get_engine_provisioning_listener(
        self: Arc<Self>,
    ) -> Option<Arc<dyn EngineProvisioningListener>> {
        Some(self)
    }
}

impl EngineProvisioningListener for PrettyTransformProgress {
    fn begin(&self, engine_id: &str) {
        self.curr_progress
            .lock()
            .unwrap()
            .set_message(Self::spinner_message(
                &self.dataset_handle,
                self.tenancy_config,
                0,
                format!("Waiting for engine {engine_id}"),
            ));
    }

    fn success(&self) {
        let curr_progress = self.curr_progress.lock().unwrap();
        curr_progress.set_message(Self::spinner_message(
            &self.dataset_handle,
            self.tenancy_config,
            0,
            "Applying derivative transformations",
        ));
    }

    fn get_pull_image_listener(self: Arc<Self>) -> Option<Arc<dyn PullImageListener>> {
        Some(self)
    }
}

impl PullImageListener for PrettyTransformProgress {
    fn begin(&self, image: &str) {
        self.curr_progress
            .lock()
            .unwrap()
            .set_message(Self::spinner_message(
                &self.dataset_handle,
                self.tenancy_config,
                0,
                format!("Pulling engine image {image}"),
            ));
    }

    fn success(&self) {
        let mut curr_progress = self.curr_progress.lock().unwrap();
        curr_progress.finish();
        *curr_progress = self
            .multi_progress
            .add(Spinner::start(&Self::spinner_message(
                &self.dataset_handle,
                self.tenancy_config,
                0,
                "Applying derivative transformations",
            )));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

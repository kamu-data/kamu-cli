// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::{component, interface};
use internal_error::InternalError;
use kamu_datasets::DatasetEntryRemovalListener;

use crate::{CreateDatasetEntryError, DatasetEntryWriter, RenameDatasetEntryError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct FakeConnectingDatasetEntryWriter {
    removal_listeners: Vec<Arc<dyn DatasetEntryRemovalListener>>,
}

#[component(pub)]
#[interface(dyn DatasetEntryWriter)]
impl FakeConnectingDatasetEntryWriter {
    pub fn new(removal_listeners: Vec<Arc<dyn DatasetEntryRemovalListener>>) -> Self {
        Self { removal_listeners }
    }
}

#[async_trait::async_trait]
impl DatasetEntryWriter for FakeConnectingDatasetEntryWriter {
    async fn create_entry(
        &self,
        dataset_handle: &odf::DatasetHandle,
    ) -> Result<odf::ResourceID, CreateDatasetEntryError> {
        Ok(dataset_handle.id)
    }

    async fn rename_entry(
        &self,
        _dataset_handle: &odf::DatasetHandle,
        _new_dataset_name: &odf::DatasetName,
    ) -> Result<(), RenameDatasetEntryError> {
        // Nothing to do
        Ok(())
    }

    async fn remove_entries(
        &self,
        dataset_handles: &[odf::DatasetHandle],
    ) -> Result<(), InternalError> {
        if dataset_handles.is_empty() {
            return Ok(());
        }

        let dataset_ids = dataset_handles
            .iter()
            .map(|dataset_handle| dataset_handle.did.clone())
            .collect::<Vec<_>>();

        for listener in &self.removal_listeners {
            listener
                .on_dataset_entries_removed(&dataset_ids)
                .await
                .unwrap();
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

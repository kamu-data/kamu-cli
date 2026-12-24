// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use crate::{
    VerificationListener,
    VerificationMultiListener,
    VerificationOptions,
    VerificationRequest,
    VerificationResult,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Verifies one dataset. In a short transaction it authorizes reading the
/// dataset and the inputs a replay reads, and plans; it then checks integrity
/// and replays transforms with no transaction open
#[async_trait::async_trait]
pub trait VerifyJob: Send + Sync {
    async fn run(
        &self,
        request: VerificationRequest<odf::DatasetHandle>,
        maybe_listener: Option<Arc<dyn VerificationListener>>,
    ) -> VerificationResult;

    /// Verifies the whole chain of one dataset
    async fn run_whole_chain(
        &self,
        dataset_handle: odf::DatasetHandle,
        options: &VerificationOptions,
        maybe_multi_listener: Option<&dyn VerificationMultiListener>,
    ) -> VerificationResult {
        let maybe_listener = maybe_multi_listener
            .and_then(|multi_listener| multi_listener.begin_verify(&dataset_handle));
        let request = VerificationRequest {
            target: dataset_handle,
            block_range: (None, None),
            options: options.clone(),
        };
        self.run(request, maybe_listener).await
    }

    /// Verifies the whole chain of each dataset in turn, one result per dataset
    async fn run_whole_chains(
        &self,
        dataset_handles: Vec<odf::DatasetHandle>,
        options: &VerificationOptions,
        maybe_multi_listener: Option<&dyn VerificationMultiListener>,
    ) -> Vec<VerificationResult> {
        let mut results = Vec::with_capacity(dataset_handles.len());
        for dataset_handle in dataset_handles {
            results.push(
                self.run_whole_chain(dataset_handle, options, maybe_multi_listener)
                    .await,
            );
        }
        results
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

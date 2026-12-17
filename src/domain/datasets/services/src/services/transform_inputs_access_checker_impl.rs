// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use std::collections::HashMap;
use std::iter::once;
use std::sync::Arc;

use dill::*;
use internal_error::ErrorIntoInternal;
use kamu_accounts::Principal;
use kamu_datasets::{
    CheckTransformInputsError,
    DatasetOperation,
    DatasetOperationGuard,
    DatasetOperationRequest,
    DatasetPermissionError,
    DatasetRegistry,
    InaccessibleTransformInputsError,
    TransformInputsAccessChecker,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct TransformInputsAccessCheckerImpl {
    dataset_registry: Arc<dyn DatasetRegistry>,
    dataset_operation_guard: Arc<dyn DatasetOperationGuard>,
}

#[component(pub)]
#[interface(dyn TransformInputsAccessChecker)]
impl TransformInputsAccessCheckerImpl {
    pub fn new(
        dataset_registry: Arc<dyn DatasetRegistry>,
        dataset_operation_guard: Arc<dyn DatasetOperationGuard>,
    ) -> Self {
        Self {
            dataset_registry,
            dataset_operation_guard,
        }
    }

    /// Each input once, with the name the transform gives it
    fn distinct_inputs(
        set_transform: &odf::metadata::SetTransform,
    ) -> Vec<(&odf::DatasetRef, String)> {
        let mut inputs: Vec<(&odf::DatasetRef, String)> = Vec::new();
        for input in &set_transform.inputs {
            if inputs
                .iter()
                .all(|(dataset_ref, _)| **dataset_ref != input.dataset_ref)
            {
                let name = input
                    .alias
                    .clone()
                    .unwrap_or_else(|| input.dataset_ref.to_string());
                inputs.push((&input.dataset_ref, name));
            }
        }
        inputs
    }
}

#[async_trait::async_trait]
impl TransformInputsAccessChecker for TransformInputsAccessCheckerImpl {
    async fn check(
        &self,
        principal: &Principal,
        target: &odf::DatasetHandle,
        set_transform: &odf::metadata::SetTransform,
    ) -> Result<(), CheckTransformInputsError> {
        let inputs = Self::distinct_inputs(set_transform);

        let input_refs = inputs
            .iter()
            .map(|(dataset_ref, _)| *dataset_ref)
            .collect::<Vec<_>>();
        let resolution = self
            .dataset_registry
            .resolve_dataset_handles_by_refs(&input_refs)
            .await?;
        for (_, error) in resolution.unresolved_refs {
            use odf::DatasetRefUnresolvedError as E;
            match error {
                E::NotFound(_) => {}
                E::Internal(e) => return Err(e.into()),
            }
        }
        let handles: HashMap<odf::DatasetRef, odf::DatasetHandle> =
            resolution.resolved_handles.into_iter().collect();

        // The target alone, then one request per input, so that each failure names
        // its input
        let resolved_inputs = inputs
            .iter()
            .filter_map(|(dataset_ref, _)| handles.get(*dataset_ref))
            .collect::<Vec<_>>();
        let requests = once(DatasetOperationRequest::new(
            target.clone(),
            DatasetOperation::Transform { inputs: Vec::new() },
        ))
        .chain(resolved_inputs.iter().map(|input| {
            DatasetOperationRequest::new(
                target.clone(),
                DatasetOperation::Transform {
                    inputs: vec![(*input).clone()],
                },
            )
        }))
        .collect::<Vec<_>>();
        let mut verdicts = self
            .dataset_operation_guard
            .check_operations(principal, &requests)
            .await?
            .into_iter();

        verdicts
            .next()
            .ok_or_else(|| "No verdict on the target".int_err())?
            .map_err(CheckTransformInputsError::Target)?;

        let mut inaccessible_inputs = Vec::new();
        for (dataset_ref, name) in inputs {
            let is_accessible = if handles.contains_key(dataset_ref) {
                match verdicts
                    .next()
                    .ok_or_else(|| "No verdict on an input".int_err())?
                {
                    Ok(()) => true,
                    Err(
                        DatasetPermissionError::NotFound(_) | DatasetPermissionError::Access(_),
                    ) => false,
                    Err(DatasetPermissionError::Internal(e)) => return Err(e.into()),
                }
            } else {
                false
            };
            if !is_accessible {
                inaccessible_inputs.push(name);
            }
        }

        if inaccessible_inputs.is_empty() {
            Ok(())
        } else {
            Err(InaccessibleTransformInputsError {
                inputs: inaccessible_inputs,
            }
            .into())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

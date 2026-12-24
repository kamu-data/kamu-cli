// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use std::collections::{HashMap, HashSet};
use std::iter::once;
use std::sync::Arc;

use dill::*;
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_accounts::Principal;
use kamu_datasets::{
    CheckTransformInputsError,
    DatasetOperation,
    DatasetOperationGuard,
    DatasetOperationRequest,
    DatasetPermissionError,
    DatasetRegistry,
    InaccessibleTransformInput,
    InaccessibleTransformInputsError,
    ResolvedDataset,
    TransformInputsAccessChecker,
};
use odf::dataset::MetadataChainExt as _;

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
        let mut seen = HashSet::new();
        set_transform
            .inputs
            .iter()
            .filter(|input| seen.insert(&input.dataset_ref))
            .map(|input| {
                let name = input
                    .alias
                    .clone()
                    .unwrap_or_else(|| input.dataset_ref.to_string());
                (&input.dataset_ref, name)
            })
            .collect()
    }

    /// The last `SetTransform` of a derivative dataset between `head` and
    /// `maybe_tail`, exclusive, or the start of the chain
    async fn find_set_transform(
        dataset: &ResolvedDataset,
        head: &odf::Multihash,
        maybe_tail: Option<&odf::Multihash>,
        hints: ChainHints,
    ) -> Result<Option<odf::metadata::SetTransform>, InternalError> {
        let mut visitor = odf::dataset::SearchSetTransformVisitor::new(dataset.get_kind());
        dataset
            .as_metadata_chain()
            .accept_by_interval_ext(
                &mut [&mut visitor],
                Some(head),
                maybe_tail,
                odf::dataset::AcceptByIntervalOptions {
                    ignore_hints_when_getting_preceding_block: match hints {
                        ChainHints::Follow => false,
                        ChainHints::Ignore => true,
                    },
                    ..odf::dataset::AcceptByIntervalOptions::default()
                },
            )
            .await
            .int_err()?;
        Ok(visitor.into_inner().into_event())
    }

    /// Whether `new_head` is under `old_head`, as after a reset, and if so the
    /// last `SetTransform` of the blocks above it. Reads the blocks from
    /// `old_head` down to the sequence number of `new_head`, as many as a
    /// reset drops
    async fn locate_new_head(
        dataset: &ResolvedDataset,
        old_head: &odf::Multihash,
        new_head: &odf::Multihash,
        new_head_sequence_number: u64,
    ) -> Result<NewHeadLocation, InternalError> {
        let chain = dataset.as_metadata_chain();
        let mut last_dropped_transform = None;
        let mut hash = old_head.clone();
        loop {
            let block = chain.get_block(&hash).await.int_err()?;
            if block.sequence_number <= new_head_sequence_number {
                return Ok(if hash == *new_head {
                    NewHeadLocation::UnderOldHead {
                        last_dropped_transform,
                    }
                } else {
                    NewHeadLocation::Elsewhere
                });
            }
            if last_dropped_transform.is_none()
                && let odf::MetadataEvent::SetTransform(set_transform) = block.event
            {
                last_dropped_transform = Some(set_transform);
            }
            let Some(prev_hash) = block.prev_block_hash else {
                return Ok(NewHeadLocation::Elsewhere);
            };
            hash = prev_hash;
        }
    }

    async fn check_inputs(
        &self,
        principal: &Principal,
        target: &odf::DatasetHandle,
        set_transform: &odf::metadata::SetTransform,
        on_missing_input: OnMissingInput,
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
            .context_int_err("The caller authorizes writing to the target first")?;

        let mut input_verdicts = Vec::new();
        for (dataset_ref, name) in inputs {
            let verdict = if handles.contains_key(dataset_ref) {
                verdicts
                    .next()
                    .ok_or_else(|| "No verdict on an input".int_err())?
            } else {
                match on_missing_input {
                    OnMissingInput::Pass => Ok(()),
                    OnMissingInput::Refuse => {
                        Err(odf::DatasetNotFoundError::new(dataset_ref.clone()).into())
                    }
                }
            };
            let input = InaccessibleTransformInput {
                dataset_ref: dataset_ref.clone(),
                name,
            };
            input_verdicts.push((input, verdict));
        }

        Self::refuse_inaccessible(input_verdicts)
    }

    /// Refuses the transform when the verdict on any input is that it is not
    /// found or not accessible, naming every such input. A verdict that failed
    /// for an internal reason fails the check
    fn refuse_inaccessible(
        input_verdicts: Vec<(
            InaccessibleTransformInput,
            Result<(), DatasetPermissionError>,
        )>,
    ) -> Result<(), CheckTransformInputsError> {
        let mut inaccessible_inputs = Vec::new();
        for (input, verdict) in input_verdicts {
            match verdict {
                Ok(()) => {}
                Err(DatasetPermissionError::NotFound(_) | DatasetPermissionError::Access(_)) => {
                    inaccessible_inputs.push(input);
                }
                Err(DatasetPermissionError::Internal(e)) => return Err(e.into()),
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

#[async_trait::async_trait]
impl TransformInputsAccessChecker for TransformInputsAccessCheckerImpl {
    async fn check(
        &self,
        principal: &Principal,
        target: &odf::DatasetHandle,
        set_transform: &odf::metadata::SetTransform,
    ) -> Result<(), CheckTransformInputsError> {
        self.check_inputs(principal, target, set_transform, OnMissingInput::Refuse)
            .await
    }

    async fn check_activated_transform(
        &self,
        principal: &Principal,
        dataset: &ResolvedDataset,
        old_head: Option<&odf::Multihash>,
        new_head: &odf::Multihash,
    ) -> Result<(), CheckTransformInputsError> {
        match dataset.get_kind() {
            odf::DatasetKind::Root => return Ok(()),
            odf::DatasetKind::Derivative => {}
        }

        let chain = dataset.as_metadata_chain();
        let new_head_block = chain.get_block(new_head).await.int_err()?;
        // Every chain of the dataset starts at its seed, which has no transform
        if new_head_block.prev_block_hash.is_none() {
            return Ok(());
        }

        // The hints of a chain know the blocks under `HEAD` only, and would skip
        // the others
        let current_head = chain.try_get_ref(&odf::BlockRef::Head).await.int_err()?;
        let hints_from = |head: &odf::Multihash| {
            if current_head.as_ref() == Some(head) {
                ChainHints::Follow
            } else {
                ChainHints::Ignore
            }
        };

        let Some(old_head) = old_head else {
            // A new dataset: its last transform becomes active
            let Some(new_transform) =
                Self::find_set_transform(dataset, new_head, None, hints_from(new_head)).await?
            else {
                return Ok(());
            };
            return self
                .check_inputs(
                    principal,
                    dataset.get_handle(),
                    &new_transform,
                    OnMissingInput::Pass,
                )
                .await;
        };

        let location =
            Self::locate_new_head(dataset, old_head, new_head, new_head_block.sequence_number)
                .await?;
        let new_transform = match location {
            // Moving back activates a transform only when it drops a newer one
            NewHeadLocation::UnderOldHead {
                last_dropped_transform: None,
            } => return Ok(()),
            NewHeadLocation::UnderOldHead {
                last_dropped_transform: Some(old_transform),
            } => {
                let new_transform =
                    Self::find_set_transform(dataset, new_head, None, hints_from(old_head)).await?;
                match new_transform {
                    Some(new_transform) if new_transform != old_transform => new_transform,
                    Some(_) | None => return Ok(()),
                }
            }
            NewHeadLocation::Elsewhere => {
                // The search stops at the old head, so appending to it reads the new
                // blocks only. A transform found may still be the active one when the
                // new head is not on top of the old one
                let Some(new_transform) =
                    Self::find_set_transform(dataset, new_head, Some(old_head), ChainHints::Ignore)
                        .await?
                else {
                    return Ok(());
                };
                if Self::find_set_transform(dataset, old_head, None, hints_from(old_head))
                    .await?
                    .as_ref()
                    == Some(&new_transform)
                {
                    return Ok(());
                }
                new_transform
            }
        };

        self.check_inputs(
            principal,
            dataset.get_handle(),
            &new_transform,
            OnMissingInput::Pass,
        )
        .await
    }

    async fn check_replayed_inputs(
        &self,
        principal: &Principal,
        target: &odf::DatasetHandle,
        replayed_inputs: &[odf::DatasetHandle],
    ) -> Result<(), CheckTransformInputsError> {
        // One request per input, so that every failure is known
        let requests = replayed_inputs
            .iter()
            .map(|input| {
                DatasetOperationRequest::new(
                    target.clone(),
                    DatasetOperation::Verify {
                        replayed_inputs: vec![input.clone()],
                    },
                )
            })
            .collect::<Vec<_>>();
        let verdicts = self
            .dataset_operation_guard
            .check_operations(principal, &requests)
            .await?;

        let input_verdicts = replayed_inputs
            .iter()
            .zip(verdicts)
            .map(|(input, verdict)| {
                let input = InaccessibleTransformInput::from_ref(input.did.as_local_ref());
                (input, verdict)
            })
            .collect();

        Self::refuse_inaccessible(input_verdicts)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What happens to an input that the node does not have
#[derive(Debug, Clone, Copy)]
enum OnMissingInput {
    Refuse,
    Pass,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Whether a walk down a chain may jump by the hints of the chain
#[derive(Debug, Clone, Copy)]
enum ChainHints {
    Follow,
    Ignore,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Where a new head lies relative to the old one
enum NewHeadLocation {
    /// The new head is under the old one, with the last `SetTransform` of the
    /// blocks between them, if any
    UnderOldHead {
        last_dropped_transform: Option<odf::metadata::SetTransform>,
    },
    /// On top of the old head, or on another branch
    Elsewhere,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
use internal_error::InternalError;
use kamu_accounts::Principal;

use crate::{DatasetPermissionError, ResolvedDataset};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checks whether a principal, already authorized to write to a dataset, may
/// read every input of a `SetTransform` that becomes its transform: the rest
/// of what [`crate::DatasetOperation::Transform`] needs. Unlike
/// [`crate::DatasetOperationGuard`], it reports every input that fails, not
/// only the first.
#[async_trait::async_trait]
pub trait TransformInputsAccessChecker: Send + Sync {
    /// Checks that the principal may read every input of the transform. An
    /// input the node does not have is inaccessible. The caller authorizes
    /// `Write` on `target` first: a refusal of `target` itself is an internal
    /// error
    async fn check(
        &self,
        principal: &Principal,
        target: &odf::DatasetHandle,
        set_transform: &odf::metadata::SetTransform,
    ) -> Result<(), CheckTransformInputsError>;

    /// Checks the transform that moving `HEAD` of `dataset` from `old_head` to
    /// `new_head` makes active, for the principal moving it. Passes when the
    /// active transform stays the same. Call it in the transaction that moves
    /// `HEAD`, with the blocks of `new_head` appended.
    ///
    /// Passes an input the node does not have: a dataset pushed or pulled here
    /// may be derived from datasets that live elsewhere
    async fn check_activated_transform(
        &self,
        principal: &Principal,
        dataset: &ResolvedDataset,
        old_head: Option<&odf::Multihash>,
        new_head: &odf::Multihash,
    ) -> Result<(), CheckTransformInputsError>;

    /// Checks that the principal may read every input that a replay of
    /// `target`'s transforms reads. Names each inaccessible input by its ID:
    /// the principal may not know what it is called
    async fn check_replayed_inputs(
        &self,
        principal: &Principal,
        target: &odf::DatasetHandle,
        replayed_inputs: &[odf::DatasetHandle],
    ) -> Result<(), CheckTransformInputsError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum CheckTransformInputsError {
    #[error(transparent)]
    InaccessibleInputs(#[from] InaccessibleTransformInputsError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// For callers that treat an inaccessible input as any other missing permission
impl From<CheckTransformInputsError> for DatasetPermissionError {
    fn from(e: CheckTransformInputsError) -> Self {
        match e {
            CheckTransformInputsError::InaccessibleInputs(e) => {
                Self::Access(odf::AccessError::Unauthorized(e.into()))
            }
            CheckTransformInputsError::Internal(e) => Self::Internal(e),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Inputs the principal may not read, missing ones among them, never told apart
#[derive(thiserror::Error, Debug)]
#[error("Some input dataset(s) are inaccessible: {}", Self::quoted(.inputs))]
pub struct InaccessibleTransformInputsError {
    /// In input order
    pub inputs: Vec<InaccessibleTransformInput>,
}

impl InaccessibleTransformInputsError {
    /// Names each input by its reference, keeping the given order: for callers
    /// that do not know the aliases the transform gives its inputs
    pub fn from_refs(dataset_refs: impl IntoIterator<Item = odf::DatasetRef>) -> Self {
        Self {
            inputs: dataset_refs
                .into_iter()
                .map(InaccessibleTransformInput::from_ref)
                .collect(),
        }
    }

    fn quoted(inputs: &[InaccessibleTransformInput]) -> String {
        inputs
            .iter()
            .map(|input| format!("'{}'", input.name))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct InaccessibleTransformInput {
    pub dataset_ref: odf::DatasetRef,
    /// The alias the transform gives the input, or else its reference
    pub name: String,
}

impl InaccessibleTransformInput {
    /// An input named by its reference
    pub fn from_ref(dataset_ref: odf::DatasetRef) -> Self {
        Self {
            name: dataset_ref.to_string(),
            dataset_ref,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

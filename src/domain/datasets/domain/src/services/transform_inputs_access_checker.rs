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

/// Checks whether a principal may make a `SetTransform` the transform of a
/// dataset: what [`crate::DatasetOperation::Transform`] needs, `Write` on the
/// target and `Read` on every input. Unlike [`crate::DatasetOperationGuard`],
/// it reports every input that fails, not only the first.
#[async_trait::async_trait]
pub trait TransformInputsAccessChecker: Send + Sync {
    /// Checks that the principal may write to `target` and read every input of
    /// the transform. An input the node does not have is inaccessible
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
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
pub enum CheckTransformInputsError {
    #[error(transparent)]
    InaccessibleInputs(#[from] InaccessibleTransformInputsError),

    /// The principal may not write to the target
    #[error(transparent)]
    Target(DatasetPermissionError),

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
            CheckTransformInputsError::Target(e) => e,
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

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

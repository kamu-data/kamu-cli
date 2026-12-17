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

use crate::DatasetPermissionError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Checks whether a principal may make a `SetTransform` the transform of a
/// dataset: what [`crate::DatasetOperation::Transform`] needs, `Write` on the
/// target and `Read` on every input. Unlike [`crate::DatasetOperationGuard`],
/// it reports every input that fails, not only the first.
#[async_trait::async_trait]
pub trait TransformInputsAccessChecker: Send + Sync {
    async fn check(
        &self,
        principal: &Principal,
        target: &odf::DatasetHandle,
        set_transform: &odf::metadata::SetTransform,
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

/// Inputs the principal may not read, missing ones among them, never told apart
#[derive(thiserror::Error, Debug)]
#[error("Some input dataset(s) are inaccessible: {}", Self::quoted(.inputs))]
pub struct InaccessibleTransformInputsError {
    /// Each input under the alias the transform gives it, or else its reference,
    /// in input order
    pub inputs: Vec<String>,
}

impl InaccessibleTransformInputsError {
    fn quoted(inputs: &[String]) -> String {
        inputs
            .iter()
            .map(|input| format!("'{input}'"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

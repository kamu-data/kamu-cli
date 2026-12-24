// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;

use crate::{
    ResourceHeaders,
    ResourceID,
    ResourceRetentionPolicy,
    ResourceSnapshot,
    ResourceSpecChangeRejectedError,
    ResourceStatus,
    ResourceStatusConflictError,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Takes the dataset a resource works on from its spec, if it has one
pub type TargetDatasetIdFn<TSpec> = fn(&TSpec) -> Option<odf::DatasetID>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait DeclarativeResource:
    Sized + Send + Sync + std::fmt::Debug + AsRef<Self::ResourceState>
{
    /// Resolved, stored shape — what `get`/`list` return and what a
    /// snapshot persists.
    type Spec: std::fmt::Debug + Send + Sync;
    /// Write-path shape decoded from a manifest/apply request, converted to
    /// `Spec` at projection time. Identical to `Spec` unless the resource has
    /// server-owned spec fields.
    type SpecInput: std::fmt::Debug + Send + Sync;
    type ResourceState: DeclarativeResourceState<Spec = Self::Spec>
        + TryFrom<ResourceSnapshot, Error = InternalError>
        + From<Self>;

    /// Whether a resource of the type may be created without a name. It is
    /// then named `<type>-<id>`, as ODF recommends, where `<type>` is the
    /// short name of the type in lowercase. An update by ID without a name
    /// keeps the stored one for every type.
    const GENERATES_NAMES: bool = false;

    /// The type's retention policy, which the node's configuration may
    /// override; `None` takes the node's default
    const RETENTION_POLICY: Option<ResourceRetentionPolicy> = None;

    /// Takes the dataset a resource works on from its spec; `None` for a type
    /// whose resources work on no dataset. Searches filter by it, and may list
    /// such resources to whoever can read the dataset, if the type's
    /// [`ResourceOperationGuard`](crate::ResourceOperationGuard) allows it
    const TARGET_DATASET_ID: Option<TargetDatasetIdFn<Self::Spec>> = None;

    /// Decides whether an apply may change the spec of an existing resource
    /// from `current` to `new`, which always differ. `new` is prepared but not
    /// validated yet. Stored events are not checked again, so the rule may
    /// become stricter later.
    fn validate_spec_change(
        _current: &Self::Spec,
        _new: &Self::Spec,
    ) -> Result<(), ResourceSpecChangeRejectedError> {
        Ok(())
    }

    fn id(&self) -> &ResourceID {
        self.as_ref().id()
    }

    fn headers(&self) -> &ResourceHeaders {
        self.as_ref().headers()
    }

    fn spec(&self) -> &Self::Spec {
        self.as_ref().spec()
    }

    fn status(&self) -> &ResourceStatus {
        self.as_ref().status()
    }

    /// The conflict of a writer that expects `expected_status_generation`
    /// with the resource's current status generation, if they differ
    fn status_conflict(
        &self,
        expected_status_generation: u64,
    ) -> Option<ResourceStatusConflictError> {
        let actual = self.headers().status_generation;
        (actual != expected_status_generation).then_some(ResourceStatusConflictError {
            expected: expected_status_generation,
            actual,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait DeclarativeResourceState: Send + Sync + std::fmt::Debug {
    type Spec: std::fmt::Debug + Send + Sync;

    fn id(&self) -> &ResourceID;

    fn headers(&self) -> &ResourceHeaders;
    fn headers_mut(&mut self) -> &mut ResourceHeaders;

    fn spec(&self) -> &Self::Spec;
    fn spec_mut(&mut self) -> &mut Self::Spec;

    fn status(&self) -> &ResourceStatus;
    fn status_mut(&mut self) -> &mut ResourceStatus;

    fn into_parts(self) -> (ResourceID, ResourceHeaders, Self::Spec, ResourceStatus)
    where
        Self: Sized;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Converts a resource's write-path `SpecInput` into its resolved, stored
/// `Spec`, filling any server-owned fields, but no defaults: those belong in
/// [`ResourceSpecPreApply`](crate::ResourceSpecPreApply). Mirrors
/// `ResourceHeadersExt::from_input`. For resource types where `Spec` and
/// `SpecInput` are the same type, this is the identity conversion.
pub trait ResourceSpecFromInput<TInput>: Sized {
    /// Fails when the input is not in the form the type stores, e.g. a
    /// reference its pre-apply hook should have resolved. A stored spec that
    /// fails here does not load.
    fn try_from_input(input: TInput) -> Result<Self, InternalError>;

    /// Inverse of `try_from_input`, used to re-derive a `SpecInput` from
    /// already-resolved server state. Not guaranteed lossless for types where
    /// `Spec` carries server-owned fields with no `SpecInput` counterpart.
    fn into_input(self) -> TInput;
}

/// Implements the identity `ResourceSpecFromInput<T> for T`. For every
/// resource except `VariableSet`/`SecretSet` (whose `SpecInput` is a distinct
/// type), `Spec` and `SpecInput` are the same type, so this avoids repeating
/// the same trivial impl per resource. Not a blanket `impl<T> ... for T`: that
/// form applies to *every* type in scope and collides with unrelated
/// same-named methods (e.g. `ResourceHeadersExt::from_input`).
#[macro_export]
macro_rules! declare_identity_resource_spec_from_input {
    ($ty:ty) => {
        impl $crate::ResourceSpecFromInput<$ty> for $ty {
            fn try_from_input(input: Self) -> Result<Self, ::internal_error::InternalError> {
                Ok(input)
            }

            fn into_input(self) -> Self {
                self
            }
        }
    };
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

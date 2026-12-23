// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;

use dill::{component, interface};
use internal_error::InternalError;
use kamu_resources::{
    ApplyResourceRejection,
    ApplyResourceRejectionCategory,
    ResourceSpecPreApplyContext,
};
use kamu_task_system::{
    ConcurrencyKey,
    TaskKindDocuments,
    TaskKindSpec,
    TaskManifestSpec,
    TaskResource,
    TaskResourceSpec,
    TaskSpecCanonicalizationError,
    TypedTaskKind,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Plugs a [`TypedTaskKind`] into the task system
#[component(pub)]
#[interface(dyn TaskKindSpec)]
pub struct TypedTaskKindSpec<K: TypedTaskKind> {
    _kind: PhantomData<fn() -> K>,
}

#[async_trait::async_trait]
impl<K: TypedTaskKind> TaskKindSpec for TypedTaskKindSpec<K> {
    fn kind(&self) -> &'static str {
        K::KIND
    }

    fn aliases(&self) -> &'static [&'static str] {
        K::ALIASES
    }

    fn same_spec(&self, current: &TaskResourceSpec, new: &TaskResourceSpec) -> bool {
        K::same_spec(current, new)
    }

    fn has_target(&self) -> bool {
        K::HAS_TARGET
    }

    fn check_manifest(
        &self,
        manifest: &TaskManifestSpec,
    ) -> Result<(), TaskSpecCanonicalizationError> {
        K::check_manifest(manifest)
    }

    async fn prepare(
        &self,
        spec: TaskResourceSpec,
        _context: &ResourceSpecPreApplyContext<'_, TaskResource>,
    ) -> Result<Result<TaskResourceSpec, ApplyResourceRejection>, InternalError> {
        Ok(
            K::canonicalized_spec(&spec).map_err(|e| ApplyResourceRejection {
                category: ApplyResourceRejectionCategory::BusinessValidationFailed,
                message: e.to_string(),
            }),
        )
    }

    fn concurrency_key(&self, spec: &TaskResourceSpec) -> Option<ConcurrencyKey> {
        K::concurrency_key(spec)
    }

    fn read_needs_maintain(&self) -> bool {
        K::READ_NEEDS_MAINTAIN
    }

    fn documents(&self) -> Option<TaskKindDocuments> {
        K::DOCUMENTS
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

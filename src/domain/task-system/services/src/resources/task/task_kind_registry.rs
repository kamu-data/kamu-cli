// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::sync::Arc;

use dill::component;
use kamu_task_system::TaskKindSpec;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task kinds that apply accepts: one per registered [`TaskKindSpec`].
/// Admission takes only those that also have a worker
pub struct TaskKindRegistry {
    kinds: BTreeMap<&'static str, Arc<dyn TaskKindSpec>>,
}

#[component(pub)]
impl TaskKindRegistry {
    /// # Panics
    /// If two plug-ins serve one kind: the catalog is misconfigured
    pub fn new(kinds: Vec<Arc<dyn TaskKindSpec>>) -> Self {
        let mut by_kind = BTreeMap::new();
        for kind in kinds {
            let name = kind.kind();
            assert!(
                by_kind.insert(name, kind).is_none(),
                "Two plug-ins serve the task kind {name}"
            );
        }
        Self { kinds: by_kind }
    }

    pub fn get(&self, kind: &str) -> Option<&dyn TaskKindSpec> {
        self.kinds.get(kind).map(AsRef::as_ref)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

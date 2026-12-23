// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::iter;
use std::sync::Arc;

use dill::component;
use kamu_task_system::{TaskKindSpec, TaskResourceSpec};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The task kinds that apply accepts: one per registered [`TaskKindSpec`],
/// found by its kind or an alias. Admission takes only those that also have a
/// worker
pub struct TaskKindRegistry {
    kinds: BTreeMap<&'static str, Arc<dyn TaskKindSpec>>,
}

#[component(pub)]
impl TaskKindRegistry {
    /// # Panics
    /// If two plug-ins serve one kind or alias, or two kinds share a name in the
    /// queue, where one worker would take the tasks of both: the catalog is
    /// misconfigured
    pub fn new(kinds: Vec<Arc<dyn TaskKindSpec>>) -> Self {
        let mut by_kind = BTreeMap::new();
        let mut by_queue_kind = BTreeMap::new();
        for kind in kinds {
            let name = kind.kind();
            let queue_kind = TaskResourceSpec::queue_kind(name)
                .unwrap_or_else(|_| panic!("A plug-in serves the invalid task kind {name}"));
            for spelling in iter::once(name).chain(kind.aliases().iter().copied()) {
                assert!(
                    by_kind.insert(spelling, kind.clone()).is_none(),
                    "Two plug-ins serve the task kind {spelling}"
                );
            }
            if let Some(other) = by_queue_kind.insert(queue_kind.clone(), name) {
                panic!("The task kinds {other} and {name} share the queue name {queue_kind}");
            }
        }
        Self { kinds: by_kind }
    }

    /// The plug-in of `kind`, written as its kind or an alias
    pub fn get(&self, kind: &str) -> Option<&dyn TaskKindSpec> {
        self.kinds.get(kind).map(AsRef::as_ref)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::marker::PhantomData;

    use kamu_task_system::{ProbeTaskKind, TypedTaskKind};

    use super::*;
    use crate::TypedTaskKindSpec;

    /// A kind with `Probe`'s spec, spelled as `S` says
    struct ProbeLikeTaskKind<S>(PhantomData<fn() -> S>);

    trait Spelling: Send + Sync + 'static {
        const KIND: &'static str;
        const ALIASES: &'static [&'static str];
    }

    impl<S: Spelling> TypedTaskKind for ProbeLikeTaskKind<S> {
        const KIND: &'static str = S::KIND;
        const ALIASES: &'static [&'static str] = S::ALIASES;
        const HAS_TARGET: bool = false;

        type Spec = <ProbeTaskKind as TypedTaskKind>::Spec;

        fn read_fields(
            fields: serde_json::Map<String, serde_json::Value>,
        ) -> Result<Self::Spec, serde_json::Error> {
            ProbeTaskKind::read_fields(fields)
        }

        fn write_fields(
            spec: &Self::Spec,
        ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
            ProbeTaskKind::write_fields(spec)
        }

        fn check_manifest_fields(
            fields: serde_json::Map<String, serde_json::Value>,
        ) -> Result<(), serde_json::Error> {
            ProbeTaskKind::check_manifest_fields(fields)
        }
    }

    /// Another kind whose name in the queue is `Probe`'s
    struct OtherProbe;

    impl Spelling for OtherProbe {
        const KIND: &'static str = "https://example.com/tasks/Probe";
        const ALIASES: &'static [&'static str] = &[];
    }

    struct Echo;

    impl Spelling for Echo {
        const KIND: &'static str = "Echo";
        const ALIASES: &'static [&'static str] = &["echo"];
    }

    /// A kind spelled the way [`Echo`] may be
    struct OtherEcho;

    impl Spelling for OtherEcho {
        const KIND: &'static str = "OtherEcho";
        const ALIASES: &'static [&'static str] = &["echo"];
    }

    fn plug_in<K: TypedTaskKind>() -> Arc<dyn TaskKindSpec> {
        Arc::new(TypedTaskKindSpec::<K>::new())
    }

    #[test]
    #[should_panic(expected = "Two plug-ins serve the task kind")]
    fn test_two_plug_ins_of_one_kind_are_refused() {
        TaskKindRegistry::new(vec![plug_in::<ProbeTaskKind>(), plug_in::<ProbeTaskKind>()]);
    }

    #[test]
    fn test_a_kind_is_found_by_its_aliases() {
        let registry = TaskKindRegistry::new(vec![plug_in::<ProbeLikeTaskKind<Echo>>()]);

        for spelling in ["Echo", "echo"] {
            assert_eq!(registry.get(spelling).map(TaskKindSpec::kind), Some("Echo"));
        }
        assert!(registry.get("ECHO").is_none());
    }

    #[test]
    #[should_panic(expected = "Two plug-ins serve the task kind echo")]
    fn test_two_kinds_of_one_alias_are_refused() {
        TaskKindRegistry::new(vec![
            plug_in::<ProbeLikeTaskKind<Echo>>(),
            plug_in::<ProbeLikeTaskKind<OtherEcho>>(),
        ]);
    }

    #[test]
    #[should_panic(expected = "share the queue name Probe")]
    fn test_two_kinds_of_one_queue_name_are_refused() {
        TaskKindRegistry::new(vec![
            plug_in::<ProbeTaskKind>(),
            plug_in::<ProbeLikeTaskKind<OtherProbe>>(),
        ]);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

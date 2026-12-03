// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use crate::{ResourceConditions, TypeRef, TypeUri};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Sets or removes named conditions of a resource and leaves the others as
/// they are. Each key appears once, so the last change to it wins
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResourceConditionsPatch {
    changes: BTreeMap<TypeUri, ResourceConditionPatchChange>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResourceConditionPatchChange {
    Set(Box<dyn odf::metadata::resources::ResourceExtension>),
    Remove,
}

impl ResourceConditionsPatch {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the condition under the key of its type
    pub fn set<C: odf::metadata::resources::ResourceConditionType>(mut self, condition: C) -> Self {
        self.changes.insert(
            TypeUri::new_unchecked(C::type_uri_str()),
            ResourceConditionPatchChange::Set(Box::new(condition)),
        );
        self
    }

    /// Removes a condition by key, so that a condition whose type is no longer
    /// known can still be removed
    pub fn remove(mut self, key: TypeUri) -> Self {
        self.changes
            .insert(key, ResourceConditionPatchChange::Remove);
        self
    }

    pub fn changes(&self) -> impl Iterator<Item = (&TypeUri, &ResourceConditionPatchChange)> {
        self.changes.iter()
    }

    /// Applies the patch and returns whether it changed any condition: setting
    /// a condition to the value it has, or removing an absent one, changes
    /// nothing
    pub fn apply_to(&self, conditions: &mut ResourceConditions) -> bool {
        let mut changed = false;

        for (key, change) in &self.changes {
            let entry_key = TypeRef::Uri(key.clone());
            let unchanged = match change {
                ResourceConditionPatchChange::Set(condition) => {
                    let value =
                        odf::metadata::resources::ResourceConditionValue::Typed(condition.clone());
                    if conditions.entries.get(&entry_key) == Some(&value) {
                        true
                    } else {
                        conditions.entries.insert(entry_key, value);
                        false
                    }
                }
                ResourceConditionPatchChange::Remove => {
                    conditions.entries.remove(&entry_key).is_none()
                }
            };
            changed |= !unchanged;
        }

        changed
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::marker::PhantomData;

    use pretty_assertions::assert_eq;

    use super::*;
    use crate::empty_resource_conditions;

    trait TestKey: std::fmt::Debug + Clone + PartialEq + Send + Sync + 'static {
        const URI: &'static str;
    }

    #[derive(Debug, Clone, PartialEq)]
    struct Kept;
    impl TestKey for Kept {
        const URI: &'static str = "https://test.kamu.dev/schemas/conditions/Kept";
    }

    #[derive(Debug, Clone, PartialEq)]
    struct Replaced;
    impl TestKey for Replaced {
        const URI: &'static str = "https://test.kamu.dev/schemas/conditions/Replaced";
    }

    #[derive(Debug, Clone, PartialEq)]
    struct Added;
    impl TestKey for Added {
        const URI: &'static str = "https://test.kamu.dev/schemas/conditions/Added";
    }

    /// A string condition under the key `K` names
    #[derive(Debug, Clone, PartialEq)]
    struct TestCondition<K: TestKey>(String, PhantomData<K>);

    impl<K: TestKey> TestCondition<K> {
        fn new(value: &str) -> Self {
            Self(value.to_string(), PhantomData)
        }
    }

    impl<K: TestKey> odf::metadata::resources::ResourceConditionType for TestCondition<K> {}

    impl<K: TestKey> odf::metadata::resources::ResourceExtensionType for TestCondition<K> {
        fn type_uri_str() -> &'static str {
            K::URI
        }

        fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
            Ok(serde_json::Value::String(self.0.clone()))
        }

        fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
            serde_json::from_value(value).map(|value: String| Self(value, PhantomData))
        }
    }

    fn key(name: &str) -> TypeUri {
        TypeUri::new_unchecked(&format!("https://test.kamu.dev/schemas/conditions/{name}"))
    }

    /// Conditions as loaded from storage: still JSON
    fn conditions(entries: &[(&str, &str)]) -> ResourceConditions {
        let mut conditions = empty_resource_conditions();
        for (name, value) in entries {
            conditions.entries.insert(
                TypeRef::Uri(key(name)),
                serde_json::Value::from(*value).into(),
            );
        }
        conditions
    }

    #[test]
    fn patch_changes_only_the_named_conditions() {
        let mut current = conditions(&[("Kept", "a"), ("Replaced", "b"), ("Removed", "c")]);

        let changed = ResourceConditionsPatch::new()
            .set(TestCondition::<Replaced>::new("b2"))
            .set(TestCondition::<Added>::new("d"))
            .remove(key("Removed"))
            .apply_to(&mut current);

        assert_eq!(
            current,
            conditions(&[("Kept", "a"), ("Replaced", "b2"), ("Added", "d")])
        );
        assert!(changed);
    }

    #[test]
    fn patch_to_the_current_conditions_changes_nothing() {
        let mut current = conditions(&[("Kept", "a")]);

        let changed = ResourceConditionsPatch::new()
            .set(TestCondition::<Kept>::new("a"))
            .remove(key("Absent"))
            .apply_to(&mut current);

        assert_eq!(current, conditions(&[("Kept", "a")]));
        assert!(!changed);
    }

    #[test]
    fn last_change_to_a_key_wins() {
        let mut current = conditions(&[("Kept", "a")]);

        ResourceConditionsPatch::new()
            .set(TestCondition::<Kept>::new("b"))
            .remove(key("Kept"))
            .apply_to(&mut current);

        assert_eq!(current, conditions(&[]));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

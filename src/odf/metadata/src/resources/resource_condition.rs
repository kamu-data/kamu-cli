// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::any::Any;
use std::fmt::Debug;

use crate::resources::{ResourceConditions, TypeRef, TypeUri};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A condition type known at compile time. ODF generates the implementation
/// for the conditions it defines; other crates implement it for their own.
///
/// Conversion goes through a JSON value rather than `Serialize` and
/// `Deserialize`: ODF DTOs have no serde of their own and are serialized
/// through their generated proxies, and conditions are stored and sent as
/// JSON, so a JSON value is the form every consumer needs.
pub trait ResourceConditionType: Clone + PartialEq + Debug + Send + Sync + 'static {
    /// Full schema URI of the condition, which is its key among the conditions
    fn type_uri_str() -> &'static str;

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error>;

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Object-safe view of a [`ResourceConditionType`], so conditions of different
/// types share one map.
///
/// It is a separate trait because [`ResourceConditionType`] needs `Sized`
/// (`from_json`, `Clone`) and a static URI, which a trait object cannot have.
/// Every [`ResourceConditionType`] gets it through the blanket implementation,
/// so nothing implements it by hand. Its methods carry a `condition_` prefix
/// so that calls on a concrete type never clash with
/// [`ResourceConditionType`]'s methods.
///
/// Readers get a concrete type back by downcasting through
/// [`Self::as_any`]; equality downcasts too, so two conditions are equal
/// only when they have the same type and equal values.
pub trait ResourceCondition: Debug + Send + Sync {
    fn condition_type_uri(&self) -> &'static str;

    fn condition_to_json(&self) -> Result<serde_json::Value, serde_json::Error>;

    fn clone_condition(&self) -> Box<dyn ResourceCondition>;

    fn as_any(&self) -> &dyn Any;

    fn condition_eq(&self, other: &dyn ResourceCondition) -> bool;
}

impl<T: ResourceConditionType> ResourceCondition for T {
    fn condition_type_uri(&self) -> &'static str {
        T::type_uri_str()
    }

    fn condition_to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        self.to_json()
    }

    fn clone_condition(&self) -> Box<dyn ResourceCondition> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn condition_eq(&self, other: &dyn ResourceCondition) -> bool {
        other
            .as_any()
            .downcast_ref::<T>()
            .is_some_and(|other| self == other)
    }
}

impl Clone for Box<dyn ResourceCondition> {
    fn clone(&self) -> Self {
        self.clone_condition()
    }
}

impl PartialEq for dyn ResourceCondition {
    fn eq(&self, other: &Self) -> bool {
        self.condition_eq(other)
    }
}

impl Eq for dyn ResourceCondition {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Value of one condition: typed once its type is known, or the stored JSON
/// while it is not.
///
/// Deserialization always yields `Unresolved`: mapping a key to a Rust type
/// needs a registry of condition types, which this crate does not have, so
/// the consumer resolves conditions after loading. A condition whose schema
/// is no longer registered stays `Unresolved` and can still be removed.
///
/// A typed value equals an unresolved one when it converts to the same JSON,
/// so a resolved and a freshly loaded copy of one condition compare equal.
#[derive(Debug, Clone)]
pub enum ResourceConditionValue {
    Typed(Box<dyn ResourceCondition>),
    Unresolved(serde_json::Value),
}

impl ResourceConditionValue {
    pub fn typed<C: ResourceConditionType>(condition: C) -> Self {
        Self::Typed(Box::new(condition))
    }

    /// The condition as `C`: the typed value, or the stored JSON decoded
    pub fn decode<C: ResourceConditionType>(&self) -> Result<C, serde_json::Error> {
        match self {
            Self::Typed(condition) => match condition.as_any().downcast_ref::<C>() {
                Some(condition) => Ok(condition.clone()),
                None => C::from_json(condition.condition_to_json()?),
            },
            Self::Unresolved(value) => C::from_json(value.clone()),
        }
    }

    pub fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        match self {
            Self::Typed(condition) => condition.condition_to_json(),
            Self::Unresolved(value) => Ok(value.clone()),
        }
    }
}

impl PartialEq for ResourceConditionValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Typed(a), Self::Typed(b)) => a == b,
            (Self::Unresolved(a), Self::Unresolved(b)) => a == b,
            (Self::Typed(typed), Self::Unresolved(json))
            | (Self::Unresolved(json), Self::Typed(typed)) => {
                typed.condition_to_json().is_ok_and(|value| value == *json)
            }
        }
    }
}

impl Eq for ResourceConditionValue {}

impl From<serde_json::Value> for ResourceConditionValue {
    fn from(value: serde_json::Value) -> Self {
        Self::Unresolved(value)
    }
}

impl From<ResourceConditionValue> for serde_json::Value {
    fn from(value: ResourceConditionValue) -> Self {
        match value {
            ResourceConditionValue::Typed(condition) => condition
                .condition_to_json()
                .expect("a typed condition always converts to JSON"),
            ResourceConditionValue::Unresolved(value) => value,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceConditions {
    /// The condition `C`, when it is set. A condition loaded from storage is
    /// still JSON and is decoded here, which fails when the stored value does
    /// not match `C`
    pub fn get<C: ResourceConditionType>(&self) -> Option<Result<C, serde_json::Error>> {
        self.entries
            .get(&Self::key::<C>())
            .map(ResourceConditionValue::decode)
    }

    pub fn set<C: ResourceConditionType>(&mut self, condition: C) {
        self.entries
            .insert(Self::key::<C>(), ResourceConditionValue::typed(condition));
    }

    pub fn remove<C: ResourceConditionType>(&mut self) -> Option<ResourceConditionValue> {
        self.entries.remove(&Self::key::<C>())
    }

    fn key<C: ResourceConditionType>() -> TypeRef {
        TypeRef::Uri(TypeUri::new_unchecked(C::type_uri_str()))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;

    #[derive(Debug, Clone, PartialEq)]
    struct Stage(String);

    impl ResourceConditionType for Stage {
        fn type_uri_str() -> &'static str {
            "https://test.kamu.dev/schemas/conditions/Stage"
        }

        fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
            Ok(serde_json::Value::String(self.0.clone()))
        }

        fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
            serde_json::from_value(value).map(Self)
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    struct Note(String);

    impl ResourceConditionType for Note {
        fn type_uri_str() -> &'static str {
            "https://test.kamu.dev/schemas/conditions/Note"
        }

        fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
            Ok(serde_json::Value::String(self.0.clone()))
        }

        fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
            serde_json::from_value(value).map(Self)
        }
    }

    fn typed<C: ResourceConditionType>(condition: C) -> ResourceConditionValue {
        ResourceConditionValue::typed(condition)
    }

    fn stored(value: serde_json::Value) -> ResourceConditionValue {
        value.into()
    }

    #[test]
    fn typed_value_equals_stored_value_with_the_same_json() {
        assert_eq!(typed(Stage("a".into())), stored(json!("a")));
        assert_eq!(stored(json!("a")), typed(Stage("a".into())));
        assert_ne!(typed(Stage("a".into())), stored(json!("b")));
    }

    #[test]
    fn typed_values_of_different_types_differ_even_with_the_same_json() {
        assert_eq!(typed(Stage("a".into())), typed(Stage("a".into())));
        assert_ne!(typed(Stage("a".into())), typed(Note("a".into())));
    }

    #[test]
    fn value_converts_to_its_json() {
        assert_eq!(
            serde_json::Value::from(typed(Stage("a".into()))),
            json!("a")
        );
        assert_eq!(
            serde_json::Value::from(stored(json!({ "x": 1 }))),
            json!({ "x": 1 })
        );
    }

    #[test]
    fn get_returns_a_typed_condition_or_decodes_a_stored_one() {
        let mut conditions = ResourceConditions {
            entries: std::collections::BTreeMap::new(),
        };
        assert!(conditions.get::<Stage>().is_none());

        conditions.set(Stage("typed".into()));
        assert_eq!(
            conditions.get::<Stage>().unwrap().unwrap(),
            Stage("typed".into())
        );

        conditions.entries.insert(
            TypeRef::Uri(TypeUri::new_unchecked(Stage::type_uri_str())),
            stored(json!("stored")),
        );
        assert_eq!(
            conditions.get::<Stage>().unwrap().unwrap(),
            Stage("stored".into())
        );

        conditions.entries.insert(
            TypeRef::Uri(TypeUri::new_unchecked(Stage::type_uri_str())),
            stored(json!(5)),
        );
        assert!(conditions.get::<Stage>().unwrap().is_err());
    }

    #[test]
    fn remove_drops_the_condition_of_the_type() {
        let mut conditions = ResourceConditions {
            entries: std::collections::BTreeMap::new(),
        };
        conditions.set(Stage("a".into()));
        conditions.set(Note("b".into()));

        conditions.remove::<Stage>();

        assert!(conditions.get::<Stage>().is_none());
        assert_eq!(conditions.get::<Note>().unwrap().unwrap(), Note("b".into()));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

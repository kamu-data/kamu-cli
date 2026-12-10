// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::any::Any;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Debug;

use crate::resources::{ResourceAnnotations, ResourceConditions, ResourceLabels, TypeRef, TypeUri};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A label, annotation or condition type known at compile time. ODF generates
/// the implementation for the ones it defines; other crates implement it for
/// their own. One of the kind traits ([`ResourceLabelType`],
/// [`ResourceAnnotationType`], [`ResourceConditionType`]) says which map the
/// type belongs to.
///
/// Conversion goes through a JSON value rather than `Serialize` and
/// `Deserialize`: ODF DTOs have no serde of their own and are serialized
/// through their generated proxies, and extensions are stored and sent as
/// JSON, so a JSON value is the form every consumer needs.
pub trait ResourceExtensionType: Clone + PartialEq + Debug + Send + Sync + 'static {
    /// Full schema URI of the extension, which is its key in the map
    fn type_uri_str() -> &'static str;

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error>;

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error>;
}

/// A [`ResourceExtensionType`] that is set in [`ResourceLabels`]
pub trait ResourceLabelType: ResourceExtensionType {}

/// A [`ResourceExtensionType`] that is set in [`ResourceAnnotations`]
pub trait ResourceAnnotationType: ResourceExtensionType {}

/// A [`ResourceExtensionType`] that is set in [`ResourceConditions`]
pub trait ResourceConditionType: ResourceExtensionType {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Object-safe view of a [`ResourceExtensionType`], so extensions of different
/// types share one map.
///
/// It is a separate trait because [`ResourceExtensionType`] needs `Sized`
/// (`from_json`, `Clone`) and a static URI, which a trait object cannot have.
/// Every [`ResourceExtensionType`] gets it through the blanket implementation,
/// so nothing implements it by hand. Its methods carry an `extension_` prefix
/// so that calls on a concrete type never clash with
/// [`ResourceExtensionType`]'s methods.
///
/// Readers get a concrete type back by downcasting through
/// [`Self::as_any`]; equality downcasts too, so two extensions are equal
/// only when they have the same type and equal values.
pub trait ResourceExtension: Debug + Send + Sync {
    fn extension_type_uri(&self) -> &'static str;

    fn extension_to_json(&self) -> Result<serde_json::Value, serde_json::Error>;

    fn clone_extension(&self) -> Box<dyn ResourceExtension>;

    fn as_any(&self) -> &dyn Any;

    fn extension_eq(&self, other: &dyn ResourceExtension) -> bool;
}

impl<T: ResourceExtensionType> ResourceExtension for T {
    fn extension_type_uri(&self) -> &'static str {
        T::type_uri_str()
    }

    fn extension_to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        self.to_json()
    }

    fn clone_extension(&self) -> Box<dyn ResourceExtension> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn extension_eq(&self, other: &dyn ResourceExtension) -> bool {
        other
            .as_any()
            .downcast_ref::<T>()
            .is_some_and(|other| self == other)
    }
}

impl Clone for Box<dyn ResourceExtension> {
    fn clone(&self) -> Self {
        self.clone_extension()
    }
}

impl PartialEq for dyn ResourceExtension {
    fn eq(&self, other: &Self) -> bool {
        self.extension_eq(other)
    }
}

impl Eq for dyn ResourceExtension {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Value of one label, annotation or condition: typed once its type is known,
/// or the stored JSON while it is not.
///
/// Deserialization always yields `Unresolved`: mapping a key to a Rust type
/// needs a registry of extension types, which this crate does not have, so
/// the consumer resolves values after loading. A value whose schema is no
/// longer registered stays `Unresolved` and can still be removed.
///
/// A typed value equals an unresolved one when it converts to the same JSON,
/// so a resolved and a freshly loaded copy of one value compare equal.
///
/// The kind of a value is checked where it enters a map: [`ResourceLabels`]
/// accepts only a [`ResourceLabelType`], and so on.
// TODO: Resolve values through a registry of extension types in the
// conversion from serde DTOs to domain DTOs, so that domain DTOs carry only
// typed values, and reject or strip unregistered types there, as configured
#[derive(Debug, Clone)]
pub enum ResourceExtensionValue {
    Typed(Box<dyn ResourceExtension>),
    Unresolved(serde_json::Value),
}

pub type ResourceLabelValue = ResourceExtensionValue;

pub type ResourceAnnotationValue = ResourceExtensionValue;

pub type ResourceConditionValue = ResourceExtensionValue;

impl ResourceExtensionValue {
    pub fn label<C: ResourceLabelType>(label: C) -> Self {
        Self::Typed(Box::new(label))
    }

    pub fn annotation<C: ResourceAnnotationType>(annotation: C) -> Self {
        Self::Typed(Box::new(annotation))
    }

    pub fn condition<C: ResourceConditionType>(condition: C) -> Self {
        Self::Typed(Box::new(condition))
    }

    /// The value as `C`: the typed value, or the stored JSON decoded
    pub fn decode<C: ResourceExtensionType>(&self) -> Result<C, serde_json::Error> {
        match self {
            Self::Typed(value) => match value.as_any().downcast_ref::<C>() {
                Some(value) => Ok(value.clone()),
                None => C::from_json(value.extension_to_json()?),
            },
            Self::Unresolved(value) => C::from_json(value.clone()),
        }
    }

    pub fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        match self {
            Self::Typed(value) => value.extension_to_json(),
            Self::Unresolved(value) => Ok(value.clone()),
        }
    }

    /// The value when its JSON form is a string; borrowed from a stored value
    pub fn as_string(&self) -> Option<Cow<'_, str>> {
        match self {
            Self::Typed(value) => {
                if let Ok(serde_json::Value::String(value)) = value.extension_to_json() {
                    Some(Cow::Owned(value))
                } else {
                    None
                }
            }
            Self::Unresolved(value) => value.as_str().map(Cow::Borrowed),
        }
    }
}

impl PartialEq for ResourceExtensionValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Typed(a), Self::Typed(b)) => a == b,
            (Self::Unresolved(a), Self::Unresolved(b)) => a == b,
            (Self::Typed(typed), Self::Unresolved(json))
            | (Self::Unresolved(json), Self::Typed(typed)) => {
                typed.extension_to_json().is_ok_and(|value| value == *json)
            }
        }
    }
}

/// Not transitive across forms: typed values of two different types are never
/// equal, even when each equals the same unresolved JSON. Values in one map
/// slot share a schema, so comparing them never mixes types.
impl Eq for ResourceExtensionValue {}

impl From<serde_json::Value> for ResourceExtensionValue {
    fn from(value: serde_json::Value) -> Self {
        Self::Unresolved(value)
    }
}

/// Panics when a typed value fails to convert, which only a broken
/// [`ResourceExtensionType::to_json`] does; [`ResourceExtensionValue::to_json`]
/// returns that error instead.
impl From<ResourceExtensionValue> for serde_json::Value {
    fn from(value: ResourceExtensionValue) -> Self {
        match value {
            ResourceExtensionValue::Typed(value) => value
                .extension_to_json()
                .expect("a typed extension value always converts to JSON"),
            ResourceExtensionValue::Unresolved(value) => value,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceLabels {
    /// The label `C`, when it is set. A label loaded from storage is still
    /// JSON and is decoded here, which fails when the stored value does not
    /// match `C`
    pub fn get<C: ResourceLabelType>(&self) -> Option<Result<C, serde_json::Error>> {
        get_extension(&self.entries)
    }

    pub fn set<C: ResourceLabelType>(&mut self, label: C) {
        self.entries
            .insert(extension_key::<C>(), ResourceExtensionValue::label(label));
    }

    pub fn remove<C: ResourceLabelType>(&mut self) -> Option<ResourceExtensionValue> {
        self.entries.remove(&extension_key::<C>())
    }
}

impl ResourceAnnotations {
    /// The annotation `C`, when it is set. An annotation loaded from storage
    /// is still JSON and is decoded here, which fails when the stored value
    /// does not match `C`
    pub fn get<C: ResourceAnnotationType>(&self) -> Option<Result<C, serde_json::Error>> {
        get_extension(&self.entries)
    }

    pub fn set<C: ResourceAnnotationType>(&mut self, annotation: C) {
        self.entries.insert(
            extension_key::<C>(),
            ResourceExtensionValue::annotation(annotation),
        );
    }

    pub fn remove<C: ResourceAnnotationType>(&mut self) -> Option<ResourceExtensionValue> {
        self.entries.remove(&extension_key::<C>())
    }
}

impl ResourceConditions {
    /// The condition `C`, when it is set. A condition loaded from storage is
    /// still JSON and is decoded here, which fails when the stored value does
    /// not match `C`
    pub fn get<C: ResourceConditionType>(&self) -> Option<Result<C, serde_json::Error>> {
        get_extension(&self.entries)
    }

    pub fn set<C: ResourceConditionType>(&mut self, condition: C) {
        self.entries.insert(
            extension_key::<C>(),
            ResourceExtensionValue::condition(condition),
        );
    }

    pub fn remove<C: ResourceConditionType>(&mut self) -> Option<ResourceExtensionValue> {
        self.entries.remove(&extension_key::<C>())
    }
}

fn get_extension<C: ResourceExtensionType>(
    entries: &BTreeMap<TypeRef, ResourceExtensionValue>,
) -> Option<Result<C, serde_json::Error>> {
    entries
        .get(&extension_key::<C>())
        .map(ResourceExtensionValue::decode)
}

fn extension_key<C: ResourceExtensionType>() -> TypeRef {
    TypeRef::Uri(TypeUri::new_unchecked(C::type_uri_str()))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;

    #[derive(Debug, Clone, PartialEq)]
    struct Stage(String);

    impl ResourceExtensionType for Stage {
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

    impl ResourceConditionType for Stage {}

    #[derive(Debug, Clone, PartialEq)]
    struct Note(String);

    impl ResourceExtensionType for Note {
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

    impl ResourceConditionType for Note {}

    fn typed<C: ResourceConditionType>(condition: C) -> ResourceExtensionValue {
        ResourceExtensionValue::condition(condition)
    }

    fn stored(value: serde_json::Value) -> ResourceExtensionValue {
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
            entries: BTreeMap::new(),
        };
        assert!(conditions.get::<Stage>().is_none());

        conditions.set(Stage("typed".into()));
        assert_eq!(
            conditions.get::<Stage>().unwrap().unwrap(),
            Stage("typed".into())
        );

        conditions
            .entries
            .insert(extension_key::<Stage>(), stored(json!("stored")));
        assert_eq!(
            conditions.get::<Stage>().unwrap().unwrap(),
            Stage("stored".into())
        );

        conditions
            .entries
            .insert(extension_key::<Stage>(), stored(json!(5)));
        assert!(conditions.get::<Stage>().unwrap().is_err());
    }

    #[test]
    fn remove_drops_the_condition_of_the_type() {
        let mut conditions = ResourceConditions {
            entries: BTreeMap::new(),
        };
        conditions.set(Stage("a".into()));
        conditions.set(Note("b".into()));

        conditions.remove::<Stage>();

        assert!(conditions.get::<Stage>().is_none());
        assert_eq!(conditions.get::<Note>().unwrap().unwrap(), Note("b".into()));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

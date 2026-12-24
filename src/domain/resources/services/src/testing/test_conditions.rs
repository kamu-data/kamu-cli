// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;

use kamu_resources::{
    RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI,
    ResourceConditionSchemaMeta,
    ResourceConditions,
    ResourceConditionsPatch,
    ResourceExtensionApplicationMeta,
    ResourceExtensionKind,
    ResourceExtensionScopeMeta,
    ResourceSchemaProvider,
    TypeRef,
    TypeUri,
};
use odf::metadata::resources::{ResourceConditionType, ResourceExtensionType};

use crate::testing::TestResource;
use crate::{
    RESOURCE_STATUS_EVENT_MAX_SIZE,
    ResourceExtensionSchemaDispatcherImpl,
    ResourceExtensionSchemaSpec,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A string condition, like a task's status: small and carried in messages
pub const TEST_STAGE_CONDITION_URI: &str =
    "https://test.kamu.dev/schemas/test/v1/conditions/TestStage";

pub fn test_stage_condition_key() -> TypeRef {
    TypeRef::Uri(TypeUri::new_unchecked(TEST_STAGE_CONDITION_URI))
}

/// An object condition, like a task's plan: larger, and named by key only in
/// messages
pub const TEST_PAYLOAD_CONDITION_URI: &str =
    "https://test.kamu.dev/schemas/test/v1/conditions/TestPayload";

/// A condition registered for no resource type
pub const TEST_UNKNOWN_CONDITION_URI: &str =
    "https://test.kamu.dev/schemas/test/v1/conditions/Unknown";

/// A condition registered for another resource type only
pub const TEST_OTHER_TYPE_CONDITION_URI: &str =
    "https://test.kamu.dev/schemas/test/v1/conditions/TestOtherType";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const TEST_RESOURCE_APPLICATIONS: &[ResourceExtensionApplicationMeta] =
    &[ResourceExtensionApplicationMeta {
        scope: ResourceExtensionScopeMeta::ResourceType {
            schema: TestResource::SCHEMA_STR,
        },
        preferred_name: None,
        aliases: &[],
    }];

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The stage a test controller records
#[derive(Debug, Clone, PartialEq)]
pub struct TestStageCondition(pub String);

impl TestStageCondition {
    pub fn new(stage: &str) -> Self {
        Self(stage.to_string())
    }

    /// The stage `conditions` record, if any
    pub fn of(conditions: &ResourceConditions) -> Option<String> {
        conditions.get::<Self>().map(|stage| stage.unwrap().0)
    }

    pub fn patch(stage: &str) -> ResourceConditionsPatch {
        ResourceConditionsPatch::new().set(Self::new(stage))
    }
}

impl ResourceConditionType for TestStageCondition {}

impl ResourceExtensionType for TestStageCondition {
    fn type_uri_str() -> &'static str {
        TEST_STAGE_CONDITION_URI
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        Ok(serde_json::Value::String(self.0.clone()))
    }

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value).map(Self)
    }
}

pub struct TestStageConditionSchema;

impl ResourceExtensionSchemaSpec for TestStageConditionSchema {
    type Value = TestStageCondition;

    const SCHEMA_ID: &'static str = TEST_STAGE_CONDITION_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = None;
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = TEST_RESOURCE_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: true,
        max_serialized_size: None,
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A larger condition that status messages do not carry
#[derive(Debug, Clone, PartialEq)]
pub struct TestPayloadCondition(pub serde_json::Map<String, serde_json::Value>);

impl TestPayloadCondition {
    pub fn new(payload: serde_json::Value) -> Self {
        let serde_json::Value::Object(payload) = payload else {
            panic!("payload must be an object: {payload}");
        };
        Self(payload)
    }
}

impl ResourceConditionType for TestPayloadCondition {}

impl ResourceExtensionType for TestPayloadCondition {
    fn type_uri_str() -> &'static str {
        TEST_PAYLOAD_CONDITION_URI
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        Ok(serde_json::Value::Object(self.0.clone()))
    }

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value).map(Self)
    }
}

pub struct TestPayloadConditionSchema;

impl ResourceExtensionSchemaSpec for TestPayloadConditionSchema {
    type Value = TestPayloadCondition;

    const SCHEMA_ID: &'static str = TEST_PAYLOAD_CONDITION_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = None;
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = TEST_RESOURCE_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: false,
        // Above the status event's limit, which a test can then reach
        max_serialized_size: Some(2 * RESOURCE_STATUS_EVENT_MAX_SIZE),
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const OTHER_TYPE_APPLICATIONS: &[ResourceExtensionApplicationMeta] =
    &[ResourceExtensionApplicationMeta {
        scope: ResourceExtensionScopeMeta::ResourceType {
            schema: "https://test.kamu.dev/schemas/test/v1/OtherResource",
        },
        preferred_name: None,
        aliases: &[],
    }];

pub struct TestOtherTypeConditionSchema;

impl ResourceExtensionSchemaSpec for TestOtherTypeConditionSchema {
    type Value = TestConditionAt<OtherTypeConditionUri>;

    const SCHEMA_ID: &'static str = TEST_OTHER_TYPE_CONDITION_URI;
    const KIND: ResourceExtensionKind = ResourceExtensionKind::Condition;
    const DOCUMENT: Option<&'static str> = None;
    const APPLICATIONS: &'static [ResourceExtensionApplicationMeta] = OTHER_TYPE_APPLICATIONS;
    const CONDITION: Option<ResourceConditionSchemaMeta> = Some(ResourceConditionSchemaMeta {
        carried: true,
        max_serialized_size: None,
    });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// URI of a [`TestConditionAt`]
pub trait TestConditionUri: std::fmt::Debug + Clone + PartialEq + Send + Sync + 'static {
    const URI: &'static str;
}

/// A condition the test resource must not accept: under an unknown URI, a
/// condition of another resource type, or a label
#[derive(Debug, Clone, PartialEq)]
pub struct TestConditionAt<U: TestConditionUri>(PhantomData<U>);

impl<U: TestConditionUri> Default for TestConditionAt<U> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<U: TestConditionUri> ResourceConditionType for TestConditionAt<U> {}

impl<U: TestConditionUri> ResourceExtensionType for TestConditionAt<U> {
    fn type_uri_str() -> &'static str {
        U::URI
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        Ok(serde_json::Value::String("running".to_string()))
    }

    fn from_json(_value: serde_json::Value) -> Result<Self, serde_json::Error> {
        Ok(Self::default())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct UnknownConditionUri;

impl TestConditionUri for UnknownConditionUri {
    const URI: &'static str = TEST_UNKNOWN_CONDITION_URI;
}

#[derive(Debug, Clone, PartialEq)]
pub struct OtherTypeConditionUri;

impl TestConditionUri for OtherTypeConditionUri {
    const URI: &'static str = TEST_OTHER_TYPE_CONDITION_URI;
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelUri;

impl TestConditionUri for LabelUri {
    const URI: &'static str = RESOURCE_LABEL_ENVIRONMENT_SCHEMA_URI;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn register_test_condition_schema_dispatchers(catalog_builder: &mut dill::CatalogBuilder) {
    catalog_builder.add::<ResourceExtensionSchemaDispatcherImpl<TestStageConditionSchema>>();
    catalog_builder.add::<ResourceExtensionSchemaDispatcherImpl<TestPayloadConditionSchema>>();
    catalog_builder.add::<ResourceExtensionSchemaDispatcherImpl<TestOtherTypeConditionSchema>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

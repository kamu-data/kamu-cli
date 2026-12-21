// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{ErrorIntoInternal, InternalError};
use odf::metadata::resources::{ResourceConditionType, ResourceExtensionType};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;

use crate::ResourceConditions;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI: &str =
    "https://kamu.dev/schemas/resource/v1alpha1/conditions/CreationProvenance";
pub const RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_DOC: &str =
    include_str!("../../../../../schemas/resource/v1alpha1/conditions/CreationProvenance.json");

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Who created a resource, and through which boundary. The server records it
/// in the conditions of the `Created` event, and no condition patch can set or
/// remove it, so it can be trusted as the creator's identity
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreationProvenance {
    /// The acting principal
    #[serde_as(as = "odf::metadata::serde::yaml::auth::PrincipalHandle")]
    pub principal: odf::metadata::auth::PrincipalHandle,
    pub origin: CreationOrigin,
}

impl CreationProvenance {
    /// The provenance recorded in `conditions`; `None` for a resource created
    /// before provenance was recorded. A value that does not decode is an
    /// error, never an unknown creator
    pub fn from_conditions(conditions: &ResourceConditions) -> Result<Option<Self>, InternalError> {
        conditions.get::<Self>().transpose().map_err(|err| {
            err.int_err()
                .with_context("Stored creation provenance does not decode")
        })
    }

    /// Whether the node created the resource by itself, such as for a flow,
    /// and not at someone's request
    pub fn is_internal(&self) -> bool {
        match self.origin {
            CreationOrigin::Internal { .. } => true,
            CreationOrigin::Api { .. } | CreationOrigin::Cli => false,
        }
    }
}

impl ResourceExtensionType for CreationProvenance {
    fn type_uri_str() -> &'static str {
        RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        serde_json::to_value(self)
    }

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        serde_json::from_value(value)
    }
}

impl ResourceConditionType for CreationProvenance {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The boundary a resource was created through
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields, rename_all_fields = "camelCase")]
pub enum CreationOrigin {
    /// A request to the node's API
    Api { api: CreationOriginApi },
    /// A local CLI command
    Cli,
    /// Work of the node itself
    Internal {
        /// Stable name of the producing component
        producer: String,
        /// Defined by the producer, such as the ID of the flow that created
        /// the resource
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The API a resource was created through
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CreationOriginApi {
    GraphQl,
    /// Any HTTP route other than GraphQL
    Rest,
    FlightSql,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TypeRef, TypeUri, empty_resource_conditions};

    #[test]
    fn test_creation_provenance_schema_document_stays_in_sync_with_code() {
        let document: serde_json::Value =
            serde_json::from_str(RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_DOC).unwrap();

        assert_eq!(
            document["$id"],
            RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI
        );
        assert_eq!(
            document["required"],
            serde_json::json!(["principal", "origin"])
        );

        let origin_kinds: Vec<_> = document["properties"]["origin"]["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .map(|variant| variant["properties"]["kind"]["const"].clone())
            .collect();
        let encoded_kinds = [
            CreationOrigin::Api {
                api: CreationOriginApi::GraphQl,
            },
            CreationOrigin::Cli,
            CreationOrigin::Internal {
                producer: "producer".to_string(),
                detail: None,
            },
        ]
        .map(|origin| serde_json::to_value(origin).unwrap()["kind"].clone());
        assert_eq!(origin_kinds, encoded_kinds);

        let apis = [
            CreationOriginApi::GraphQl,
            CreationOriginApi::Rest,
            CreationOriginApi::FlightSql,
        ]
        .map(|api| serde_json::to_value(api).unwrap());
        assert_eq!(
            document["properties"]["origin"]["oneOf"][0]["properties"]["api"]["enum"],
            serde_json::json!(apis)
        );
    }

    #[test]
    fn test_from_conditions_tells_absent_from_malformed() {
        let provenance = CreationProvenance {
            principal: odf::metadata::auth::PrincipalHandle {
                account: None,
                r#type: odf::metadata::auth::Node::type_uri().clone(),
                id: odf::ResourceID::new(uuid::Uuid::nil()),
                did: None,
                name: odf::metadata::resources::ResourceName::new_unchecked("node"),
            },
            origin: CreationOrigin::Cli,
        };
        let mut conditions = empty_resource_conditions();

        assert_eq!(
            CreationProvenance::from_conditions(&conditions).unwrap(),
            None
        );

        conditions.set(provenance.clone());
        assert_eq!(
            CreationProvenance::from_conditions(&conditions).unwrap(),
            Some(provenance)
        );

        conditions.entries.insert(
            TypeRef::Uri(TypeUri::new_unchecked(
                RESOURCE_CONDITION_CREATION_PROVENANCE_SCHEMA_URI,
            )),
            serde_json::json!({ "origin": { "kind": "Cli" } }).into(),
        );
        assert!(CreationProvenance::from_conditions(&conditions).is_err());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

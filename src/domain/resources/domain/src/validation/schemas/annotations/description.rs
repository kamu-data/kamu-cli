// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI: &str =
    "https://kamu.dev/schemas/resource/v1alpha1/annotations/Description";

pub const RESOURCE_ANNOTATION_DESCRIPTION_SHORT_NAME: &str = "description";

pub const RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_DOC: &str =
    include_str!("../../../../../schemas/resource/v1alpha1/annotations/Description.json");

pub(crate) const MAX_DESCRIPTION_LEN: usize = 4096;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A non-empty resource description of at most `MAX_DESCRIPTION_LEN`
/// characters
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Description(String);

impl Description {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DescriptionValidationError {
    #[error("description must be a string")]
    NotAString,

    #[error("description must not be empty")]
    Empty,

    #[error("description is too long: got {actual}, max is {max}")]
    TooLong { actual: usize, max: usize },
}

impl Description {
    /// Parses the stored or authored JSON, checking every rule of the schema
    pub fn parse(value: &serde_json::Value) -> Result<Self, DescriptionValidationError> {
        let description = value
            .as_str()
            .ok_or(DescriptionValidationError::NotAString)?;

        // An empty annotation carries no information; omitting the key says
        // the same thing without a stored value.
        if description.is_empty() {
            return Err(DescriptionValidationError::Empty);
        }

        let actual = description.chars().count();

        if actual > MAX_DESCRIPTION_LEN {
            return Err(DescriptionValidationError::TooLong {
                actual,
                max: MAX_DESCRIPTION_LEN,
            });
        }

        Ok(Self(description.to_string()))
    }
}

impl odf::metadata::resources::ResourceExtensionType for Description {
    fn type_uri_str() -> &'static str {
        RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI
    }

    fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        Ok(serde_json::Value::String(self.0.clone()))
    }

    fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        Self::parse(&value).map_err(serde::de::Error::custom)
    }
}

impl odf::metadata::resources::ResourceAnnotationType for Description {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[test]
    fn test_description_schema_document_stays_in_sync_with_code() {
        let document: serde_json::Value =
            serde_json::from_str(RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_DOC).unwrap();

        assert_eq!(document["$id"], RESOURCE_ANNOTATION_DESCRIPTION_SCHEMA_URI);
        assert_eq!(document["type"], "string");
        assert_eq!(document["minLength"], serde_json::json!(1));
        assert_eq!(
            document["maxLength"],
            serde_json::json!(MAX_DESCRIPTION_LEN)
        );
    }

    #[test]
    fn test_rejects_an_empty_description() {
        assert_matches!(
            Description::parse(&serde_json::json!("")),
            Err(DescriptionValidationError::Empty)
        );
    }

    #[test]
    fn test_accepts_a_non_empty_description() {
        assert_eq!(
            Description::parse(&serde_json::json!("hello"))
                .unwrap()
                .as_str(),
            "hello"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

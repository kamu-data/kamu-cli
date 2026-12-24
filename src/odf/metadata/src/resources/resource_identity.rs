// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::formats::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ResourceID
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg_attr(feature = "sqlx", derive(sqlx::Type))]
#[cfg_attr(feature = "sqlx", sqlx(transparent))]
#[derive(
    Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct ResourceID(uuid::Uuid);

impl ResourceID {
    pub fn new(uid: uuid::Uuid) -> Self {
        Self(uid)
    }

    /// For testing purposes only. Derives a deterministic ID from the seed, the
    /// same way as Kamu's `Account::seed_resource_id_from_name`, so seeded test
    /// owners match seeded accounts.
    #[cfg(any(feature = "testing", test))]
    pub fn new_seeded(seed: &[u8]) -> Self {
        Self(uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, seed))
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, multiformats::DeserializeError<Self>> {
        Self::try_from(bytes)
    }

    pub fn cheap_clone(&self) -> Self {
        *self
    }
}

impl cheap_clone::CheapClone for ResourceID {
    fn cheap_clone(&self) -> Self {
        *self
    }
}

impl_parse_error!(ResourceID);
impl_try_from_str!(ResourceID);

impl std::str::FromStr for ResourceID {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self::new(
            uuid::Uuid::parse_str(s).map_err(|e| Self::Err::new_from("invalid UUID", e))?,
        ))
    }
}

impl TryFrom<&[u8]> for ResourceID {
    type Error = multiformats::DeserializeError<Self>;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        Ok(Self::new(uuid::Uuid::from_slice(value).map_err(
            multiformats::DeserializeError::<Self>::new_from,
        )?))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl std::fmt::Display for ResourceID {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl AsRef<uuid::Uuid> for ResourceID {
    fn as_ref(&self) -> &uuid::Uuid {
        &self.0
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ResourceName
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

cheap_clone_str!(
    ResourceName,
    Grammar::match_resource_name,
    "case-insensitive"
);

impl ResourceName {
    // TODO: The ODF spec sets no limit, and parsing a name does not check it
    /// The longest name that can be stored
    pub const MAX_LEN: usize = 128;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "utoipa")]
impl utoipa::ToSchema for ResourceName {}

#[cfg(feature = "utoipa")]
impl utoipa::PartialSchema for ResourceName {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        use utoipa::openapi::schema::*;

        Schema::Object(
            ObjectBuilder::new()
                .schema_type(SchemaType::Type(Type::String))
                .examples([serde_json::json!("my-resource")])
                .build(),
        )
        .into()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg_attr(feature = "sqlx", derive(sqlx::FromRow))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetEntry {
    pub handle: odf::DatasetHandle,
    /// ID of the dataset resource, permanent once assigned
    pub resource_id: odf::ResourceID,
    pub created_at: DateTime<Utc>,
}

impl DatasetEntry {
    pub fn new(
        handle: odf::DatasetHandle,
        resource_id: odf::ResourceID,
        created_at: DateTime<Utc>,
    ) -> Self {
        Self {
            handle,
            resource_id,
            created_at,
        }
    }

    /// A fresh resource ID for a new entry; an existing entry keeps its own
    pub fn generate_resource_id() -> odf::ResourceID {
        odf::ResourceID::new(uuid::Uuid::new_v4())
    }

    /// The ODF handle of this entry, owned by `account`
    pub fn to_odf_handle(
        &self,
        account: odf::ResourceOwnerHandle,
    ) -> odf::metadata::datasets::DatasetHandle {
        odf::metadata::datasets::DatasetHandle {
            account,
            id: self.resource_id,
            did: self.handle.did.clone(),
            name: odf::metadata::resources::ResourceName::new_unchecked(self.handle.name.as_str()),
            kind: self.handle.kind,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "sqlx")]
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DatasetEntryRowModel {
    pub owner_id: odf::meta::resources::ResourceID,
    pub owner_did: odf::meta::auth::AccountDid,
    pub owner_name: odf::AccountName,
    pub resource_id: odf::meta::resources::ResourceID,
    pub did: odf::meta::datasets::DatasetDid,
    pub name: odf::DatasetName,
    pub created_at: DateTime<Utc>,
    pub kind: odf::DatasetKind,
}

#[cfg(feature = "sqlx")]
impl From<DatasetEntryRowModel> for DatasetEntry {
    fn from(
        DatasetEntryRowModel {
            resource_id,
            owner_id,
            owner_did,
            owner_name,
            did,
            name,
            created_at,
            kind,
        }: DatasetEntryRowModel,
    ) -> Self {
        Self {
            resource_id,
            handle: odf::DatasetHandle {
                account: odf::ResourceOwnerHandle {
                    r#type: odf::meta::auth::User::type_uri().cheap_clone(),
                    id: owner_id,
                    did: owner_did,
                    name: owner_name,
                },
                did,
                name,
                kind,
            },
            created_at,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

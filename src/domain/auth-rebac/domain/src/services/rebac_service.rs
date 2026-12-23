// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use internal_error::InternalError;
use kamu_accounts::Principal;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait RebacService: Send + Sync {
    async fn properties_count(&self) -> Result<usize, PropertiesCountError>;

    // Account
    async fn set_account_property(
        &self,
        account_id: &odf::AccountID,
        property_name: AccountPropertyName,
        property_value: &PropertyValue,
    ) -> Result<PropertiesMutationResult, SetEntityPropertyError>;

    async fn unset_account_property(
        &self,
        account_id: &odf::AccountID,
        property_name: AccountPropertyName,
    ) -> Result<PropertiesMutationResult, UnsetEntityPropertyError>;

    async fn get_account_properties(
        &self,
        account_id: &odf::AccountID,
    ) -> Result<AccountProperties, GetPropertiesError>;

    // Dataset
    async fn set_dataset_property(
        &self,
        dataset_id: &odf::DatasetID,
        property_name: DatasetPropertyName,
        property_value: &PropertyValue,
    ) -> Result<PropertiesMutationResult, SetEntityPropertyError>;

    async fn unset_dataset_property(
        &self,
        dataset_id: &odf::DatasetID,
        property_name: DatasetPropertyName,
    ) -> Result<PropertiesMutationResult, UnsetEntityPropertyError>;

    async fn delete_dataset_properties(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<PropertiesMutationResult, DeletePropertiesError>;

    async fn get_dataset_properties(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<DatasetProperties, GetPropertiesError>;

    async fn get_dataset_properties_by_ids(
        &self,
        dataset_ids: &[odf::DatasetID],
    ) -> Result<HashMap<odf::DatasetID, DatasetProperties>, GetPropertiesError>;

    // Relations
    async fn set_account_dataset_relation(
        &self,
        account_id: &odf::AccountID,
        relationship: AccountToDatasetRelation,
        dataset_id: &odf::DatasetID,
    ) -> Result<AccountDatasetRelationsMutationResult, UpsertEntitiesRelationsError>;

    async fn set_account_dataset_relations(
        &self,
        operations: &[SetAccountDatasetRelationsOperation<'_>],
    ) -> Result<AccountDatasetRelationsMutationResult, UpsertEntitiesRelationsError>;

    async fn unset_accounts_dataset_relations(
        &self,
        account_ids: &[&odf::AccountID],
        dataset_id: &odf::DatasetID,
    ) -> Result<AccountDatasetRelationsMutationResult, DeleteEntitiesRelationsError>;

    async fn unset_account_dataset_relations(
        &self,
        operations: &[UnsetAccountDatasetRelationsOperation<'_>],
    ) -> Result<AccountDatasetRelationsMutationResult, DeleteEntitiesRelationsError>;

    async fn get_account_dataset_relations(
        &self,
        account_id: &odf::AccountID,
    ) -> Result<Vec<EntityWithRelation>, SubjectEntityRelationsError>;

    async fn get_authorized_datasets_by_account_ids(
        &self,
        account_ids: &[&odf::AccountID],
    ) -> Result<HashMap<odf::AccountID, Vec<AuthorizedDataset>>, GetObjectEntityRelationsError>;

    async fn get_authorized_accounts(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<Vec<AuthorizedAccount>, GetObjectEntityRelationsError>;

    async fn get_authorized_accounts_by_ids(
        &self,
        dataset_ids: &[odf::DatasetID],
    ) -> Result<HashMap<odf::DatasetID, Vec<AuthorizedAccount>>, GetObjectEntityRelationsError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct SetAccountDatasetRelationsOperation<'a> {
    pub account_id: Cow<'a, odf::AccountID>,
    pub relationship: AccountToDatasetRelation,
    pub dataset_id: Cow<'a, odf::DatasetID>,
}

pub struct UnsetAccountDatasetRelationsOperation<'a> {
    pub account_id: Cow<'a, odf::AccountID>,
    pub dataset_id: Cow<'a, odf::DatasetID>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait RebacServiceExt {
    async fn is_account_admin(
        &self,
        account_id: &odf::AccountID,
    ) -> Result<bool, GetPropertiesError>;

    /// Whether the principal is an administrator: the node always is, an
    /// anonymous principal never is
    async fn is_principal_admin(&self, principal: &Principal) -> Result<bool, GetPropertiesError>;

    /// [`Self::is_principal_admin`] of a principal as ODF names it; one of a
    /// type this node has no accounts for is no administrator
    async fn is_principal_handle_admin(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
    ) -> Result<bool, GetPropertiesError>;

    async fn can_provision_accounts(
        &self,
        account_id: &odf::AccountID,
    ) -> Result<bool, GetPropertiesError>;
}

#[async_trait::async_trait]
impl<T: RebacService + ?Sized> RebacServiceExt for T {
    async fn is_account_admin(
        &self,
        account_id: &odf::AccountID,
    ) -> Result<bool, GetPropertiesError> {
        let account_properties = self.get_account_properties(account_id).await?;
        Ok(account_properties.is_admin)
    }

    async fn is_principal_admin(&self, principal: &Principal) -> Result<bool, GetPropertiesError> {
        match principal {
            Principal::Node => Ok(true),
            Principal::Anonymous => Ok(false),
            Principal::User(account_handle) => self.is_account_admin(&account_handle.did).await,
        }
    }

    async fn is_principal_handle_admin(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
    ) -> Result<bool, GetPropertiesError> {
        match Principal::try_from(principal) {
            Ok(principal) => self.is_principal_admin(&principal).await,
            Err(_) => Ok(false),
        }
    }

    async fn can_provision_accounts(
        &self,
        account_id: &odf::AccountID,
    ) -> Result<bool, GetPropertiesError> {
        let account_properties = self.get_account_properties(account_id).await?;
        Ok(account_properties.is_admin || account_properties.can_provision_accounts)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountProperties {
    pub is_admin: bool,
    pub can_provision_accounts: bool,
}

impl AccountProperties {
    pub fn apply(&mut self, name: AccountPropertyName, value: &PropertyValue) {
        match name {
            AccountPropertyName::IsAdmin => {
                self.is_admin = value == PROPERTY_VALUE_BOOLEAN_TRUE;
            }
            AccountPropertyName::CanProvisionAccounts => {
                self.can_provision_accounts = value == PROPERTY_VALUE_BOOLEAN_TRUE;
            }
        }
    }

    pub fn as_property_value<'a>(&self, name: AccountPropertyName) -> PropertyValue<'a> {
        let value = match name {
            AccountPropertyName::IsAdmin => self.is_admin,
            AccountPropertyName::CanProvisionAccounts => self.can_provision_accounts,
        };

        boolean_property_value(value)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetProperties {
    pub allows_anonymous_read: bool,
    pub allows_public_read: bool,
}

impl DatasetProperties {
    pub fn apply(&mut self, name: DatasetPropertyName, value: &PropertyValue) {
        match name {
            DatasetPropertyName::AllowsAnonymousRead => {
                self.allows_anonymous_read = value == PROPERTY_VALUE_BOOLEAN_TRUE;
            }
            DatasetPropertyName::AllowsPublicRead => {
                self.allows_public_read = value == PROPERTY_VALUE_BOOLEAN_TRUE;
            }
        }
    }

    pub fn as_property_value<'a>(&self, name: DatasetPropertyName) -> PropertyValue<'a> {
        let value = match name {
            DatasetPropertyName::AllowsAnonymousRead => self.allows_anonymous_read,
            DatasetPropertyName::AllowsPublicRead => self.allows_public_read,
        };

        boolean_property_value(value)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorizedAccount {
    pub account_id: odf::AccountID,
    pub role: AccountToDatasetRelation,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedDataset {
    pub dataset_id: odf::DatasetID,
    pub role: AccountToDatasetRelation,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AccountDatasetRelationsMutationResult {
    pub changed_dataset_ids: HashSet<odf::DatasetID>,
}

impl AccountDatasetRelationsMutationResult {
    pub fn from_dataset_id(dataset_id: odf::DatasetID) -> Self {
        Self {
            changed_dataset_ids: HashSet::from([dataset_id]),
        }
    }

    pub fn new(changed_dataset_ids: HashSet<odf::DatasetID>) -> Self {
        Self {
            changed_dataset_ids,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.changed_dataset_ids.is_empty()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PropertiesMutationResult {
    pub changed: bool,
}

impl PropertiesMutationResult {
    pub fn changed() -> Self {
        Self { changed: true }
    }

    pub fn unchanged() -> Self {
        Self { changed: false }
    }

    pub fn is_changed(&self) -> bool {
        self.changed
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum UnsetEntityPropertyError {
    #[error(transparent)]
    NotFound(EntityNotFoundError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum DeletePropertiesError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
pub enum GetPropertiesError {
    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

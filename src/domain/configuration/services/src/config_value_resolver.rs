// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt::Display;
use std::sync::Arc;

use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_accounts::AccountService;
use kamu_configuration::{
    ConfigValueNotFoundError,
    ConfigValueResolver,
    GetConfigValueError,
    InvalidValueRefError,
    ResolveValueHandleError,
    SecretExt,
    SecretSetResource,
    SecretSetSpec,
    VariableSetResource,
    VariableSetSpec,
};
use kamu_datasets::SecretsEncryptionConfig;
use kamu_resources::{
    GenericResourceQueryService,
    ResourceAccountAccessPort,
    ResourceID,
    ResourceOperationError,
    ResourceOwnerRef,
    ResourceSchemaProvider,
    ResourceSnapshot,
    TypeRef,
    TypeUri,
    resource_type_name,
};
use secrecy::SecretString;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ConfigValueResolver)]
pub struct ConfigValueResolverImpl {
    account_service: Arc<dyn AccountService>,
    generic_resource_query_service: Arc<dyn GenericResourceQueryService>,
    resource_account_access_port: Arc<dyn ResourceAccountAccessPort>,
    secrets_encryption_config: Arc<SecretsEncryptionConfig>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ConfigValueResolverImpl {
    async fn find_set_id(
        &self,
        value_ref: &odf::metadata::config::ValueRef,
        default_account_id: &odf::AccountID,
    ) -> Result<Option<ResourceID>, ResolveValueHandleError> {
        if let Some(id) = value_ref.id {
            return Ok(Some(id));
        }

        let Some(name) = &value_ref.name else {
            return Err(invalid_ref("it has no ID or name"));
        };
        let Some(type_ref) = &value_ref.r#type else {
            return Err(invalid_ref("it has a name, but no type"));
        };
        let Some(schema) = find_set_type(type_ref)? else {
            return Err(invalid_ref("its type is neither VariableSet nor SecretSet"));
        };
        let Some(account_id) = self
            .find_account_id(value_ref.account.as_ref(), default_account_id)
            .await?
        else {
            return Ok(None);
        };

        let maybe_id = self
            .generic_resource_query_service
            .find_resource_id_by_name(&account_id, schema, name)
            .await?;
        Ok(maybe_id)
    }

    /// `None` when no such account exists
    async fn find_account_id(
        &self,
        maybe_account_ref: Option<&ResourceOwnerRef>,
        default_account_id: &odf::AccountID,
    ) -> Result<Option<odf::AccountID>, ResolveValueHandleError> {
        let Some(account_ref) = maybe_account_ref else {
            return Ok(Some(default_account_id.clone()));
        };
        if let Some(did) = &account_ref.did {
            return Ok(Some(did.clone()));
        }
        let Some(name) = &account_ref.name else {
            return Err(invalid_ref("its account has no DID or name"));
        };
        let maybe_account_id = self.account_service.find_account_id_by_name(name).await?;
        Ok(maybe_account_id)
    }

    /// `None` also for a set that is being deleted, or that the principal may
    /// not use
    async fn find_usable_set(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        id: &ResourceID,
    ) -> Result<Option<ResourceSnapshot>, InternalError> {
        let Some(snapshot) = self
            .generic_resource_query_service
            .get_snapshot_by_id(id)
            .await?
        else {
            return Ok(None);
        };
        if snapshot.headers.deletion_requested_at.is_some()
            || !set_types().contains(&&snapshot.schema)
        {
            return Ok(None);
        }

        match self
            .resource_account_access_port
            .check_can_use_account(principal, &snapshot.headers.account)
            .await
        {
            Ok(()) => Ok(Some(snapshot)),
            Err(ResourceOperationError::NotFound(_) | ResourceOperationError::Access(_)) => {
                Ok(None)
            }
            Err(ResourceOperationError::Internal(e)) => Err(e),
        }
    }

    fn read_value(
        &self,
        set: ResourceSnapshot,
        key: &str,
    ) -> Result<Option<SecretString>, InternalError> {
        if set.schema == *VariableSetResource::type_uri() {
            let spec: VariableSetSpec = serde_json::from_value(set.spec).int_err()?;
            let mut variables = spec.into_dto().variables.entries;
            return Ok(variables.remove(key).map(|variable| variable.value.into()));
        }

        let spec: SecretSetSpec = serde_json::from_value(set.spec).int_err()?;
        let secrets = spec.into_dto().secrets.entries;
        let Some(secret) = secrets.get(key) else {
            return Ok(None);
        };
        let cryptor = self.secrets_encryption_config.new_secret_cryptor()?;
        let plaintext = String::from_utf8(secret.decrypt_plaintext_bytes(&cryptor)?)
            // The error itself holds the value
            .map_err(|e| e.utf8_error().int_err())?;
        Ok(Some(plaintext.into()))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ConfigValueResolver for ConfigValueResolverImpl {
    async fn resolve_value_handle(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        value_ref: &odf::metadata::config::ValueRef,
        default_account_id: &odf::AccountID,
    ) -> Result<odf::metadata::config::ValueHandle, ResolveValueHandleError> {
        if value_ref.path.is_none() {
            return Err(invalid_ref("it has no path to a value"));
        }

        let maybe_set = match self.find_set_id(value_ref, default_account_id).await? {
            Some(id) => self.find_usable_set(principal, &id).await?,
            None => None,
        };
        let set = maybe_set.ok_or_else(|| set_not_found(value_ref))?;
        if let Some(type_ref) = &value_ref.r#type
            && find_set_type(type_ref)? != Some(&set.schema)
        {
            return Err(set_not_found(value_ref).into());
        }

        Ok(odf::metadata::config::ValueHandle {
            account: set.headers.account,
            r#type: set.schema,
            id: set.id,
            name: set.headers.name,
            path: value_ref.path.clone(),
        })
    }

    async fn get_value(
        &self,
        principal: &odf::metadata::auth::PrincipalHandle,
        value_handle: &odf::metadata::config::ValueHandle,
    ) -> Result<SecretString, GetConfigValueError> {
        let set_description = describe_set(
            resource_type_name(&value_handle.r#type)?.as_str(),
            &value_handle.name,
        );

        let Some(set) = self.find_usable_set(principal, &value_handle.id).await? else {
            return Err(ConfigValueNotFoundError {
                description: set_description,
            }
            .into());
        };

        let key = value_handle.path.as_deref().unwrap_or_default();
        let value = self
            .read_value(set, key)?
            .ok_or_else(|| ConfigValueNotFoundError {
                description: format!("Value '{key}' of {set_description}"),
            })?;
        Ok(value)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn set_types() -> [&'static TypeUri; 2] {
    [
        VariableSetResource::type_uri(),
        SecretSetResource::type_uri(),
    ]
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `None` when the reference names another type
fn find_set_type(type_ref: &TypeRef) -> Result<Option<&'static TypeUri>, InternalError> {
    for set_type in set_types() {
        let matches = match type_ref {
            TypeRef::Uri(uri) => uri == set_type,
            TypeRef::Name(name) => *name == resource_type_name(set_type)?,
        };
        if matches {
            return Ok(Some(set_type));
        }
    }
    Ok(None)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn invalid_ref(reason: &'static str) -> ResolveValueHandleError {
    InvalidValueRefError { reason }.into()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names the set the way the reference does, whether it exists or not
fn set_not_found(value_ref: &odf::metadata::config::ValueRef) -> ConfigValueNotFoundError {
    let type_name = match &value_ref.r#type {
        Some(TypeRef::Uri(uri)) => {
            resource_type_name(uri).map_or_else(|_| uri.to_string(), |name| name.to_string())
        }
        Some(TypeRef::Name(name)) => name.to_string(),
        None => "Set".to_string(),
    };
    let description = match (&value_ref.id, &value_ref.name) {
        (Some(id), _) => describe_set(&type_name, id),
        (None, Some(name)) => describe_set(&type_name, name),
        (None, None) => type_name,
    };
    ConfigValueNotFoundError { description }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn describe_set(type_name: &str, id_or_name: impl Display) -> String {
    format!("{type_name} '{id_or_name}'")
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

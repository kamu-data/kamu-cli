// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use crypto_utils::{AesGcmEncryptor, Encryptor};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_accounts::{AccountService, Principal};
use kamu_configuration::{
    LegacyConfigTargetDataset,
    Secret,
    SecretExt,
    SecretSetResource,
    SecretSetSpecInput,
    Variable,
    VariableSetResource,
    VariableSetSpecInput,
};
use kamu_core::RequestOrigin;
use kamu_datasets::{
    CreateDatasetEnvVarError,
    DatasetEntry,
    DatasetEntryRepository,
    DatasetEnvVar,
    DatasetEnvVarAlreadyExistsError,
    DatasetEnvVarConcurrentModificationError,
    DatasetEnvVarMutationAdapter,
    DatasetEnvVarNotFoundError,
    DatasetEnvVarSpecResolver,
    DatasetEnvVarUpsertResult,
    DatasetEnvVarValidationError,
    DatasetEnvVarValue,
    DeleteDatasetEnvVarError,
    GetDatasetEntryError,
    GetDatasetEnvVarError,
    SecretsEncryptionConfig,
    UpsertDatasetEnvVarError,
    UpsertDatasetEnvVarStatus,
};
use kamu_resources::{
    ApplyResourceAccessCheck,
    ApplyResourceAccountSource,
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourcePrecondition,
    ApplyResourceUseCase,
    ApplyResourceUseCaseError,
    CreationProvenance,
    DeclarativeResourceState,
    EventSourcedResource,
    GenericResourceQueryService,
    RequestResourcesDeletionUseCase,
    ResourceHeaders,
    ResourceHeadersExt,
    ResourceHeadersInput,
    ResourceID,
    ResourceName,
    ResourceRef,
    ResourceSchemaProvider,
    ResourceSpecFromInput,
    TypeUri,
    TypedResourceQueryService,
};
use kamu_resources_services::request_creation_provenance;
use secrecy::ExposeSecret;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn DatasetEnvVarMutationAdapter)]
pub struct DatasetEnvVarMutationAdapterImpl {
    variable_set_query_service: Arc<dyn TypedResourceQueryService<VariableSetResource>>,
    apply_variable_set_use_case: Arc<dyn ApplyResourceUseCase<VariableSetResource>>,
    request_variable_sets_deletion_use_case:
        Arc<dyn RequestResourcesDeletionUseCase<VariableSetResource>>,
    secret_set_query_service: Arc<dyn TypedResourceQueryService<SecretSetResource>>,
    apply_secret_set_use_case: Arc<dyn ApplyResourceUseCase<SecretSetResource>>,
    request_secret_sets_deletion_use_case:
        Arc<dyn RequestResourcesDeletionUseCase<SecretSetResource>>,
    dataset_entry_repository: Arc<dyn DatasetEntryRepository>,
    account_service: Arc<dyn AccountService>,
    generic_resource_query_service: Arc<dyn GenericResourceQueryService>,
    spec_resolver: Arc<dyn DatasetEnvVarSpecResolver>,
    secrets_encryption_config: Arc<SecretsEncryptionConfig>,
    principal: Arc<Principal>,
    request_origin: Arc<RequestOrigin>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl DatasetEnvVarMutationAdapter for DatasetEnvVarMutationAdapterImpl {
    async fn upsert_env_var(
        &self,
        dataset_id: &odf::DatasetID,
        key: &str,
        value: &DatasetEnvVarValue,
    ) -> Result<DatasetEnvVarUpsertResult, UpsertDatasetEnvVarError> {
        let dataset_entry = self.get_dataset_entry(dataset_id).await?;

        self.write_env_var(&dataset_entry, key, value, EnvVarWriteMode::Upsert)
            .await
            .map_err(|err| match err {
                // Only a create refuses an existing key
                CreateDatasetEnvVarError::AlreadyExists(e) => {
                    UpsertDatasetEnvVarError::Internal(e.int_err())
                }
                CreateDatasetEnvVarError::Validation(e) => UpsertDatasetEnvVarError::Validation(e),
                CreateDatasetEnvVarError::ConcurrentModification(e) => {
                    UpsertDatasetEnvVarError::ConcurrentModification(e)
                }
                CreateDatasetEnvVarError::Internal(e) => UpsertDatasetEnvVarError::Internal(e),
            })
    }

    async fn create_env_var(
        &self,
        dataset_id: &odf::DatasetID,
        key: &str,
        value: &DatasetEnvVarValue,
    ) -> Result<DatasetEnvVar, CreateDatasetEnvVarError> {
        let dataset_entry = self.get_dataset_entry(dataset_id).await?;

        // A key is taken when the dataset's environment resolves it, from the
        // legacy sets or from any other set targeting the dataset. The write
        // re-checks the legacy sets under its precondition, so a key created in
        // them after this lookup is still refused.
        match self
            .spec_resolver
            .get_env_var_by_entry_key(dataset_id, key)
            .await
        {
            Ok(_) => return Err(Self::already_exists(key)),
            Err(GetDatasetEnvVarError::NotFound(_)) => {}
            Err(GetDatasetEnvVarError::Internal(err)) => return Err(err.into()),
        }

        let upsert_result = self
            .write_env_var(&dataset_entry, key, value, EnvVarWriteMode::Create)
            .await?;
        Ok(upsert_result.dataset_env_var)
    }

    async fn delete_env_var(
        &self,
        dataset_id: &odf::DatasetID,
        dataset_env_var_key: &str,
    ) -> Result<(), DeleteDatasetEnvVarError> {
        // Resolved once and threaded down: every lookup below is scoped to the
        // dataset owner, and re-fetching the entry per lookup would query the
        // same row up to three times in one call.
        let owner_id = self.get_dataset_entry(dataset_id).await?.handle.account.did;

        // Try deleting as a variable
        let was_variable = self
            .delete_if_variable(dataset_id, &owner_id, dataset_env_var_key)
            .await?;
        if was_variable {
            return Ok(());
        }

        // Maybe it's a secret then?
        let was_secret = self
            .delete_if_secret(dataset_id, &owner_id, dataset_env_var_key)
            .await?;
        if was_secret {
            return Ok(());
        }

        Err(DeleteDatasetEnvVarError::NotFound(
            DatasetEnvVarNotFoundError {
                dataset_env_var_key: dataset_env_var_key.to_string(),
            },
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl DatasetEnvVarMutationAdapterImpl {
    pub fn legacy_variable_set_resource_name(dataset_id: &odf::DatasetID) -> ResourceName {
        ResourceName::new_unchecked(&format!("legacy-vars-{}", dataset_id.as_multibase()))
    }

    pub fn legacy_secret_set_resource_name(dataset_id: &odf::DatasetID) -> ResourceName {
        ResourceName::new_unchecked(&format!("legacy-secrets-{}", dataset_id.as_multibase()))
    }

    /// The set as stored in its spec.
    ///
    /// Not the projection: this feeds read-modify-write applies, so a
    /// pre-reconcile read would rebuild the spec without any entry added since
    /// and silently retract it.
    async fn load_set<R: EventSourcedResource>(
        query_service: &dyn TypedResourceQueryService<R>,
        owner_id: &odf::AccountID,
        resource_id: &ResourceID,
    ) -> Result<(ResourceHeaders, R::Spec), InternalError> {
        let (_, headers, spec, _) = query_service
            .get_state_by_id(owner_id.clone(), resource_id)
            .await
            .int_err()?
            .into_parts();
        Ok((headers, spec))
    }

    /// Variable and secret sets are created on behalf of the caller
    fn creation_provenance(&self) -> Result<CreationProvenance, InternalError> {
        request_creation_provenance(&self.principal, &self.request_origin)
    }

    /// Writes a set read earlier, as long as it is still in the state
    /// `precondition` describes, so a concurrent write is never overwritten
    async fn apply_set<R>(
        apply_use_case: &dyn ApplyResourceUseCase<R>,
        params: ApplyResourceParams<R>,
        precondition: ApplyResourcePrecondition,
    ) -> Result<ResourceID, EnvVarSetWriteError>
    where
        R: EventSourcedResource + ResourceSchemaProvider,
        ApplyResourceUseCaseError<R>: std::error::Error + Send + Sync + 'static,
    {
        let decision = match apply_use_case
            .apply_with_precondition(params, precondition)
            .await
        {
            Ok(decision) => decision,
            Err(ApplyResourceUseCaseError::ConcurrentModification(_)) => {
                return Err(EnvVarSetWriteError::ConcurrentModification);
            }
            Err(
                err @ (ApplyResourceUseCaseError::InvalidHeaders(_)
                | ApplyResourceUseCaseError::LoadFailed(_)
                | ApplyResourceUseCaseError::ResourceIDNotFound(_)
                | ApplyResourceUseCaseError::ResourceTypeMismatch(_)
                | ApplyResourceUseCaseError::Access(_)
                | ApplyResourceUseCaseError::Internal(_)),
            ) => return Err(err.int_err().into()),
        };

        match decision {
            ApplyResourceApplicationDecision::Applied(result) => Ok(result.id),
            ApplyResourceApplicationDecision::Rejected(rejection) => {
                Err(
                    format!("{} apply rejected: {}", R::type_uri(), rejection.message)
                        .int_err()
                        .into(),
                )
            }
        }
    }

    async fn write_env_var(
        &self,
        dataset_entry: &DatasetEntry,
        key: &str,
        value: &DatasetEnvVarValue,
        mode: EnvVarWriteMode,
    ) -> Result<DatasetEnvVarUpsertResult, CreateDatasetEnvVarError> {
        match value {
            DatasetEnvVarValue::Regular(plaintext) => {
                self.upsert_variable(
                    &dataset_entry.handle.did,
                    key,
                    plaintext,
                    &dataset_entry.handle.account.did,
                    &dataset_entry.handle.account.name,
                    mode,
                )
                .await
            }
            DatasetEnvVarValue::Secret(secret) => {
                self.upsert_secret(
                    &dataset_entry.handle.did,
                    key,
                    secret.expose_secret(),
                    &dataset_entry.handle.account.did,
                    &dataset_entry.handle.account.name,
                    mode,
                )
                .await
            }
        }
    }

    async fn upsert_variable(
        &self,
        dataset_id: &odf::DatasetID,
        key: &str,
        plaintext: &str,
        account_did: &odf::AccountID,
        account_name: &odf::AccountName,
        mode: EnvVarWriteMode,
    ) -> Result<DatasetEnvVarUpsertResult, CreateDatasetEnvVarError> {
        let resource_name = Self::legacy_variable_set_resource_name(dataset_id);
        let LoadedEnvVarSet {
            id: existing_id,
            precondition,
            entries: mut variables,
            owner_references,
        } = self.load_variable_set(account_did, &resource_name).await?;

        let exists_as_variable = variables.contains_key(key);

        let existed_as_secret = match mode {
            EnvVarWriteMode::Upsert => {
                EnvVarSetRules::VARIABLES.check_entry(&variables, key, plaintext)?;

                // If key is new to variables, it may be a class conversion from
                // secret → variable
                if exists_as_variable {
                    false
                } else {
                    self.delete_if_secret(dataset_id, account_did, key).await?
                }
            }
            EnvVarWriteMode::Create => {
                if exists_as_variable
                    || self
                        .find_secret(dataset_id, account_did, key)
                        .await?
                        .is_some()
                {
                    return Err(Self::already_exists(key));
                }
                EnvVarSetRules::VARIABLES.check_entry(&variables, key, plaintext)?;
                false
            }
        };

        let is_new_key = !exists_as_variable && !existed_as_secret;

        variables.insert(
            key.to_string(),
            Variable {
                value: plaintext.to_string(),
            },
        );

        let new_spec = VariableSetSpecInput::new(odf::metadata::config::VariableSetSpecInput {
            variables: odf::metadata::config::Variables { entries: variables },
        });
        let headers = self
            .make_headers(
                account_did.clone(),
                account_name.clone(),
                resource_name,
                dataset_id,
                owner_references,
            )
            .await?;

        Self::apply_set(
            self.apply_variable_set_use_case.as_ref(),
            ApplyResourceParams {
                account_source: ApplyResourceAccountSource::Manifest,
                access_check: ApplyResourceAccessCheck::CheckedByCaller,
                id: existing_id,
                headers,
                spec: new_spec,
                provenance: self.creation_provenance()?,
            },
            precondition,
        )
        .await?;

        let status = if is_new_key {
            UpsertDatasetEnvVarStatus::Created
        } else {
            UpsertDatasetEnvVarStatus::Updated
        };

        Ok(DatasetEnvVarUpsertResult {
            dataset_env_var: DatasetEnvVar {
                key: key.to_string(),
                value: plaintext.as_bytes().to_vec(),
                secret_nonce: None,
                created_at: Utc::now(),
                dataset_id: dataset_id.clone(),
            },
            status,
        })
    }

    async fn upsert_secret(
        &self,
        dataset_id: &odf::DatasetID,
        key: &str,
        plaintext: &str,
        account_did: &odf::AccountID,
        account_name: &odf::AccountName,
        mode: EnvVarWriteMode,
    ) -> Result<DatasetEnvVarUpsertResult, CreateDatasetEnvVarError> {
        let resource_name = Self::legacy_secret_set_resource_name(dataset_id);

        let LoadedEnvVarSet {
            id: existing_id,
            precondition,
            entries: mut secrets,
            owner_references,
        } = self.load_secret_set(account_did, &resource_name).await?;

        let exists_as_secret = secrets.contains_key(key);

        let existed_as_variable = match mode {
            EnvVarWriteMode::Upsert => {
                EnvVarSetRules::SECRETS.check_entry(&secrets, key, plaintext)?;

                // If key is new to secrets, it may be a class conversion from
                // variable → secret
                if exists_as_secret {
                    false
                } else {
                    self.delete_if_variable(dataset_id, account_did, key)
                        .await?
                }
            }
            EnvVarWriteMode::Create => {
                if exists_as_secret
                    || self
                        .find_variable(dataset_id, account_did, key)
                        .await?
                        .is_some()
                {
                    return Err(Self::already_exists(key));
                }
                EnvVarSetRules::SECRETS.check_entry(&secrets, key, plaintext)?;
                false
            }
        };
        let is_new_key = !exists_as_secret && !existed_as_variable;

        secrets.insert(
            key.to_string(),
            Secret {
                value: plaintext.to_string(),
                content_encoding: None,
            },
        );

        let new_spec = SecretSetSpecInput::new(odf::metadata::config::SecretSetSpecInput {
            secrets: odf::metadata::config::Secrets { entries: secrets },
        });
        let headers = self
            .make_headers(
                account_did.clone(),
                account_name.clone(),
                resource_name,
                dataset_id,
                owner_references,
            )
            .await?;

        Self::apply_set(
            self.apply_secret_set_use_case.as_ref(),
            ApplyResourceParams {
                account_source: ApplyResourceAccountSource::Manifest,
                access_check: ApplyResourceAccessCheck::CheckedByCaller,
                id: existing_id,
                headers,
                spec: new_spec,
                provenance: self.creation_provenance()?,
            },
            precondition,
        )
        .await?;

        let encryption_key = self
            .secrets_encryption_config
            .encryption_key
            .as_deref()
            .unwrap_or("");
        let encryptor = AesGcmEncryptor::try_new(encryption_key).int_err()?;
        let (encrypted_value, nonce) = encryptor.encrypt_bytes(plaintext.as_bytes()).int_err()?;

        let status = if is_new_key {
            UpsertDatasetEnvVarStatus::Created
        } else {
            UpsertDatasetEnvVarStatus::Updated
        };

        Ok(DatasetEnvVarUpsertResult {
            dataset_env_var: DatasetEnvVar {
                key: key.to_string(),
                value: encrypted_value,
                secret_nonce: Some(nonce),
                created_at: Utc::now(),
                dataset_id: dataset_id.clone(),
            },
            status,
        })
    }

    fn already_exists(key: &str) -> CreateDatasetEnvVarError {
        CreateDatasetEnvVarError::AlreadyExists(DatasetEnvVarAlreadyExistsError {
            dataset_env_var_key: key.to_string(),
        })
    }

    async fn delete_variable(
        &self,
        owner_id: &odf::AccountID,
        resource_id: ResourceID,
        key: &str,
    ) -> Result<(), EnvVarSetWriteError> {
        let (headers, mut spec) = Self::load_set(
            self.variable_set_query_service.as_ref(),
            owner_id,
            &resource_id,
        )
        .await?;
        let precondition = ApplyResourcePrecondition::Generation(headers.generation);

        spec.variables.entries.remove(key);

        if spec.variables.entries.is_empty() {
            self.request_variable_sets_deletion_use_case
                .execute(headers.account.did.clone(), vec![resource_id])
                .await
                .int_err()?;
        } else {
            Self::apply_set(
                self.apply_variable_set_use_case.as_ref(),
                ApplyResourceParams {
                    account_source: ApplyResourceAccountSource::Manifest,
                    access_check: ApplyResourceAccessCheck::CheckedByCaller,
                    id: Some(resource_id),
                    headers: headers.into_input(),
                    spec: spec.into_input(),
                    provenance: self.creation_provenance()?,
                },
                precondition,
            )
            .await?;
        }

        Ok(())
    }

    async fn delete_secret(
        &self,
        owner_id: &odf::AccountID,
        resource_id: ResourceID,
        key: &str,
    ) -> Result<(), EnvVarSetWriteError> {
        let (headers, spec) = Self::load_set(
            self.secret_set_query_service.as_ref(),
            owner_id,
            &resource_id,
        )
        .await?;
        let precondition = ApplyResourcePrecondition::Generation(headers.generation);

        let mut decrypted = self.decrypt_secret_entries(spec.into_dto())?;
        decrypted.remove(key);

        if decrypted.is_empty() {
            self.request_secret_sets_deletion_use_case
                .execute(headers.account.did.clone(), vec![resource_id])
                .await
                .int_err()?;
        } else {
            let new_spec = SecretSetSpecInput::new(odf::metadata::config::SecretSetSpecInput {
                secrets: odf::metadata::config::Secrets {
                    entries: decrypted
                        .into_iter()
                        .map(|(k, v)| {
                            (
                                k,
                                Secret {
                                    value: v,
                                    content_encoding: None,
                                },
                            )
                        })
                        .collect(),
                },
            });
            Self::apply_set(
                self.apply_secret_set_use_case.as_ref(),
                ApplyResourceParams {
                    account_source: ApplyResourceAccountSource::Manifest,
                    access_check: ApplyResourceAccessCheck::CheckedByCaller,
                    id: Some(resource_id),
                    headers: headers.into_input(),
                    spec: new_spec,
                    provenance: self.creation_provenance()?,
                },
                precondition,
            )
            .await?;
        }

        Ok(())
    }

    /// Returns true if `key` existed as a secret for `dataset_id` and was
    /// deleted. Used when converting a key from secret to regular variable.
    async fn delete_if_secret(
        &self,
        dataset_id: &odf::DatasetID,
        owner_id: &odf::AccountID,
        key: &str,
    ) -> Result<bool, EnvVarSetWriteError> {
        match self.find_secret(dataset_id, owner_id, key).await? {
            Some((resource_id, key)) => self
                .delete_secret(owner_id, resource_id, &key)
                .await
                .map(|_| true),
            None => Ok(false),
        }
    }

    /// Returns true if `key` existed as a variable for `dataset_id` and was
    /// deleted. Used when converting a key from regular variable to secret.
    async fn delete_if_variable(
        &self,
        dataset_id: &odf::DatasetID,
        owner_id: &odf::AccountID,
        key: &str,
    ) -> Result<bool, EnvVarSetWriteError> {
        match self.find_variable(dataset_id, owner_id, key).await? {
            Some((resource_id, key)) => self
                .delete_variable(owner_id, resource_id, &key)
                .await
                .map(|_| true),
            None => Ok(false),
        }
    }

    async fn find_secret(
        &self,
        dataset_id: &odf::DatasetID,
        owner_id: &odf::AccountID,
        key: &str,
    ) -> Result<Option<(ResourceID, String)>, InternalError> {
        let Some(resource_id) = self
            .find_legacy_resource_id(
                owner_id,
                SecretSetResource::type_uri(),
                &Self::legacy_secret_set_resource_name(dataset_id),
            )
            .await?
        else {
            return Ok(None);
        };

        let (_, spec) = Self::load_set(
            self.secret_set_query_service.as_ref(),
            owner_id,
            &resource_id,
        )
        .await?;

        if spec.secrets.entries.contains_key(key) {
            return Ok(Some((resource_id, key.to_string())));
        }

        Ok(None)
    }

    async fn find_variable(
        &self,
        dataset_id: &odf::DatasetID,
        owner_id: &odf::AccountID,
        key: &str,
    ) -> Result<Option<(ResourceID, String)>, InternalError> {
        let Some(resource_id) = self
            .find_legacy_resource_id(
                owner_id,
                VariableSetResource::type_uri(),
                &Self::legacy_variable_set_resource_name(dataset_id),
            )
            .await?
        else {
            return Ok(None);
        };

        let (_, spec) = Self::load_set(
            self.variable_set_query_service.as_ref(),
            owner_id,
            &resource_id,
        )
        .await?;

        if spec.variables.entries.contains_key(key) {
            return Ok(Some((resource_id, key.to_string())));
        }

        Ok(None)
    }

    /// Loads the dataset entry, whose `owner_id` scopes every resource lookup
    /// this adapter makes. Resolved once per public entry point and threaded
    /// down, rather than re-fetched by each lookup.
    async fn get_dataset_entry(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> Result<DatasetEntry, InternalError> {
        self.dataset_entry_repository
            .get_dataset_entry(dataset_id)
            .await
            .map_err(|e| match e {
                GetDatasetEntryError::NotFound(nf) => nf.int_err(),
                GetDatasetEntryError::Internal(e) => e,
            })
    }

    /// Locates the single auto-managed legacy resource for a dataset, among
    /// `owner_id`'s resources.
    ///
    /// Deliberately by well-known name rather than by the target label: the
    /// legacy read-modify-write path owns exactly one resource per dataset per
    /// kind, whereas the label may legitimately match several user-authored
    /// sets that this path must not touch.
    async fn find_legacy_resource_id(
        &self,
        owner_id: &odf::AccountID,
        schema: &TypeUri,
        resource_name: &ResourceName,
    ) -> Result<Option<ResourceID>, InternalError> {
        self.generic_resource_query_service
            .find_resource_id_by_name(owner_id, schema, resource_name)
            .await
    }

    async fn load_variable_set(
        &self,
        account_id: &odf::AccountID,
        resource_name: &ResourceName,
    ) -> Result<LoadedEnvVarSet<Variable>, InternalError> {
        let Some(id) = self
            .find_legacy_resource_id(account_id, VariableSetResource::type_uri(), resource_name)
            .await?
        else {
            return Ok(LoadedEnvVarSet::absent());
        };

        let (headers, spec) =
            Self::load_set(self.variable_set_query_service.as_ref(), account_id, &id).await?;
        let owner_references = Self::make_owner_references(&headers);

        Ok(LoadedEnvVarSet {
            id: Some(id),
            precondition: ApplyResourcePrecondition::Generation(headers.generation),
            entries: spec.into_dto().variables.entries,
            owner_references,
        })
    }

    /// Like [`Self::load_variable_set`], with the secrets decrypted
    async fn load_secret_set(
        &self,
        account_id: &odf::AccountID,
        resource_name: &ResourceName,
    ) -> Result<LoadedEnvVarSet<Secret>, InternalError> {
        let Some(id) = self
            .find_legacy_resource_id(account_id, SecretSetResource::type_uri(), resource_name)
            .await?
        else {
            return Ok(LoadedEnvVarSet::absent());
        };

        let (headers, spec) =
            Self::load_set(self.secret_set_query_service.as_ref(), account_id, &id).await?;
        let owner_references = Self::make_owner_references(&headers);

        let entries = self
            .decrypt_secret_entries(spec.into_dto())?
            .into_iter()
            .map(|(k, v)| {
                (
                    k,
                    Secret {
                        value: v,
                        content_encoding: None,
                    },
                )
            })
            .collect();

        Ok(LoadedEnvVarSet {
            id: Some(id),
            precondition: ApplyResourcePrecondition::Generation(headers.generation),
            entries,
            owner_references,
        })
    }

    /// The set's secrets as plaintext
    fn decrypt_secret_entries(
        &self,
        spec: odf::metadata::config::SecretSetSpec,
    ) -> Result<BTreeMap<String, String>, InternalError> {
        let cryptor = self.secrets_encryption_config.new_secret_cryptor()?;

        let mut decrypted = BTreeMap::new();
        for (key, secret) in spec.secrets.entries {
            let plaintext = secret.decrypt_plaintext_bytes(&cryptor)?;
            let plaintext = String::from_utf8(plaintext).int_err()?;
            decrypted.insert(key, plaintext);
        }
        Ok(decrypted)
    }

    /// The owners by ID, which keeps the references as they are
    fn make_owner_references(headers: &ResourceHeaders) -> Option<Vec<ResourceRef>> {
        headers.owner_references.as_ref().map(|owners| {
            owners
                .iter()
                .map(|owner| ResourceRef {
                    id: Some(owner.id),
                    ..ResourceRef::default()
                })
                .collect()
        })
    }

    /// Builds headers for an auto-managed legacy resource, stamped with the
    /// `legacy-config-target-dataset` label that associates it with its
    /// dataset. The label is what the resolver reads; without it the resource
    /// exists but never resolves.
    async fn make_headers(
        &self,
        account_did: odf::AccountID,
        account_name: odf::AccountName,
        resource_name: ResourceName,
        dataset_id: &odf::DatasetID,
        owner_references: Option<Vec<ResourceRef>>,
    ) -> Result<ResourceHeadersInput, InternalError> {
        let account = self.account_service.get_account_by_id(&account_did).await;
        let account_resource_id = match account {
            Ok(account) => account.resource_id,
            Err(e) => return Err(e.int_err()),
        };

        Ok(ResourceHeadersInput {
            id: None,
            account: Some(odf::metadata::auth::ResourceOwnerRef {
                r#type: Some(odf::metadata::auth::User::type_uri().cheap_clone().into()),
                id: Some(account_resource_id),
                did: Some(account_did),
                name: Some(account_name),
            }),
            name: Some(resource_name),
            labels: Some({
                let mut labels = kamu_resources::ResourceLabels {
                    entries: BTreeMap::new(),
                };
                labels.set(LegacyConfigTargetDataset::new(dataset_id.clone()));
                labels
            }),
            annotations: Some(kamu_resources::ResourceAnnotations {
                entries: BTreeMap::new(),
            }),
            owner_references,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A legacy set read for a read-modify-write, with the precondition its write
/// must carry
struct LoadedEnvVarSet<T> {
    id: Option<ResourceID>,
    precondition: ApplyResourcePrecondition,
    entries: BTreeMap<String, T>,
    /// Carried over by a write, which rebuilds the headers
    owner_references: Option<Vec<ResourceRef>>,
}

impl<T> LoadedEnvVarSet<T> {
    fn absent() -> Self {
        Self {
            id: None,
            precondition: ApplyResourcePrecondition::Absent,
            entries: BTreeMap::new(),
            owner_references: None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy)]
enum EnvVarWriteMode {
    /// Adds the key, or replaces it, converting it between variable and
    /// secret when its class changes
    Upsert,
    /// Adds the key, refusing one that either legacy set already holds
    Create,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

enum EnvVarSetWriteError {
    /// The set changed since it was read; nothing was written
    ConcurrentModification,
    Internal(InternalError),
}

impl From<InternalError> for EnvVarSetWriteError {
    fn from(err: InternalError) -> Self {
        Self::Internal(err)
    }
}

impl From<EnvVarSetWriteError> for UpsertDatasetEnvVarError {
    fn from(err: EnvVarSetWriteError) -> Self {
        match err {
            EnvVarSetWriteError::ConcurrentModification => {
                Self::ConcurrentModification(DatasetEnvVarConcurrentModificationError)
            }
            EnvVarSetWriteError::Internal(err) => Self::Internal(err),
        }
    }
}

impl From<EnvVarSetWriteError> for CreateDatasetEnvVarError {
    fn from(err: EnvVarSetWriteError) -> Self {
        UpsertDatasetEnvVarError::from(err).into()
    }
}

impl From<EnvVarSetWriteError> for DeleteDatasetEnvVarError {
    fn from(err: EnvVarSetWriteError) -> Self {
        match err {
            EnvVarSetWriteError::ConcurrentModification => {
                Self::ConcurrentModification(DatasetEnvVarConcurrentModificationError)
            }
            EnvVarSetWriteError::Internal(err) => Self::Internal(err),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The rules `validate()` of a variable or secret set applies to an entry
/// being written. Checked up front so a rejected key or value reaches the
/// caller as a typed error rather than as an apply rejection, and only for
/// the written entry, so legacy entries of the set do not block the write.
struct EnvVarSetRules {
    is_valid_key: fn(&str) -> bool,
    max_entries: usize,
    max_value_len: usize,
}

impl EnvVarSetRules {
    const VARIABLES: Self = Self {
        is_valid_key: VariableSetSpecInput::is_valid_variable_name,
        max_entries: VariableSetSpecInput::MAX_VARIABLES,
        max_value_len: VariableSetSpecInput::MAX_VARIABLE_VALUE_LEN,
    };

    const SECRETS: Self = Self {
        is_valid_key: SecretSetSpecInput::is_valid_secret_name,
        max_entries: SecretSetSpecInput::MAX_SECRETS,
        max_value_len: SecretSetSpecInput::MAX_SECRET_VALUE_LEN,
    };

    fn check_entry<T>(
        &self,
        entries: &BTreeMap<String, T>,
        key: &str,
        value: &str,
    ) -> Result<(), DatasetEnvVarValidationError> {
        let is_new_key = !entries.contains_key(key);

        if is_new_key && !(self.is_valid_key)(key) {
            return Err(DatasetEnvVarValidationError::InvalidKey {
                key: key.to_string(),
            });
        }

        if value.is_empty() {
            return Err(DatasetEnvVarValidationError::EmptyValue {
                key: key.to_string(),
            });
        }

        if value.len() > self.max_value_len {
            return Err(DatasetEnvVarValidationError::ValueTooLong {
                key: key.to_string(),
                actual: value.len(),
                max: self.max_value_len,
            });
        }

        if is_new_key && entries.len() >= self.max_entries {
            return Err(DatasetEnvVarValidationError::TooManyEntries {
                max: self.max_entries,
            });
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

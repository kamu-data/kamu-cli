// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use crypto_utils::SecretCryptor;
use kamu_configuration::{
    ReplaceProjectionEntriesError,
    Secret,
    SecretExt,
    SecretSetEntry,
    SecretSetProjectionRepository,
    SecretSetReconcileError,
    SecretSetResource,
    SecretSetState,
};
use kamu_datasets::SecretsEncryptionConfig;
use kamu_resources::{
    DeclarativeResourceState,
    ManagedResource,
    ResourceCleanupError,
    ResourceID,
    SimpleResourceReconciler,
};
use odf::AccountID;
use time_source::SystemTimeSource;
use uuid::Uuid;

use crate::PreviousConfigurationEntry;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn SimpleResourceReconciler<SecretSetResource>)]
pub struct SecretSetReconcilerImpl {
    secret_set_projection_repository: Arc<dyn SecretSetProjectionRepository>,
    time_source: Arc<dyn SystemTimeSource>,
    secrets_encryption_config: Arc<SecretsEncryptionConfig>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl SimpleResourceReconciler<SecretSetResource> for SecretSetReconcilerImpl {
    async fn reconcile(
        &self,
        resource: &SecretSetState,
    ) -> Result<(), <SecretSetResource as ManagedResource>::ReconcileError> {
        let now = self.time_source.now();
        let resource_id = *resource.id();
        let resource_generation = resource.headers().generation;
        let account_id = &resource.headers().account.did;

        let previous_entries_by_key = self
            .load_previous_entries_by_key(&resource_id, resource_generation)
            .await?;

        let cryptor = self.create_secret_cryptor()?;

        let entries = self.build_secret_entries(
            &cryptor,
            &resource.spec().secrets.entries,
            &previous_entries_by_key,
            account_id,
            now,
        )?;

        self.secret_set_projection_repository
            .replace_entries(&resource_id, resource_generation, &entries)
            .await
            .map_err(|e| match e {
                ReplaceProjectionEntriesError::ConcurrentModification(err) => {
                    SecretSetReconcileError::ConcurrentModification(err)
                }
                ReplaceProjectionEntriesError::Internal(err) => {
                    SecretSetReconcileError::Internal(err)
                }
            })?;

        Ok(())
    }

    async fn cleanup(&self, resource: &SecretSetState) -> Result<(), ResourceCleanupError> {
        self.secret_set_projection_repository
            .delete_all_entries(&[*resource.id()])
            .await?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl SecretSetReconcilerImpl {
    async fn load_previous_entries_by_key(
        &self,
        resource_id: &ResourceID,
        resource_generation: u64,
    ) -> Result<HashMap<String, PreviousConfigurationEntry>, SecretSetReconcileError> {
        if resource_generation == 0 {
            return Ok(HashMap::new());
        }

        let entries = self
            .secret_set_projection_repository
            .get_latest_entries_before_generation(resource_id, resource_generation)
            .await
            .map_err(SecretSetReconcileError::Internal)?;

        Ok(entries
            .into_iter()
            .map(|entry| {
                (
                    entry.key,
                    PreviousConfigurationEntry {
                        entry_id: entry.entry_id,
                        created_at: entry.created_at,
                    },
                )
            })
            .collect())
    }

    fn create_secret_cryptor(&self) -> Result<SecretCryptor, SecretSetReconcileError> {
        self.secrets_encryption_config
            .new_secret_cryptor()
            .map_err(SecretSetReconcileError::Internal)
    }

    fn build_secret_entries(
        &self,
        cryptor: &SecretCryptor,
        secrets: &std::collections::BTreeMap<String, Secret>,
        previous_entries_by_key: &HashMap<String, PreviousConfigurationEntry>,
        account_id: &AccountID,
        now: DateTime<Utc>,
    ) -> Result<Vec<SecretSetEntry>, SecretSetReconcileError> {
        let mut entries = Vec::with_capacity(secrets.len());

        for (key, secret) in secrets {
            // Decrypt the spec secret (jwe / legacy aes256gcm / plaintext) ...
            let plaintext = secret
                .decrypt_plaintext_bytes(cryptor)
                .map_err(SecretSetReconcileError::Internal)?;
            // ... then re-encrypt into the read-side projection's own raw-AES
            // (value, secret_nonce) columns — a separate encoding from the spec.
            let (value, secret_nonce) = cryptor
                .encrypt_bytes(&plaintext)
                .map_err(SecretSetReconcileError::Internal)?;

            let (entry_id, created_at) = previous_entries_by_key
                .get(key)
                .map(|entry| (entry.entry_id, entry.created_at))
                .unwrap_or_else(|| (Uuid::new_v4(), now));

            entries.push(SecretSetEntry {
                entry_id,
                account_id: account_id.clone(),
                key: key.clone(),
                value,
                secret_nonce,
                created_at,
                updated_at: now,
            });
        }

        Ok(entries)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

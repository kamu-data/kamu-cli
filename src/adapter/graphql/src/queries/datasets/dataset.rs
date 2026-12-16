// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;

use chrono::prelude::*;
use kamu_core::ServerUrlConfig;
use kamu_datasets::DatasetPermission;

use crate::prelude::*;
use crate::queries::*;
use crate::utils;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct Dataset {
    dataset_request_state: DatasetRequestStateWithOwner,
}

impl Dataset {
    pub fn new_access_checked(owner: Account, dataset_handle: odf::DatasetHandle) -> Self {
        Self {
            dataset_request_state: DatasetRequestState::new(dataset_handle).with_owner(owner),
        }
    }

    pub async fn try_from_ref(
        ctx: &Context<'_>,
        dataset_ref: &odf::DatasetRef,
    ) -> Result<Option<Dataset>> {
        Datasets::by_dataset_ref(ctx, dataset_ref).await
    }

    pub fn from_resolved_authorized_dataset(
        owner: Account,
        resolved_dataset: &kamu_datasets::ResolvedDataset,
    ) -> Self {
        Self {
            dataset_request_state: DatasetRequestState::new(resolved_dataset.get_handle().clone())
                .with_owner(owner),
        }
    }

    pub(crate) async fn granted_dataset_permissions(
        &self,
        ctx: &Context<'_>,
    ) -> Result<&HashSet<DatasetPermission>> {
        self.dataset_request_state
            .granted_dataset_permissions(ctx)
            .await
    }

    pub(crate) async fn as_versioned_file_impl(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<VersionedFile<'_>>> {
        let archetype = self.dataset_request_state.archetype(ctx).await?;

        if archetype != Some(odf::schema::ext::DatasetArchetype::VersionedFile) {
            return Ok(None);
        }

        Ok(Some(self.as_versioned_file_unchecked()))
    }

    #[inline]
    pub(crate) fn as_versioned_file_unchecked(&self) -> VersionedFile<'_> {
        VersionedFile::new(&self.dataset_request_state)
    }

    pub(crate) async fn as_collection_impl(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Option<Collection<'_>>> {
        let archetype = self.dataset_request_state.archetype(ctx).await?;

        if archetype != Some(odf::schema::ext::DatasetArchetype::Collection) {
            return Ok(None);
        }

        Ok(Some(self.as_collection_unchecked()))
    }

    #[inline]
    pub(crate) fn as_collection_unchecked(&self) -> Collection<'_> {
        Collection::new(&self.dataset_request_state)
    }
}

/// Dataset with its metadata, data and related information
#[common_macros::method_names_consts(const_value_prefix = "Gql::")]
#[Object]
impl Dataset {
    /// Unique identifier of the dataset
    async fn id(&self) -> DatasetDid<'_> {
        self.dataset_request_state.dataset_id().into()
    }

    /// Symbolic name of the dataset.
    /// Name can change over the dataset's lifetime. For unique identifier use
    /// `id()`.
    async fn name(&self) -> DatasetName<'_> {
        self.dataset_request_state.dataset_name().into()
    }

    /// Returns the user or organization that owns this dataset
    async fn owner(&self) -> &Account {
        self.dataset_request_state.owner()
    }

    /// Returns dataset alias (user + name)
    async fn alias(&self) -> DatasetAlias<'_> {
        self.dataset_request_state.dataset_alias().as_input().into()
    }

    /// Returns the kind of dataset (Root or Derivative)
    #[tracing::instrument(level = "info", name = Dataset_kind, skip_all)]
    async fn kind(&self, ctx: &Context<'_>) -> Result<DatasetKind> {
        let resolved_dataset = self.dataset_request_state.resolved_dataset(ctx).await?;
        Ok(resolved_dataset.get_kind().into())
    }

    /// Returns the visibility of dataset
    #[tracing::instrument(level = "info", name = Dataset_visibility, skip_all)]
    async fn visibility(&self, ctx: &Context<'_>) -> Result<DatasetVisibilityOutput> {
        let rebac_svc = from_catalog_n!(ctx, dyn kamu_auth_rebac::RebacService);

        let resolved_dataset = self.dataset_request_state.resolved_dataset(ctx).await?;
        let properties = rebac_svc
            .get_dataset_properties(resolved_dataset.get_id())
            .await
            .int_err()?;

        let visibility = if properties.allows_public_read {
            DatasetVisibilityOutput::public(properties.allows_anonymous_read)
        } else {
            DatasetVisibilityOutput::private()
        };

        Ok(visibility)
    }

    /// Quick access to `head` block hash
    async fn head(&self, ctx: &Context<'_>) -> Result<Multihash<'static>> {
        let head = self
            .dataset_request_state
            .resolved_dataset(ctx)
            .await?
            .as_metadata_chain()
            .resolve_ref(&odf::BlockRef::Head)
            .await
            .int_err()?;

        Ok(head.into())
    }

    /// Access to the data of the dataset
    async fn data(&self) -> DatasetData<'_> {
        DatasetData::new(&self.dataset_request_state)
    }

    /// Access to the metadata of the dataset
    async fn metadata(&self) -> DatasetMetadata<'_> {
        DatasetMetadata::new(&self.dataset_request_state)
    }

    /// Access to the environment variable of this dataset
    async fn env_vars(&self, ctx: &Context<'_>) -> Result<DatasetEnvVars<'_>> {
        DatasetEnvVars::new_with_access_check(ctx, &self.dataset_request_state).await
    }

    /// Access to the flow configurations of this dataset
    async fn flows(&self) -> DatasetFlows<'_> {
        DatasetFlows::new(&self.dataset_request_state)
    }

    /// Creation time of the first metadata block in the chain
    #[tracing::instrument(level = "info", name = Dataset_created_at, skip_all)]
    async fn created_at(&self, ctx: &Context<'_>) -> Result<DateTime<Utc>> {
        let resolved_dataset = self.dataset_request_state.resolved_dataset(ctx).await?;

        use odf::dataset::MetadataChainExt;
        Ok(resolved_dataset
            .as_metadata_chain()
            .accept_one(odf::dataset::SearchSeedVisitor::new())
            .await
            .int_err()?
            .into_block()
            .expect("Dataset without blocks")
            .system_time)
    }

    /// Creation time of the most recent metadata block in the chain
    #[tracing::instrument(level = "info", name = Dataset_last_updated_at, skip_all)]
    async fn last_updated_at(&self, ctx: &Context<'_>) -> Result<DateTime<Utc>> {
        let resolved_dataset = self.dataset_request_state.resolved_dataset(ctx).await?;

        use odf::dataset::MetadataChainExt;
        Ok(resolved_dataset
            .as_metadata_chain()
            .get_block_by_ref(&odf::BlockRef::Head)
            .await?
            .system_time)
    }

    /// Permissions of the current user
    #[tracing::instrument(level = "info", name = Dataset_permissions, skip_all)]
    async fn permissions(&self, ctx: &Context<'_>) -> Result<DatasetPermissions> {
        let logged = utils::logged_account(ctx);

        let allowed_actions = self
            .dataset_request_state
            .granted_dataset_permissions(ctx)
            .await?;
        let can_read = allowed_actions.contains(&DatasetPermission::Read);
        let can_write = allowed_actions.contains(&DatasetPermission::Write);
        let can_maintain = allowed_actions.contains(&DatasetPermission::Maintain);
        let is_owner = allowed_actions.contains(&DatasetPermission::Own);

        Ok(DatasetPermissions {
            collaboration: DatasetCollaborationPermissions {
                can_view: can_maintain,
                can_update: can_maintain,
            },
            env_vars: DatasetEnvVarsPermissions {
                can_view: can_maintain,
                can_update: can_maintain,
            },
            flows: DatasetFlowsPermissions {
                can_view: logged && can_read,
                can_run: can_maintain,
            },
            webhooks: DatasetWebhooksPermissions {
                can_view: can_maintain,
                can_update: can_maintain,
            },
            general: DatasetGeneralPermissions {
                can_rename: can_maintain,
                can_set_visibility: can_maintain,
                can_delete: is_owner,
            },
            metadata: DatasetMetadataPermissions {
                can_commit: can_write,
            },
        })
    }

    /// Current user's role in relation to the dataset
    #[tracing::instrument(level = "info", name = Dataset_role, skip_all)]
    async fn role(&self, ctx: &Context<'_>) -> Result<Option<DatasetAccessRole>> {
        let current_account_subject = from_catalog_n!(ctx, kamu_accounts::CurrentAccountSubject);

        let Some(logged_account_id) = current_account_subject.get_maybe_logged_account_id() else {
            return Ok(None);
        };

        let authorized_accounts = self.dataset_request_state.authorized_accounts(ctx).await?;
        let maybe_current_account_role = authorized_accounts.iter().find_map(|a| {
            if a.account_id == *logged_account_id {
                Some(a.role)
            } else {
                None
            }
        });

        Ok(maybe_current_account_role.map(Into::into))
    }

    /// Access to the dataset collaboration data
    async fn collaboration(&self, ctx: &Context<'_>) -> Result<DatasetCollaboration<'_>> {
        DatasetCollaboration::new_with_access_check(ctx, &self.dataset_request_state).await
    }

    /// Access to the dataset's webhook management functionality
    async fn webhooks(&self) -> DatasetWebhooks<'_> {
        DatasetWebhooks::new(&self.dataset_request_state)
    }

    /// Various endpoints for interacting with data
    async fn endpoints(&self, ctx: &Context<'_>) -> DatasetEndpoints<'_> {
        let config = from_catalog_n!(ctx, ServerUrlConfig);

        DatasetEndpoints::new(&self.dataset_request_state, config)
    }

    /// Downcast a dataset to a versioned file interface
    #[tracing::instrument(level = "info", name = Dataset_as_versioned_file, skip_all)]
    async fn as_versioned_file(&self, ctx: &Context<'_>) -> Result<Option<VersionedFile<'_>>> {
        self.as_versioned_file_impl(ctx).await
    }

    /// Downcast a dataset to a collection interface
    #[tracing::instrument(level = "info", name = Dataset_as_collection, skip_all)]
    async fn as_collection(&self, ctx: &Context<'_>) -> Result<Option<Collection<'_>>> {
        self.as_collection_impl(ctx).await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Visibility of a dataset
#[derive(Union, Debug, PartialEq, Eq)]
pub enum DatasetVisibilityOutput {
    Private(PrivateDatasetVisibility),
    Public(PublicDatasetVisibility),
}

impl DatasetVisibilityOutput {
    pub fn private() -> Self {
        Self::Private(PrivateDatasetVisibility { _dummy: None })
    }

    pub fn public(anonymous_available: bool) -> Self {
        Self::Public(PublicDatasetVisibility {
            anonymous_available,
        })
    }
}

/// Dataset is visible only to its owner and collaborators
#[derive(SimpleObject, InputObject, Debug, PartialEq, Eq)]
#[graphql(input_name = "PrivateDatasetVisibilityInput")]
pub struct PrivateDatasetVisibility {
    /// Placeholder field without meaning, always null
    _dummy: Option<String>,
}

/// Dataset is readable by all authenticated users
#[derive(SimpleObject, InputObject, Debug, PartialEq, Eq)]
#[graphql(input_name = "PublicDatasetVisibilityInput")]
pub struct PublicDatasetVisibility {
    /// Whether anonymous (unauthenticated) users can read the dataset too
    pub anonymous_available: bool,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

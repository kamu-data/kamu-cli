// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;

use dill::{Catalog, component, interface, meta};
use internal_error::{ErrorIntoInternal, InternalError, ResultIntoInternal};
use kamu_accounts::{Principal, RequestOrigin};
use kamu_configuration::{
    LegacyConfigTargetDataset,
    RESOURCE_LABEL_LEGACY_CONFIG_TARGET_DATASET_SCHEMA_URI,
    SecretSetResource,
    VariableSetResource,
};
use kamu_datasets::{DatasetLifecycleMessage, MESSAGE_PRODUCER_KAMU_DATASET_SERVICE};
use kamu_resources::{
    ApplyResourceAccessCheck,
    ApplyResourceAccountSource,
    ApplyResourceApplicationDecision,
    ApplyResourceParams,
    ApplyResourcePrecondition,
    ApplyResourceUseCase,
    ApplyResourceUseCaseError,
    DeclarativeResourceState,
    EventSourcedResource,
    RequestResourcesDeletionUseCase,
    ResourceHeadersExt,
    ResourceID,
    ResourceName,
    ResourceRepository,
    ResourceSchemaProvider,
    ResourceSpecFromInput,
};
use kamu_resources_services::request_creation_provenance;
use messaging_outbox::{
    InitialConsumerBoundary,
    MessageConsumer,
    MessageConsumerMeta,
    MessageConsumerT,
    MessageConsumptionMode,
};

use crate::DatasetEnvVarMutationAdapterImpl;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const MESSAGE_CONSUMER_KAMU_CONFIGURATION_DATASET_LIFECYCLE_HANDLER: &str =
    "dev.kamu.domain.configuration.ConfigurationDatasetLifecycleHandler";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Retracts the `legacy-config-target-dataset` association when its dataset is
/// deleted, so no config resource is left pointing at a dataset that is gone.
///
/// Auto-managed sets (named for this dataset) are deleted outright; anything
/// else carrying the label keeps its spec and loses only the label. The sweep
/// spans every account: a dead link must not survive because it lives in
/// someone else's namespace, and the owner is unresolvable here anyway.
#[component(pub)]
#[interface(dyn MessageConsumer)]
#[interface(dyn MessageConsumerT<DatasetLifecycleMessage>)]
#[meta(MessageConsumerMeta {
    consumer_name: MESSAGE_CONSUMER_KAMU_CONFIGURATION_DATASET_LIFECYCLE_HANDLER,
    feeding_producers: &[
        MESSAGE_PRODUCER_KAMU_DATASET_SERVICE,
    ],
    consumption_mode: MessageConsumptionMode::TransactionalWrapped,
    initial_consumer_boundary: InitialConsumerBoundary::Latest,
})]
pub struct ConfigurationDatasetLifecycleMessageConsumer {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ConfigurationDatasetLifecycleMessageConsumer {
    /// One resource type's share of the cleanup. Both kinds take the identical
    /// shape, so the two calls differ only by type and well-known name.
    async fn cleanup<R>(
        target_catalog: &Catalog,
        dataset_id: &odf::DatasetID,
        legacy_name: &ResourceName,
    ) -> Result<(), InternalError>
    where
        R: EventSourcedResource + ResourceSchemaProvider,
        R::Spec: ResourceSpecFromInput<R::SpecInput>,
        ApplyResourceUseCaseError<R>: std::error::Error + Send + Sync + 'static,
    {
        let schema = R::type_uri();
        let resource_repo = target_catalog
            .get_one::<dyn ResourceRepository>()
            .map_err(ErrorIntoInternal::int_err)?;

        let ids = resource_repo
            .find_resource_ids_by_schema_and_label_any_account(
                schema,
                RESOURCE_LABEL_LEGACY_CONFIG_TARGET_DATASET_SCHEMA_URI,
                &dataset_id.as_did_str().to_string(),
            )
            .await?;

        if ids.is_empty() {
            return Ok(());
        }

        // Anything concurrently deleted has nothing left to clean up
        let states = resource_repo
            .find_resource_snapshots_by_schema_and_ids(schema, &ids)
            .await?
            .into_iter()
            .filter(|snapshot| !snapshot.headers.is_deleted())
            .map(R::ResourceState::try_from)
            .collect::<Result<Vec<_>, _>>()?;

        // Full derived name, never a `legacy-vars-` prefix: a set named after
        // some *other* dataset is not ours to delete.
        let (auto_managed, user_authored): (Vec<_>, Vec<_>) = states
            .into_iter()
            .partition(|state| state.headers().name == *legacy_name);

        let request_deletion_use_case = target_catalog
            .get_one::<dyn RequestResourcesDeletionUseCase<R>>()
            .int_err()?;
        let apply_use_case = target_catalog
            .get_one::<dyn ApplyResourceUseCase<R>>()
            .int_err()?;

        Self::delete_auto_managed(request_deletion_use_case.as_ref(), auto_managed, dataset_id)
            .await?;
        Self::strip_dangling_label(apply_use_case.as_ref(), user_authored, dataset_id).await?;

        Ok(())
    }

    /// Grouped by owner because `account_id` here is an ownership scope, not an
    /// actor claim -- the use case rejects ids owned by anyone else.
    ///
    /// Projection cleanup is inherited: the reconcilers' `cleanup` runs when
    /// the deletion completes.
    async fn delete_auto_managed<R>(
        request_deletion_use_case: &dyn RequestResourcesDeletionUseCase<R>,
        states: Vec<R::ResourceState>,
        dataset_id: &odf::DatasetID,
    ) -> Result<(), InternalError>
    where
        R: EventSourcedResource + ResourceSchemaProvider,
    {
        if states.is_empty() {
            return Ok(());
        }

        tracing::info!(
            dataset_id = %dataset_id,
            resource_count = states.len(),
            schema = %R::type_uri(),
            "Deleting auto-managed config resources of a deleted dataset"
        );

        let mut ids_by_owner: HashMap<odf::AccountID, Vec<ResourceID>> = HashMap::new();
        for state in states {
            ids_by_owner
                .entry(state.headers().account.did.clone())
                .or_default()
                .push(*state.id());
        }

        for (account_id, ids) in ids_by_owner {
            request_deletion_use_case
                .execute(account_id, ids)
                .await
                // A foreign-owner rejection would mean a snapshot disagrees
                // about its own owner: integrity bug, not a user denial.
                .int_err()?;
        }

        Ok(())
    }

    /// Get-modify-apply, which stays headers-only in practice: an unchanged
    /// spec short-circuits. Like any header change, it bumps the generation
    /// once and so reconciles the resource again.
    ///
    /// The exception is a `SecretSet` still in the migration's `aes256gcm`
    /// form, which the pre-apply hook upgrades to `jwe` -- a real spec change in the
    /// same apply. Only reachable here, since auto-managed sets are deleted
    /// rather than stripped.
    ///
    /// The apply requires the generation read here: a concurrent write fails
    /// it, and the consumer stops at this message rather than overwrite it.
    async fn strip_dangling_label<R>(
        apply_use_case: &dyn ApplyResourceUseCase<R>,
        states: Vec<R::ResourceState>,
        dataset_id: &odf::DatasetID,
    ) -> Result<(), InternalError>
    where
        R: EventSourcedResource,
        R::Spec: ResourceSpecFromInput<R::SpecInput>,
        ApplyResourceUseCaseError<R>: std::error::Error + Send + Sync + 'static,
    {
        // Only a create records its provenance, and this edits existing
        // resources only
        let provenance = request_creation_provenance(
            &Principal::Node,
            &RequestOrigin::Internal {
                producer: MESSAGE_CONSUMER_KAMU_CONFIGURATION_DATASET_LIFECYCLE_HANDLER.to_string(),
                detail: Some(dataset_id.to_string()),
            },
        )?;

        for state in states {
            let (id, headers, spec, _) = state.into_parts();

            // Surfaced because this edits a resource on its owner's behalf,
            // triggered by a dataset they may not own.
            tracing::warn!(
                resource_id = %id,
                resource_name = %headers.name,
                account_id = %headers.account.did,
                dataset_id = %dataset_id,
                "Retracting dangling legacy-config-target-dataset label from a user-authored \
                 resource: its target dataset was deleted"
            );

            let precondition = ApplyResourcePrecondition::Generation(headers.generation);
            let mut headers = headers.into_input();
            if let Some(labels) = headers.labels.as_mut() {
                labels.remove::<LegacyConfigTargetDataset>();
            }

            let decision = apply_use_case
                .apply_with_precondition(
                    ApplyResourceParams {
                        account_source: ApplyResourceAccountSource::Manifest,
                        access_check: ApplyResourceAccessCheck::ByGuard,
                        id: Some(id),
                        headers,
                        spec: spec.into_input(),
                        provenance: provenance.clone(),
                    },
                    precondition,
                )
                .await
                .int_err()?;

            // A rejection means an already-persisted resource no longer
            // validates -- a data-integrity problem, not user input.
            if let ApplyResourceApplicationDecision::Rejected(rejection) = decision {
                return Err(format!(
                    "Stripping dangling legacy-config-target-dataset label from resource {id} was \
                     rejected: {rejection:?}",
                )
                .int_err());
            }
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl MessageConsumer for ConfigurationDatasetLifecycleMessageConsumer {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl MessageConsumerT<DatasetLifecycleMessage> for ConfigurationDatasetLifecycleMessageConsumer {
    #[tracing::instrument(
        level = "debug",
        skip_all,
        name = "ConfigurationDatasetLifecycleMessageConsumer[DatasetLifecycleMessage]"
    )]
    async fn consume_message(
        &self,
        target_catalog: &Catalog,
        message: &DatasetLifecycleMessage,
    ) -> Result<(), InternalError> {
        tracing::debug!(received_message = ?message, "Received dataset lifecycle message");

        let DatasetLifecycleMessage::Deleted(deleted_message) = message else {
            return Ok(());
        };

        let dataset_id = &deleted_message.dataset_id;

        Self::cleanup::<VariableSetResource>(
            target_catalog,
            dataset_id,
            &DatasetEnvVarMutationAdapterImpl::legacy_variable_set_resource_name(dataset_id),
        )
        .await?;

        Self::cleanup::<SecretSetResource>(
            target_catalog,
            dataset_id,
            &DatasetEnvVarMutationAdapterImpl::legacy_secret_set_resource_name(dataset_id),
        )
        .await?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

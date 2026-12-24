// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use dill::{Catalog, component, interface, meta};
use internal_error::{ErrorIntoInternal, InternalError};
use kamu_configuration::{
    SecretSetProjectionRepository,
    SecretSetResource,
    VariableSetProjectionRepository,
    VariableSetResource,
};
use kamu_resources::{
    MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    ResourceLifecycleMessage,
    ResourceSchemaProvider,
};
use messaging_outbox::{
    InitialConsumerBoundary,
    MessageConsumer,
    MessageConsumerMeta,
    MessageConsumerT,
    MessageConsumptionMode,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const MESSAGE_CONSUMER_KAMU_CONFIGURATION_RESOURCE_LIFECYCLE_HANDLER: &str =
    "dev.kamu.domain.configuration.ConfigurationResourceLifecycleHandler";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[component(pub)]
#[interface(dyn MessageConsumer)]
#[interface(dyn MessageConsumerT<ResourceLifecycleMessage>)]
#[meta(MessageConsumerMeta {
    consumer_name: MESSAGE_CONSUMER_KAMU_CONFIGURATION_RESOURCE_LIFECYCLE_HANDLER,
    feeding_producers: &[
        MESSAGE_PRODUCER_KAMU_RESOURCE_SERVICE,
    ],
    consumption_mode: MessageConsumptionMode::TransactionalWrapped,
    initial_consumer_boundary: InitialConsumerBoundary::Latest,
})]
pub struct ConfigurationResourceLifecycleMessageConsumer {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl MessageConsumer for ConfigurationResourceLifecycleMessageConsumer {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl MessageConsumerT<ResourceLifecycleMessage> for ConfigurationResourceLifecycleMessageConsumer {
    #[tracing::instrument(
        level = "debug",
        skip_all,
        name = "ConfigurationResourceLifecycleMessageConsumer[ResourceLifecycleMessage]"
    )]
    async fn consume_message(
        &self,
        target_catalog: &Catalog,
        message: &ResourceLifecycleMessage,
    ) -> Result<(), InternalError> {
        tracing::debug!(received_message = ?message, "Received resource lifecycle message");

        match message {
            ResourceLifecycleMessage::StatusUpdated(updated_message)
                if updated_message.records_reconciliation_of_current_generation() =>
            {
                let resource = &updated_message.resource;
                match resource.schema.as_str() {
                    VariableSetResource::SCHEMA_STR => {
                        let repo = target_catalog
                            .get_one::<dyn VariableSetProjectionRepository>()
                            .map_err(ErrorIntoInternal::int_err)?;

                        repo.cleanup_entries_before_generation(
                            &resource.id,
                            resource.headers.generation,
                        )
                        .await
                    }
                    SecretSetResource::SCHEMA_STR => {
                        let repo = target_catalog
                            .get_one::<dyn SecretSetProjectionRepository>()
                            .map_err(ErrorIntoInternal::int_err)?;

                        repo.cleanup_entries_before_generation(
                            &resource.id,
                            resource.headers.generation,
                        )
                        .await
                    }
                    _ => Ok(()),
                }
            }
            // Only a reconciled generation supersedes projection entries,
            // deletion cleanup belongs to the reconcilers, and the entries of a
            // purged resource go with its row by cascade
            ResourceLifecycleMessage::Applied(_)
            | ResourceLifecycleMessage::DeletionRequested(_)
            | ResourceLifecycleMessage::Deleted(_)
            | ResourceLifecycleMessage::StatusUpdated(_)
            | ResourceLifecycleMessage::Purged(_) => Ok(()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

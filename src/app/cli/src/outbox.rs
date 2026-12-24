// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use messaging_outbox::MessageDispatcherT;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Catalog
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) fn register_outbox_components(b: &mut dill::CatalogBuilder) {
    b.add_builder(messaging_outbox::OutboxImmediateImpl::builder(
        messaging_outbox::ConsumerFilter::ImmediateConsumers,
    ));
    b.add::<messaging_outbox::OutboxTransactionalImpl>();
    b.add::<messaging_outbox::OutboxDispatchingImpl>();
    b.bind::<dyn messaging_outbox::Outbox, messaging_outbox::OutboxDispatchingImpl>();
    b.add::<messaging_outbox::OutboxAgentImpl>();
    b.add::<messaging_outbox::OutboxAgentMetrics>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Dispatchers of the messages produced by the components of the base catalog
pub(crate) fn register_base_message_dispatchers(b: &mut dill::CatalogBuilder) {
    b.add::<MessageDispatcherT<kamu_accounts::AccountLifecycleMessage>>();
    b.add::<MessageDispatcherT<kamu_datasets::DatasetLifecycleMessage>>();
    b.add::<MessageDispatcherT<kamu_datasets::DatasetReferenceMessage>>();
    b.add::<MessageDispatcherT<kamu_datasets::DatasetDependenciesMessage>>();
    b.add::<MessageDispatcherT<kamu_datasets::DatasetKeyBlocksMessage>>();
    b.add::<MessageDispatcherT<kamu_datasets::DatasetExternallyChangedMessage>>();
    b.add::<MessageDispatcherT<kamu_auth_rebac::RebacDatasetPropertiesMessage>>();
    b.add::<MessageDispatcherT<kamu_auth_rebac::RebacDatasetRelationsMessage>>();
    b.add::<MessageDispatcherT<kamu_resources::ResourceLifecycleMessage>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Dispatchers of the messages produced by the components of the server catalog
pub(crate) fn register_server_message_dispatchers(b: &mut dill::CatalogBuilder) {
    b.add::<MessageDispatcherT<kamu_flow_system::FlowConfigurationUpdatedMessage>>();
    b.add::<MessageDispatcherT<kamu_flow_system::FlowTriggerUpdatedMessage>>();
    b.add::<MessageDispatcherT<kamu_flow_system::FlowProcessLifecycleMessage>>();
    b.add::<MessageDispatcherT<kamu_task_system::TaskProgressMessage>>();
    b.add::<MessageDispatcherT<kamu_accounts::AccessTokenLifecycleMessage>>();
    b.add::<MessageDispatcherT<kamu_webhooks::WebhookSubscriptionLifecycleMessage>>();
    b.add::<MessageDispatcherT<kamu_webhooks::WebhookSubscriptionEventChangesMessage>>();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

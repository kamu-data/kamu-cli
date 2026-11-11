// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{InternalError, ResultIntoInternal};
use messaging_outbox::MessageDispatcherT;
use tracing::Instrument;

use crate::error::CLIError;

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
// After a command
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Consumes the Outbox messages accumulated by a command, and returns the
/// command's result combined with the outcome
pub(crate) async fn process_outbox_after_command(
    background_catalog: &dill::Catalog,
    command_result: Result<(), CLIError>,
) -> Result<(), CLIError> {
    let outbox_result = run_outbox_and_resource_controllers(background_catalog)
        .instrument(tracing::debug_span!(
            "Consume accumulated the Outbox messages"
        ))
        .await;

    command_with_outbox_result(command_result, outbox_result)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Delivers the Outbox messages, alternating with drains of the resource
/// controllers: a message may make a resource actionable, and processing it
/// posts messages of its own. Ends once a drain processes nothing.
async fn run_outbox_and_resource_controllers(
    background_catalog: &dill::Catalog,
) -> Result<(), InternalError> {
    let outbox_agent = background_catalog
        .get_one::<dyn messaging_outbox::OutboxAgent>()
        .int_err()?;
    let mut controller_drains = background_catalog
        .get_one::<dyn kamu_resources::ResourceControllerRuntime>()
        .int_err()?
        .new_drain_session()?;

    loop {
        outbox_agent.run_while_has_tasks().await?;

        if controller_drains.drain_due_resources().await? == 0 {
            return Ok(());
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The result of a command once the Outbox was processed after it: the
/// command's own error wins, and an Outbox failure fails a command that
/// succeeded
fn command_with_outbox_result(
    command_result: Result<(), CLIError>,
    outbox_result: Result<(), InternalError>,
) -> Result<(), CLIError> {
    match (command_result, outbox_result) {
        (command_result, Ok(())) => command_result,
        (Ok(()), Err(e)) => Err(e.into()),
        (Err(command_error), Err(e)) => {
            tracing::error!(error = ?e, error_msg = %e, "Outbox processing failed after a failed command");
            Err(command_error)
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use internal_error::InternalError;

    use super::command_with_outbox_result;
    use crate::CLIError;

    #[test]
    fn test_outbox_failure_fails_a_successful_command() {
        let result = command_with_outbox_result(Ok(()), Err(InternalError::new("outbox")));

        assert_matches!(
            result,
            Err(CLIError::CriticalFailure { source, .. }) if format!("{source:?}").contains("outbox")
        );
    }

    #[test]
    fn test_command_error_wins_over_outbox_failure() {
        let result = command_with_outbox_result(
            Err(CLIError::usage_error("command")),
            Err(InternalError::new("outbox")),
        );

        assert_matches!(result, Err(CLIError::UsageError(_)));
    }

    #[test]
    fn test_outbox_success_keeps_the_command_result() {
        assert_matches!(command_with_outbox_result(Ok(()), Ok(())), Ok(()));
        assert_matches!(
            command_with_outbox_result(Err(CLIError::usage_error("command")), Ok(())),
            Err(CLIError::UsageError(_))
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

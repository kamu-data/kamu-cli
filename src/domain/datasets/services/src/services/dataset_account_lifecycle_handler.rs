// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use futures::TryStreamExt;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_accounts::{
    AccountLifecycleMessage,
    AccountLifecycleMessageDeleted,
    MESSAGE_PRODUCER_KAMU_ACCOUNTS_SERVICE,
};
use kamu_datasets::*;
use messaging_outbox::prelude::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn MessageConsumer)]
#[dill::interface(dyn MessageConsumerT<AccountLifecycleMessage>)]
#[dill::meta(MessageConsumerMeta {
    consumer_name: MESSAGE_CONSUMER_KAMU_DATASETS_LIFECYCLE_HANDLER,
    feeding_producers: &[
        MESSAGE_PRODUCER_KAMU_ACCOUNTS_SERVICE,
    ],
    consumption_mode: MessageConsumptionMode::TransactionalWrapped,
    initial_consumer_boundary: InitialConsumerBoundary::Latest,
})]
pub struct DatasetAccountLifecycleHandler {
    dataset_registry: Arc<dyn DatasetRegistry>,
    delete_dataset_use_case: Arc<dyn DeleteDatasetUseCase>,
}

impl DatasetAccountLifecycleHandler {
    async fn handle_account_lifecycle_deleted_message(
        &self,
        message: &AccountLifecycleMessageDeleted,
    ) -> Result<(), InternalError> {
        let owned_dataset_handles = self
            .dataset_registry
            .all_dataset_handles_by_owner_id(&message.account_id)
            .try_collect::<Vec<_>>()
            .await?;

        self.delete_dataset_use_case
            .execute_plan(DeleteDatasetPlan {
                authorized_targets: owned_dataset_handles
                    .into_iter()
                    .map(|dataset_handle| DeleteDatasetPlanTarget { dataset_handle })
                    .collect(),
            })
            .await
            .int_err()?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl MessageConsumer for DatasetAccountLifecycleHandler {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl MessageConsumerT<AccountLifecycleMessage> for DatasetAccountLifecycleHandler {
    #[tracing::instrument(
        level = "debug",
        skip_all,
        name = "DatasetAccountDeletionHandler[AccountLifecycleMessage]"
    )]
    async fn consume_message(
        &self,
        _: &dill::Catalog,
        message: &AccountLifecycleMessage,
    ) -> Result<(), InternalError> {
        tracing::debug!(received_message = ?message, "Received account lifecycle message");

        match message {
            AccountLifecycleMessage::Deleted(message) => {
                self.handle_account_lifecycle_deleted_message(message).await
            }

            // Entries keep only the owner's ID, so a rename needs no action
            AccountLifecycleMessage::Created(_)
            | AccountLifecycleMessage::Updated(_)
            | AccountLifecycleMessage::PasswordChanged(_) => Ok(()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

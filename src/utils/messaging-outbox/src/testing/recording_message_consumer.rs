// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Mutex;

use dill::{Catalog, component, interface, meta, scope};
use internal_error::InternalError;

use super::ConsumerSpec;
use crate::{Message, MessageConsumer, MessageConsumerMeta, MessageConsumerT};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Consumer that records every message it receives
pub struct RecordingMessageConsumer<S: ConsumerSpec> {
    captured_messages: Mutex<Vec<S::Message>>,
}

#[component(pub)]
#[scope(dill::Singleton)]
#[interface(dyn MessageConsumer)]
#[interface(dyn MessageConsumerT<S::Message>)]
#[meta(MessageConsumerMeta {
    consumer_name: S::NAME,
    feeding_producers: &[<S::Message as Message>::PRODUCER_NAME],
    consumption_mode: S::MODE,
    initial_consumer_boundary: S::BOUNDARY,
})]
impl<S: ConsumerSpec> RecordingMessageConsumer<S> {
    fn new() -> Self {
        Self {
            captured_messages: Mutex::new(Vec::new()),
        }
    }

    pub fn get_messages(&self) -> Vec<S::Message> {
        self.captured_messages.lock().unwrap().clone()
    }
}

impl<S: ConsumerSpec> MessageConsumer for RecordingMessageConsumer<S> {}

#[async_trait::async_trait]
impl<S: ConsumerSpec> MessageConsumerT<S::Message> for RecordingMessageConsumer<S> {
    async fn consume_message(
        &self,
        _: &Catalog,
        message: &S::Message,
    ) -> Result<(), InternalError> {
        self.captured_messages.lock().unwrap().push(message.clone());
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

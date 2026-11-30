// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};

use dill::{Catalog, component, interface, meta, scope};
use internal_error::InternalError;

use super::ConsumerSpec;
use crate::{Message, MessageConsumer, MessageConsumerMeta, MessageConsumerT};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Consumer that fails on every message and counts the attempts
pub struct FailingMessageConsumer<S: ConsumerSpec> {
    attempts: AtomicUsize,
    _spec: PhantomData<S>,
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
impl<S: ConsumerSpec> FailingMessageConsumer<S> {
    fn new() -> Self {
        Self {
            attempts: AtomicUsize::new(0),
            _spec: PhantomData,
        }
    }

    pub fn attempts(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }
}

impl<S: ConsumerSpec> MessageConsumer for FailingMessageConsumer<S> {}

#[async_trait::async_trait]
impl<S: ConsumerSpec> MessageConsumerT<S::Message> for FailingMessageConsumer<S> {
    async fn consume_message(&self, _: &Catalog, _: &S::Message) -> Result<(), InternalError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        InternalError::bail(format!("Synthetic failure in {}", S::NAME))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

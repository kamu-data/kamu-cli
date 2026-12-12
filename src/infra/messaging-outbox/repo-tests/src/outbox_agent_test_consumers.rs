// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use messaging_outbox::testing::{ConsumerSpec, FailingMessageConsumer, RecordingMessageConsumer};
use messaging_outbox::{InitialConsumerBoundary, Message, MessageConsumptionMode};
use serde::{Deserialize, Serialize};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) const TEST_PRODUCER: &str = "TEST-PRODUCER";
pub(crate) const TEST_CONSUMER: &str = "TestMessageConsumer";

pub(crate) const TEST_PRODUCER_FAILING: &str = "TEST-PRODUCER-FAILING";

pub(crate) const TEST_PRODUCER_WITHOUT_CONSUMERS: &str = "TEST-PRODUCER-WITHOUT-CONSUMERS";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TestMessage {
    pub(crate) seq: i64,
}

impl Message for TestMessage {
    const PRODUCER_NAME: &'static str = TEST_PRODUCER;

    fn version() -> u32 {
        1
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct TestMessageConsumerSpec;

impl ConsumerSpec for TestMessageConsumerSpec {
    type Message = TestMessage;

    const NAME: &'static str = TEST_CONSUMER;
    const MODE: MessageConsumptionMode = MessageConsumptionMode::TransactionalWrapped;
    const BOUNDARY: InitialConsumerBoundary = InitialConsumerBoundary::All;
}

/// Records the messages it consumes
pub(crate) type TestMessageConsumer = RecordingMessageConsumer<TestMessageConsumerSpec>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FailingTestMessage {}

impl Message for FailingTestMessage {
    const PRODUCER_NAME: &'static str = TEST_PRODUCER_FAILING;

    fn version() -> u32 {
        1
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct FailingTestMessageConsumerSpec;

impl ConsumerSpec for FailingTestMessageConsumerSpec {
    type Message = FailingTestMessage;

    const NAME: &'static str = "FailingTestMessageConsumer";
    const MODE: MessageConsumptionMode = MessageConsumptionMode::TransactionalWrapped;
    const BOUNDARY: InitialConsumerBoundary = InitialConsumerBoundary::All;
}

pub(crate) type FailingTestMessageConsumer = FailingMessageConsumer<FailingTestMessageConsumerSpec>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod tests;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

macro_rules! test_message_type {
    ($message_type_suffix: ident) => {
        paste::paste! {
            #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
            pub(crate) struct [<TestMessage $message_type_suffix>] {
                pub(crate) body: String,
            }

            impl Message for [<TestMessage $message_type_suffix>] {
                const PRODUCER_NAME: &'static str =
                    concat!("TEST-PRODUCER-", stringify!($message_type_suffix));

                fn version() -> u32 {
                    1
                }
            }
        }
    };
}

/// Declares the spec of a `RecordingMessageConsumer` and names the consumer
/// `TestMessageConsumer<suffix>`
macro_rules! test_message_consumer {
    ($message_type_suffix: ident, $message_consumer_suffix: ident, $consumption_mode: ident, $initial_consumer_boundary: ident) => {
        $crate::test_consumer_spec!(
            $message_type_suffix,
            $message_consumer_suffix,
            $consumption_mode,
            $initial_consumer_boundary
        );

        paste::paste! {
            type [<TestMessageConsumer $message_consumer_suffix>] =
                messaging_outbox::testing::RecordingMessageConsumer<[<ConsumerSpec $message_consumer_suffix>]>;
        }
    };
}

/// Declares the spec of a `FailingMessageConsumer` and names the consumer
/// `TestMessageConsumer<suffix>`
macro_rules! test_message_failing_consumer {
    ($message_type_suffix: ident, $message_consumer_suffix: ident, $consumption_mode: ident, $initial_consumer_boundary: ident) => {
        $crate::test_consumer_spec!(
            $message_type_suffix,
            $message_consumer_suffix,
            $consumption_mode,
            $initial_consumer_boundary
        );

        paste::paste! {
            type [<TestMessageConsumer $message_consumer_suffix>] =
                messaging_outbox::testing::FailingMessageConsumer<[<ConsumerSpec $message_consumer_suffix>]>;
        }
    };
}

macro_rules! test_consumer_spec {
    ($message_type_suffix: ident, $message_consumer_suffix: ident, $consumption_mode: ident, $initial_consumer_boundary: ident) => {
        paste::paste! {
            struct [<ConsumerSpec $message_consumer_suffix>];

            impl messaging_outbox::testing::ConsumerSpec for [<ConsumerSpec $message_consumer_suffix>] {
                type Message = [<TestMessage $message_type_suffix>];

                const NAME: &'static str =
                    concat!("TestMessageConsumer", stringify!($message_consumer_suffix));
                const MODE: messaging_outbox::MessageConsumptionMode =
                    messaging_outbox::MessageConsumptionMode::$consumption_mode;
                const BOUNDARY: messaging_outbox::InitialConsumerBoundary =
                    messaging_outbox::InitialConsumerBoundary::$initial_consumer_boundary;
            }
        }
    };
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) use test_consumer_spec;
pub(crate) use test_message_consumer;
pub(crate) use test_message_failing_consumer;
pub(crate) use test_message_type;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

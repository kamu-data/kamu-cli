// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_flow_system::FlowConfigurationUpdatedMessage;
use messaging_outbox::testing::{ConsumerSpec, RecordingMessageConsumer};
use messaging_outbox::{InitialConsumerBoundary, MessageConsumptionMode};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct FlowConfigTestListenerSpec;

impl ConsumerSpec for FlowConfigTestListenerSpec {
    type Message = FlowConfigurationUpdatedMessage;

    const NAME: &'static str = "FlowConfigTestListener";
    const MODE: MessageConsumptionMode = MessageConsumptionMode::Immediate;
    const BOUNDARY: InitialConsumerBoundary = InitialConsumerBoundary::Latest;
}

pub(crate) type FlowConfigTestListener = RecordingMessageConsumer<FlowConfigTestListenerSpec>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

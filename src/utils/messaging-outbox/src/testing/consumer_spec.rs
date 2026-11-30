// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::{InitialConsumerBoundary, Message, MessageConsumptionMode};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Identity and routing of one test consumer; two consumers of the same
/// message type need two specs, as their names must differ
pub trait ConsumerSpec: Send + Sync + 'static {
    type Message: Message + 'static;

    const NAME: &'static str;
    const MODE: MessageConsumptionMode;
    const BOUNDARY: InitialConsumerBoundary;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

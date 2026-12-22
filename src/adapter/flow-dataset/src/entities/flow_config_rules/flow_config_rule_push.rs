// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_flow_system::FlowState;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_flow_system::flow_config_struct! {
    /// Where a push flow pushes the dataset. The values that `auth` names are
    /// held as handles to sets of the dataset's owner
    #[serde_with::serde_as]
    pub struct FlowConfigRulePush {
        #[serde_as(as = "odf::metadata::serde::yaml::tasks::SyncEndpoint")]
        pub destination: odf::metadata::tasks::SyncEndpoint,
        pub force: bool,
        pub create_if_not_exists: bool,
    }
    => "PushRule"
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl FlowConfigRulePush {
    /// The rule a push flow was started with, which its snapshot holds
    pub fn of_flow(flow: &FlowState) -> Result<Self, InternalError> {
        let snapshot = flow
            .config_snapshot
            .as_ref()
            .filter(|snapshot| snapshot.rule_type == Self::TYPE_ID)
            .ok_or_else(|| InternalError::new("A push flow has no destination"))?;
        Self::from_flow_config(snapshot)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

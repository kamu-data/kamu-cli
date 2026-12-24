// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use indoc::{formatdoc, indoc};

use crate::{KAMU_CONFIG_WITH_FAST_FLOW_SYSTEM, merge_yaml_values};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A node config composed of config documents, each overriding the values
/// that the ones before it set
pub struct KamuConfigBuilder {
    config: serde_yaml::Value,
}

impl KamuConfigBuilder {
    pub fn new(base_config: &str) -> Self {
        Self {
            config: serde_yaml::from_str(base_config).unwrap(),
        }
    }

    pub fn with(mut self, config: &str) -> Self {
        merge_yaml_values(&mut self.config, serde_yaml::from_str(config).unwrap());
        self
    }

    /// Flows, including reactive downstream ones, finish within seconds, as in
    /// [`KAMU_CONFIG_WITH_FAST_FLOW_SYSTEM`], with the given throttling period
    pub fn with_fast_flows(self, mandatory_throttling_period_secs: u32) -> Self {
        self.with(KAMU_CONFIG_WITH_FAST_FLOW_SYSTEM)
            .with(&formatdoc!(
                r#"
                kind: CLIConfig
                version: 1
                content:
                  flowSystem:
                    mandatoryThrottlingPeriodSecs: {mandatory_throttling_period_secs}
                "#
            ))
    }

    /// Flows run as `Task` resources
    pub fn with_new_task_system(self) -> Self {
        self.with(indoc!(
            r#"
            kind: CLIConfig
            version: 1
            content:
              flowSystem:
                taskSystem: New
            "#
        ))
    }

    /// Task workers run with the given `executionIdentity`
    pub fn with_task_workers_execution_identity(self, execution_identity: &str) -> Self {
        self.with(&formatdoc!(
            r#"
            kind: CLIConfig
            version: 1
            content:
              backgroundAgents:
                taskWorkers:
                  executionIdentity: {execution_identity}
            "#
        ))
    }

    pub fn build(self) -> String {
        serde_yaml::to_string(&self.config).unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

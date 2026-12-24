// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use internal_error::{InternalError, ResultIntoInternal};
use kamu_flow_system as fs;
use serde::{Deserialize, Serialize};

use crate::FlowScopeDataset;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const DATASET_RESOURCE_TYPE: &str = "dev.kamu.resource.DatasetResource";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Serialize, Deserialize)]
pub struct DatasetResourceUpdateDetails {
    pub dataset_id: odf::DatasetID,
    pub source: DatasetUpdateSource,
    pub old_head_maybe: Option<odf::Multihash>,
    pub new_head: odf::Multihash,
}

impl DatasetResourceUpdateDetails {
    /// The cause with which a successful flow of a dataset activates the flows
    /// downstream of that dataset
    pub fn upstream_flow_cause(
        flow: &fs::FlowState,
        changes: fs::ResourceChanges,
        old_head_maybe: Option<odf::Multihash>,
        new_head: odf::Multihash,
        finish_time: DateTime<Utc>,
    ) -> Result<fs::FlowActivationCause, InternalError> {
        let details = Self {
            dataset_id: FlowScopeDataset::new(&flow.flow_binding.scope).dataset_id(),
            source: DatasetUpdateSource::UpstreamFlow {
                flow_type: flow.flow_binding.flow_type.clone(),
                flow_id: flow.flow_id,
                maybe_flow_config_snapshot: flow.config_snapshot.clone(),
            },
            old_head_maybe,
            new_head,
        };
        Ok(fs::FlowActivationCause::ResourceUpdate(
            fs::FlowActivationCauseResourceUpdate {
                activation_time: finish_time,
                changes,
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                details: serde_json::to_value(details).int_err()?,
            },
        ))
    }

    pub fn push_source_name(&self) -> Option<String> {
        match &self.source {
            DatasetUpdateSource::UpstreamFlow { .. }
            | DatasetUpdateSource::ExternallyDetectedChange
            | DatasetUpdateSource::SmartProtocolPush { .. } => None,
            DatasetUpdateSource::HttpIngest { source_name } => source_name.clone(),
        }
    }

    pub fn flow_description(&self) -> String {
        match &self.source {
            DatasetUpdateSource::UpstreamFlow { .. } => {
                "Flow activated by upstream flow".to_string()
            }
            DatasetUpdateSource::HttpIngest { source_name } => {
                format!("Flow activated by root dataset ingest via HTTP endpoint: {source_name:?}")
            }
            DatasetUpdateSource::SmartProtocolPush {
                account_name,
                is_force: _,
            } => {
                if let Some(account_name) = account_name {
                    format!(
                        "Flow activated via Smart Transfer Protocol push by account: \
                         {account_name})"
                    )
                } else {
                    "Flow activated via Smart Transfer Protocol push anonymously".to_string()
                }
            }
            DatasetUpdateSource::ExternallyDetectedChange => {
                "Flow activated by externally detected change".to_string()
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum DatasetUpdateSource {
    UpstreamFlow {
        flow_type: String,
        flow_id: fs::FlowID,
        maybe_flow_config_snapshot: Option<fs::FlowConfigurationRule>,
    },
    HttpIngest {
        source_name: Option<String>,
    },
    SmartProtocolPush {
        account_name: Option<odf::AccountName>,
        is_force: bool,
    },
    ExternallyDetectedChange,
}

impl DatasetUpdateSource {
    pub fn maybe_flow_config_snapshot(&self) -> Option<&fs::FlowConfigurationRule> {
        match self {
            DatasetUpdateSource::UpstreamFlow {
                maybe_flow_config_snapshot,
                ..
            } => maybe_flow_config_snapshot.as_ref(),
            DatasetUpdateSource::HttpIngest { .. }
            | DatasetUpdateSource::SmartProtocolPush { .. }
            | DatasetUpdateSource::ExternallyDetectedChange => None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

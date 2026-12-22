// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    KamuTaskKind,
    KamuTaskSpec,
    ResetToMetadataParams,
    SyncDirection,
    TaskResourceSpec,
    TaskSpecCanonicalizationError,
    TaskSpecCommon,
    TaskSpecFields,
    TaskSpecInputPollingIngest,
    TaskSpecInputProbe,
    TaskSpecInputResetToMetadata,
    TaskSpecInputWebhookDelivery,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A task spec as a manifest gives it: references not resolved yet
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskManifestSpec {
    Odf(odf::metadata::tasks::TaskSpecInput),
    PollingIngest(TaskSpecInputPollingIngest),
    ResetToMetadata(TaskSpecInputResetToMetadata),
    WebhookDelivery(TaskSpecInputWebhookDelivery),
    Probe(TaskSpecInputProbe),
}

impl TaskManifestSpec {
    /// `kind` as written: an ODF kind's short name or a Kamu kind's URI
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Odf(spec) => spec.into(),
            Self::PollingIngest(_) => KamuTaskKind::PollingIngest.uri(),
            Self::ResetToMetadata(_) => KamuTaskKind::ResetToMetadata.uri(),
            Self::WebhookDelivery(_) => KamuTaskKind::WebhookDelivery.uri(),
            Self::Probe(_) => KamuTaskKind::Probe.uri(),
        }
    }

    /// The dataset reference, for kinds that have one
    pub fn target(&self) -> Option<&odf::metadata::datasets::DatasetRef> {
        use odf::metadata::tasks::TaskSpecInput as OdfInput;

        match self {
            Self::Odf(OdfInput::Ingest(s)) => s.target.as_ref(),
            Self::Odf(OdfInput::Transform(s)) => s.target.as_ref(),
            Self::Odf(OdfInput::SyncFrom(s)) => s.target.as_ref(),
            Self::Odf(OdfInput::SyncTo(s)) => s.target.as_ref(),
            Self::Odf(OdfInput::Compaction(s)) => s.target.as_ref(),
            Self::Odf(OdfInput::Reset(s)) => s.target.as_ref(),
            Self::Odf(OdfInput::GarbageCollection(s)) => s.target.as_ref(),
            Self::Odf(OdfInput::Verify(s)) => s.target.as_ref(),
            Self::PollingIngest(s) => s.params.target.as_ref(),
            Self::ResetToMetadata(s) => s.params.target.as_ref(),
            Self::WebhookDelivery(s) => s.params.target.as_ref(),
            Self::Odf(OdfInput::WebhookCall(_)) | Self::Probe(_) => None,
        }
    }

    /// The remote endpoint of a sync, and whether it is pulled from or pushed to
    pub(crate) fn sync_endpoint(
        &self,
    ) -> Option<(&odf::metadata::tasks::SyncEndpointInput, SyncDirection)> {
        use odf::metadata::tasks::TaskSpecInput as OdfInput;

        match self {
            Self::Odf(OdfInput::SyncFrom(s)) => Some((&s.source, SyncDirection::Pull)),
            Self::Odf(OdfInput::SyncTo(s)) => Some((&s.destination, SyncDirection::Push)),
            Self::Odf(
                OdfInput::Ingest(_)
                | OdfInput::Transform(_)
                | OdfInput::Compaction(_)
                | OdfInput::Reset(_)
                | OdfInput::GarbageCollection(_)
                | OdfInput::Verify(_)
                | OdfInput::WebhookCall(_),
            )
            | Self::PollingIngest(_)
            | Self::ResetToMetadata(_)
            | Self::WebhookDelivery(_)
            | Self::Probe(_) => None,
        }
    }

    /// The stored form, before the target is resolved; kinds the node cannot
    /// resolve yet are refused
    pub(crate) fn into_unresolved(self) -> Result<TaskResourceSpec, TaskSpecCanonicalizationError> {
        use TaskSpecCanonicalizationError as E;
        use odf::metadata::tasks::{TaskSpec as Odf, TaskSpecInput as OdfInput};

        Ok(match self {
            Self::Odf(OdfInput::Transform(s)) => {
                TaskResourceSpec::Odf(Odf::Transform(odf::metadata::tasks::TaskSpecTransform {
                    name: s.name,
                    target: None,
                    service_account: TaskSpecCommon::check_no_service_account(
                        s.service_account.is_some(),
                    )?,
                    on_no_op: s.on_no_op,
                    on_failure: s.on_failure,
                }))
            }
            Self::Odf(OdfInput::Compaction(s)) => {
                TaskResourceSpec::Odf(Odf::Compaction(odf::metadata::tasks::TaskSpecCompaction {
                    name: s.name,
                    target: None,
                    service_account: TaskSpecCommon::check_no_service_account(
                        s.service_account.is_some(),
                    )?,
                    on_no_op: s.on_no_op,
                    on_failure: s.on_failure,
                    max_slice_size: s.max_slice_size,
                    max_slice_records: s.max_slice_records,
                }))
            }
            Self::Odf(OdfInput::Reset(s)) => {
                TaskResourceSpec::Odf(Odf::Reset(odf::metadata::tasks::TaskSpecReset {
                    name: s.name,
                    target: None,
                    service_account: TaskSpecCommon::check_no_service_account(
                        s.service_account.is_some(),
                    )?,
                    on_no_op: s.on_no_op,
                    on_failure: s.on_failure,
                    r#ref: s.r#ref,
                    new_block_hash: s.new_block_hash,
                    old_block_hash: s.old_block_hash,
                }))
            }
            Self::Odf(OdfInput::GarbageCollection(s)) => TaskResourceSpec::Odf(
                Odf::GarbageCollection(odf::metadata::tasks::TaskSpecGarbageCollection {
                    name: s.name,
                    target: None,
                    service_account: TaskSpecCommon::check_no_service_account(
                        s.service_account.is_some(),
                    )?,
                    on_no_op: s.on_no_op,
                    on_failure: s.on_failure,
                }),
            ),
            Self::Odf(OdfInput::Verify(s)) => {
                TaskResourceSpec::Odf(Odf::Verify(odf::metadata::tasks::TaskSpecVerify {
                    name: s.name,
                    target: None,
                    service_account: TaskSpecCommon::check_no_service_account(
                        s.service_account.is_some(),
                    )?,
                    on_no_op: s.on_no_op,
                    on_failure: s.on_failure,
                    replay_transform: s.replay_transform,
                }))
            }
            Self::Odf(OdfInput::SyncFrom(s)) => {
                TaskResourceSpec::Odf(Odf::SyncFrom(odf::metadata::tasks::TaskSpecSyncFrom {
                    name: s.name,
                    target: None,
                    service_account: TaskSpecCommon::check_no_service_account(
                        s.service_account.is_some(),
                    )?,
                    on_no_op: s.on_no_op,
                    on_failure: s.on_failure,
                    // The pre-apply step resolves the credentials
                    source: odf::metadata::tasks::SyncEndpoint {
                        url: s.source.url,
                        auth: None,
                    },
                    force: s.force,
                }))
            }
            Self::Odf(OdfInput::SyncTo(s)) => {
                TaskResourceSpec::Odf(Odf::SyncTo(odf::metadata::tasks::TaskSpecSyncTo {
                    name: s.name,
                    target: None,
                    service_account: TaskSpecCommon::check_no_service_account(
                        s.service_account.is_some(),
                    )?,
                    on_no_op: s.on_no_op,
                    on_failure: s.on_failure,
                    // The pre-apply step resolves the credentials
                    destination: odf::metadata::tasks::SyncEndpoint {
                        url: s.destination.url,
                        auth: None,
                    },
                    force: s.force,
                    create_if_not_exists: s.create_if_not_exists,
                }))
            }
            Self::Odf(spec @ (OdfInput::Ingest(_) | OdfInput::WebhookCall(_))) => {
                return Err(E::KindNotSupported {
                    kind: (&spec).into(),
                });
            }
            Self::PollingIngest(KamuTaskSpec { common, params }) => {
                TaskResourceSpec::PollingIngest(KamuTaskSpec {
                    common: common.into_unresolved()?,
                    params: params.into_unresolved(),
                })
            }
            Self::ResetToMetadata(KamuTaskSpec { common, params: _ }) => {
                TaskResourceSpec::ResetToMetadata(KamuTaskSpec {
                    common: common.into_unresolved()?,
                    params: ResetToMetadataParams { target: None },
                })
            }
            Self::WebhookDelivery(KamuTaskSpec { common, params }) => {
                TaskResourceSpec::WebhookDelivery(KamuTaskSpec {
                    common: common.into_unresolved()?,
                    params: params.into_unresolved(),
                })
            }
            Self::Probe(KamuTaskSpec { common, params }) => TaskResourceSpec::Probe(KamuTaskSpec {
                common: common.into_unresolved()?,
                params,
            }),
        })
    }

    pub(crate) fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        let fields = match self {
            Self::Odf(spec) => {
                let mut json = serde_json::to_value(
                    odf::metadata::serde::yaml::tasks::TaskSpecInput::from(spec.clone()),
                )?;
                if let odf::metadata::tasks::TaskSpecInput::Compaction(s) = spec {
                    TaskSpecFields::keep_exact_slice_size(&mut json, s.max_slice_size);
                }
                return Ok(json);
            }
            Self::PollingIngest(s) => s.to_fields(self.kind())?,
            Self::ResetToMetadata(s) => s.to_fields(self.kind())?,
            Self::WebhookDelivery(s) => s.to_fields(self.kind())?,
            Self::Probe(s) => s.to_fields(self.kind())?,
        };
        Ok(serde_json::Value::Object(fields))
    }

    pub(crate) fn from_json(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        use serde::de::Error as _;

        match TaskSpecFields::split(value)? {
            TaskSpecFields::Odf(value) => {
                let proxy: odf::metadata::serde::yaml::tasks::TaskSpecInput =
                    serde_json::from_value(value)?;
                proxy
                    .try_into()
                    .map(Self::Odf)
                    .map_err(serde_json::Error::custom)
            }
            TaskSpecFields::Kamu(kind, fields) => match kind {
                KamuTaskKind::PollingIngest => {
                    KamuTaskSpec::from_fields(fields).map(Self::PollingIngest)
                }
                KamuTaskKind::ResetToMetadata => {
                    KamuTaskSpec::from_fields(fields).map(Self::ResetToMetadata)
                }
                KamuTaskKind::WebhookDelivery => {
                    KamuTaskSpec::from_fields(fields).map(Self::WebhookDelivery)
                }
                KamuTaskKind::Probe => KamuTaskSpec::from_fields(fields).map(Self::Probe),
            },
        }
    }
}

impl Serialize for TaskManifestSpec {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        use serde::ser::Error as _;

        self.to_json()
            .map_err(S::Error::custom)?
            .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TaskManifestSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error as _;

        Self::from_json(serde_json::Value::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

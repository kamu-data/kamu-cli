// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use url::Url;

use crate::{
    ConcurrencyKey,
    KamuTaskKind,
    KamuTaskSpec,
    SyncDirection,
    TaskKind,
    TaskSpecCanonicalizationError,
    TaskSpecCommon,
    TaskSpecFields,
    TaskSpecPollingIngest,
    TaskSpecProbe,
    TaskSpecResetToMetadata,
    TaskSpecWebhookDelivery,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The stored spec of a task: references resolved to handles and defaults
/// filled. Serializes with `kind` beside the other fields, the same for ODF and
/// Kamu kinds
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskResourceSpec {
    Odf(odf::metadata::tasks::TaskSpec),
    PollingIngest(TaskSpecPollingIngest),
    ResetToMetadata(TaskSpecResetToMetadata),
    WebhookDelivery(TaskSpecWebhookDelivery),
    Probe(TaskSpecProbe),
}

impl TaskResourceSpec {
    /// The longest destination URL of a push, in bytes once normalized. The
    /// URL is the concurrency key, which the queue indexes, and an index entry
    /// has a size limit
    pub(crate) const MAX_PUSH_DESTINATION_BYTES: usize = 1024;

    /// Refuses a destination URL of a push over
    /// [`Self::MAX_PUSH_DESTINATION_BYTES`]
    pub fn check_push_destination_length(url: &str) -> Result<(), TaskSpecCanonicalizationError> {
        if Self::normalized_url(url).len() > Self::MAX_PUSH_DESTINATION_BYTES {
            return Err(TaskSpecCanonicalizationError::PushDestinationTooLong {
                max_bytes: Self::MAX_PUSH_DESTINATION_BYTES,
            });
        }
        Ok(())
    }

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

    /// The kind's name in the task queue: an ODF kind's short name, or a Kamu
    /// kind's name without its URI
    pub fn task_kind(&self) -> TaskKind {
        let kind = self.kind();
        let name = kind.rsplit('/').next().unwrap_or(kind);
        TaskKind::try_new(name).expect("Every task kind's name is a valid queue kind")
    }

    /// Tasks of one key run one at a time, in the order they were queued:
    /// those moving one dataset's `HEAD`, pushes to one destination, the
    /// deliveries of one webhook subscription, and probes that name a key
    pub fn concurrency_key(&self) -> Option<ConcurrencyKey> {
        use odf::metadata::tasks::TaskSpec as Odf;

        match self {
            Self::Odf(
                Odf::Transform(_)
                | Odf::Compaction(_)
                | Odf::Reset(_)
                | Odf::GarbageCollection(_)
                | Odf::SyncFrom(_),
            )
            | Self::PollingIngest(_)
            | Self::ResetToMetadata(_) => self
                .target()
                .map(|target| ConcurrencyKey::new(target.id.to_string())),
            Self::Odf(Odf::SyncTo(spec)) => Some(ConcurrencyKey::new(Self::normalized_url(
                &spec.destination.url,
            ))),
            Self::WebhookDelivery(spec) => {
                Some(ConcurrencyKey::new(spec.params.subscription.to_string()))
            }
            Self::Probe(spec) => spec.params.concurrency_key.clone().map(ConcurrencyKey::new),
            // Refused at apply, but for `Verify`: read-only, it never waits for
            // writers nor blocks them
            Self::Odf(Odf::Verify(_) | Odf::Ingest(_) | Odf::WebhookCall(_)) => None,
        }
    }

    /// The dataset the task works on, for kinds that have one
    pub fn target(&self) -> Option<&odf::DatasetHandle> {
        use odf::metadata::tasks::TaskSpec as Odf;

        match self {
            Self::Odf(Odf::Ingest(s)) => s.target.as_ref(),
            Self::Odf(Odf::Transform(s)) => s.target.as_ref(),
            Self::Odf(Odf::SyncFrom(s)) => s.target.as_ref(),
            Self::Odf(Odf::SyncTo(s)) => s.target.as_ref(),
            Self::Odf(Odf::Compaction(s)) => s.target.as_ref(),
            Self::Odf(Odf::Reset(s)) => s.target.as_ref(),
            Self::Odf(Odf::GarbageCollection(s)) => s.target.as_ref(),
            Self::Odf(Odf::Verify(s)) => s.target.as_ref(),
            Self::PollingIngest(s) => s.params.target.as_ref(),
            Self::ResetToMetadata(s) => s.params.target.as_ref(),
            Self::WebhookDelivery(s) => s.params.target.as_ref(),
            Self::Odf(Odf::WebhookCall(_)) | Self::Probe(_) => None,
        }
    }

    /// The remote endpoint of a sync, and whether it is pulled from or pushed to
    pub fn sync_endpoint(&self) -> Option<(&odf::metadata::tasks::SyncEndpoint, SyncDirection)> {
        use odf::metadata::tasks::TaskSpec as Odf;

        match self {
            Self::Odf(Odf::SyncFrom(s)) => Some((&s.source, SyncDirection::Pull)),
            Self::Odf(Odf::SyncTo(s)) => Some((&s.destination, SyncDirection::Push)),
            Self::Odf(
                Odf::Ingest(_)
                | Odf::Transform(_)
                | Odf::Compaction(_)
                | Odf::Reset(_)
                | Odf::GarbageCollection(_)
                | Odf::Verify(_)
                | Odf::WebhookCall(_),
            )
            | Self::PollingIngest(_)
            | Self::ResetToMetadata(_)
            | Self::WebhookDelivery(_)
            | Self::Probe(_) => None,
        }
    }

    /// [`Self::sync_endpoint`], to change
    pub fn sync_endpoint_mut(
        &mut self,
    ) -> Option<(&mut odf::metadata::tasks::SyncEndpoint, SyncDirection)> {
        use odf::metadata::tasks::TaskSpec as Odf;

        match self {
            Self::Odf(Odf::SyncFrom(s)) => Some((&mut s.source, SyncDirection::Pull)),
            Self::Odf(Odf::SyncTo(s)) => Some((&mut s.destination, SyncDirection::Push)),
            Self::Odf(
                Odf::Ingest(_)
                | Odf::Transform(_)
                | Odf::Compaction(_)
                | Odf::Reset(_)
                | Odf::GarbageCollection(_)
                | Odf::Verify(_)
                | Odf::WebhookCall(_),
            )
            | Self::PollingIngest(_)
            | Self::ResetToMetadata(_)
            | Self::WebhookDelivery(_)
            | Self::Probe(_) => None,
        }
    }

    /// One form of each address of a remote dataset: the host in lower case, as
    /// for every scheme, and a trailing `/`, as a sync resolves it. A text that
    /// is no URL is left as it is
    fn normalized_url(url: &str) -> String {
        let Ok(mut url) = Url::parse(url) else {
            return url.to_string();
        };
        if let Some(host) = url.host_str().map(str::to_lowercase) {
            // A host that cannot be set keeps its case
            url.set_host(Some(&host)).ok();
        }
        if !url.path().ends_with('/') {
            url.set_path(&format!("{}/", url.path()));
        }
        url.into()
    }

    /// Whether the kind works on a dataset
    pub fn has_target_field(&self) -> bool {
        use odf::metadata::tasks::TaskSpec as Odf;

        match self {
            Self::Odf(
                Odf::Ingest(_)
                | Odf::Transform(_)
                | Odf::SyncFrom(_)
                | Odf::SyncTo(_)
                | Odf::Compaction(_)
                | Odf::Reset(_)
                | Odf::GarbageCollection(_)
                | Odf::Verify(_),
            )
            | Self::PollingIngest(_)
            | Self::ResetToMetadata(_)
            | Self::WebhookDelivery(_) => true,
            Self::Odf(Odf::WebhookCall(_)) | Self::Probe(_) => false,
        }
    }

    /// Sets the resolved target, where the kind has one, and fills the
    /// defaults. Idempotent. Kinds whose other references the node cannot
    /// resolve yet are refused.
    pub fn canonicalized(
        self,
        target: Option<odf::DatasetHandle>,
    ) -> Result<Self, TaskSpecCanonicalizationError> {
        use TaskSpecCanonicalizationError as E;
        use odf::metadata::tasks::TaskSpec as Odf;

        macro_rules! odf_canonical {
            ($variant:ident, $spec:ident) => {{
                let mut s = $spec;
                TaskSpecCommon::check_no_service_account(s.service_account.is_some())?;
                s.target = target;
                TaskSpecCommon::fill_defaults(&mut s.on_no_op, &mut s.on_failure);
                Odf::$variant(s)
            }};
        }

        Ok(match self {
            Self::Odf(Odf::Transform(s)) => Self::Odf(odf_canonical!(Transform, s)),
            Self::Odf(Odf::Compaction(s)) => Self::Odf(odf_canonical!(Compaction, s)),
            Self::Odf(Odf::GarbageCollection(s)) => Self::Odf(odf_canonical!(GarbageCollection, s)),
            Self::Odf(Odf::Verify(s)) => Self::Odf(odf_canonical!(Verify, s)),
            Self::Odf(Odf::SyncFrom(s)) => Self::Odf(odf_canonical!(SyncFrom, s)),
            Self::Odf(Odf::SyncTo(s)) => {
                Self::check_push_destination_length(&s.destination.url)?;
                Self::Odf(odf_canonical!(SyncTo, s))
            }
            Self::Odf(Odf::Reset(mut s)) => {
                let reference = s.r#ref.get_or_insert_with(|| {
                    odf::metadata::tasks::TaskSpecReset::default_ref().into()
                });
                if reference != odf::BlockRef::Head.as_str() {
                    return Err(E::ResetReferenceNotSupported {
                        reference: reference.clone(),
                    });
                }
                Self::Odf(odf_canonical!(Reset, s))
            }
            Self::Odf(spec @ (Odf::Ingest(_) | Odf::WebhookCall(_))) => {
                return Err(E::KindNotSupported {
                    kind: (&spec).into(),
                });
            }
            Self::PollingIngest(KamuTaskSpec { common, mut params }) => {
                params.target = target;
                params.fetch_uncacheable.get_or_insert(false);
                Self::PollingIngest(KamuTaskSpec {
                    common: common.canonicalized()?,
                    params,
                })
            }
            Self::ResetToMetadata(KamuTaskSpec { common, mut params }) => {
                params.target = target;
                Self::ResetToMetadata(KamuTaskSpec {
                    common: common.canonicalized()?,
                    params,
                })
            }
            Self::WebhookDelivery(KamuTaskSpec { common, mut params }) => {
                params.target = target;
                Self::WebhookDelivery(KamuTaskSpec {
                    common: common.canonicalized()?,
                    params,
                })
            }
            Self::Probe(KamuTaskSpec { common, params }) => Self::Probe(KamuTaskSpec {
                common: common.canonicalized()?,
                params: params.canonicalized()?,
            }),
        })
    }

    /// Whether this is a spec as the pre-apply step stores it: the target set
    /// where the kind has one, and nothing left for canonicalization to change
    pub(crate) fn is_canonical(&self) -> bool {
        (!self.has_target_field() || self.target().is_some())
            && self.clone().canonicalized(self.target().cloned()).as_ref() == Ok(self)
    }

    pub(crate) fn to_json(&self) -> Result<serde_json::Value, serde_json::Error> {
        let fields = match self {
            Self::Odf(spec) => {
                let mut json = serde_json::to_value(
                    odf::metadata::serde::yaml::tasks::TaskSpec::from(spec.clone()),
                )?;
                if let odf::metadata::tasks::TaskSpec::Compaction(s) = spec {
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
                let proxy: odf::metadata::serde::yaml::tasks::TaskSpec =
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

impl Serialize for TaskResourceSpec {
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

impl<'de> Deserialize<'de> for TaskResourceSpec {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error as _;

        Self::from_json(serde_json::Value::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

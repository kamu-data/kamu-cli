// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::cmp::Ordering;
use std::fmt::Display;
use std::hash::{Hash, Hasher};

use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Resource
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl<SpecT, SpecTInput> From<resources::Resource<SpecT>> for resources::ResourceInput<SpecTInput>
where
    SpecT: Into<SpecTInput>,
{
    fn from(value: resources::Resource<SpecT>) -> Self {
        let resources::Resource {
            schema,
            headers,
            spec,
            status: _,
        } = value;
        Self {
            schema,
            headers: headers.into(),
            spec: spec.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ResourcePhase
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl Display for resources::ResourcePhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ResourceHeaders
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<resources::ResourceHeaders> for resources::ResourceHeadersInput {
    fn from(value: resources::ResourceHeaders) -> Self {
        let resources::ResourceHeaders {
            id,
            name,
            account,
            labels,
            annotations,
            owner_references,
            generation: _,
            status_generation: _,
            created_at: _,
            updated_at: _,
            deletion_requested_at: _,
            deleted_at: _,
        } = value;
        Self {
            id: Some(id),
            name: Some(name),
            account: Some(account.into()),
            labels: Some(labels),
            annotations: Some(annotations),
            owner_references: owner_references.map(|v| v.into_iter().map(Into::into).collect()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ResourceRef
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl std::str::FromStr for resources::ResourceRef {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let Some((typ, account, name)) = Grammar::match_resource_ref(s) else {
            return Err(::multiformats::ParseError::<Self>::new(s));
        };

        Ok(Self {
            account: account.map(|s| AccountName::new_unchecked(s).into()),
            r#type: Some(resources::TypeName::new_unchecked(typ).into()),
            id: None,
            did: None,
            name: Some(resources::ResourceName::new_unchecked(name)),
        })
    }
}

impl_parse_error!(resources::ResourceRef);
impl_try_from_str!(resources::ResourceRef);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ResourceHandle
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<resources::ResourceHandle> for resources::ResourceRef {
    fn from(value: resources::ResourceHandle) -> Self {
        let resources::ResourceHandle {
            account,
            r#type,
            id,
            did,
            name,
        } = value;
        Self {
            account: Some(account.into()),
            r#type: Some(r#type.into()),
            id: Some(id),
            did,
            name: Some(name),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ResourceOwnerRef
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl std::str::FromStr for auth::ResourceOwnerRef {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // TODO: Support more short types:
        // - {id|name}
        // - {User|Org}:{id|name}
        let Some((name, "")) = Grammar::match_account_name(s) else {
            return Err(::multiformats::ParseError::<Self>::new(s));
        };

        Ok(Self {
            r#type: None,
            id: None,
            did: None,
            name: Some(auth::AccountName::new_unchecked(name)),
        })
    }
}

impl_parse_error!(auth::ResourceOwnerRef);
impl_try_from_str!(auth::ResourceOwnerRef);

impl From<auth::AccountDid> for auth::ResourceOwnerRef {
    fn from(value: auth::AccountDid) -> Self {
        Self {
            r#type: None,
            id: None,
            did: Some(value),
            name: None,
        }
    }
}

impl From<auth::AccountName> for auth::ResourceOwnerRef {
    fn from(value: AccountName) -> Self {
        Self {
            r#type: None,
            id: None,
            did: None,
            name: Some(value),
        }
    }
}

impl From<auth::ResourceOwnerHandle> for auth::ResourceOwnerRef {
    fn from(value: auth::ResourceOwnerHandle) -> Self {
        let auth::ResourceOwnerHandle {
            r#type,
            id,
            did,
            name,
        } = value;
        Self {
            r#type: Some(r#type.into()),
            id: Some(id),
            did: Some(did),
            name: Some(name),
        }
    }
}

impl From<auth::ResourceOwnerRef> for resources::ResourceRef {
    fn from(value: auth::ResourceOwnerRef) -> Self {
        let auth::ResourceOwnerRef {
            r#type,
            id,
            did,
            name,
        } = value;
        Self {
            account: None,
            r#type,
            id,
            did: did.map(Into::into),
            name: name.map(Into::into),
        }
    }
}

impl auth::ResourceOwnerRef {
    /// Whether every field this reference gives agrees with `handle`. A type
    /// given by its short name is compared with the last segment of the
    /// handle's canonical type URI (`.../{context}/{version}/{TypeName}`).
    pub fn matches(&self, handle: &auth::ResourceOwnerHandle) -> bool {
        let Self {
            r#type,
            id,
            did,
            name,
        } = self;

        let type_matches = match r#type {
            Some(resources::TypeRef::Uri(uri)) => *uri == handle.r#type,
            Some(resources::TypeRef::Name(type_name)) => handle
                .r#type
                .as_str()
                .rsplit_once('/')
                .is_some_and(|(_, last_segment)| {
                    type_name.as_str().eq_ignore_ascii_case(last_segment)
                }),
            None => true,
        };

        type_matches
            && id.is_none_or(|id| id == handle.id)
            && did.as_ref().is_none_or(|did| *did == handle.did)
            && name.as_ref().is_none_or(|name| *name == handle.name)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ResourceOwnerHandle
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl Hash for auth::ResourceOwnerHandle {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // self.r#type.hash(state);
        self.id.hash(state);
        // self.did.hash(state);
        // self.name.hash(state);
    }
}

impl cheap_clone::CheapClone for auth::ResourceOwnerHandle {
    fn cheap_clone(&self) -> Self {
        self.clone()
    }
}

impl From<auth::ResourceOwnerHandle> for resources::ResourceRef {
    fn from(value: auth::ResourceOwnerHandle) -> Self {
        auth::ResourceOwnerRef::from(value).into()
    }
}

impl auth::ResourceOwnerHandle {
    pub fn new(
        r#type: resources::TypeUri,
        id: resources::ResourceID,
        did: auth::AccountDid,
        name: auth::AccountName,
    ) -> Self {
        Self {
            r#type,
            id,
            did,
            name,
        }
    }

    pub fn new_user(
        id: resources::ResourceID,
        did: auth::AccountDid,
        name: auth::AccountName,
    ) -> Self {
        Self {
            r#type: auth::User::type_uri().cheap_clone(),
            id,
            did,
            name,
        }
    }

    /// Deterministic owner for tests. IDs are derived from the name the same way as for
    /// seeded test accounts and subjects, so the two compare equal.
    #[cfg(feature = "testing")]
    pub fn new_user_seeded(name: &str) -> Self {
        Self::new_user(
            crate::resources::ResourceID::new_seeded(name.as_bytes()),
            AccountID::new_seeded_ed25519(name.as_bytes()),
            AccountName::new_unchecked(name),
        )
    }

    pub fn cheap_clone(&self) -> Self {
        self.clone()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// PolicyRef
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// The spec defines no short form, so only the structured form is accepted
impl std::str::FromStr for auth::PolicyRef {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Err(::multiformats::ParseError::<Self>::new(s))
    }
}

impl_parse_error!(auth::PolicyRef);
impl_try_from_str!(auth::PolicyRef);

impl From<auth::PolicyRef> for resources::ResourceRef {
    fn from(value: auth::PolicyRef) -> Self {
        let auth::PolicyRef { account, id, name } = value;
        Self {
            account,
            r#type: Some(auth::Policy::type_uri().cheap_clone().into()),
            id,
            did: None,
            name,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// PrincipalRef
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl std::str::FromStr for auth::PrincipalRef {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let Some((typ, account, name)) = Grammar::match_resource_ref(s) else {
            return Err(::multiformats::ParseError::<Self>::new(s));
        };

        Ok(Self {
            r#type: Some(resources::TypeName::new_unchecked(typ).into()),
            account: account.map(|s| AccountName::new_unchecked(s).into()),
            id: None,
            did: None,
            name: Some(resources::ResourceName::new_unchecked(name)),
        })
    }
}

impl_parse_error!(auth::PrincipalRef);
impl_try_from_str!(auth::PrincipalRef);

impl From<auth::PrincipalRef> for resources::ResourceRef {
    fn from(value: auth::PrincipalRef) -> Self {
        let auth::PrincipalRef {
            r#type,
            account,
            id,
            did,
            name,
        } = value;
        Self {
            account,
            r#type,
            id,
            did,
            name,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// PrincipalHandle
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<auth::PrincipalHandle> for resources::ResourceRef {
    fn from(value: auth::PrincipalHandle) -> Self {
        let auth::PrincipalHandle {
            r#type,
            account,
            id,
            did,
            name,
        } = value;
        Self {
            account: account.map(Into::into),
            r#type: Some(r#type.into()),
            id: Some(id),
            did,
            name: Some(name),
        }
    }
}

impl auth::Node {
    /// Reserved name of the local node (RFC-020, Appendix C)
    pub const NAME: &'static str = "node";

    /// The resource ID of the node, as a principal and as an owner of
    /// resources. Seeded from its name, so it is the same on every node
    pub fn resource_id() -> resources::ResourceID {
        resources::ResourceID::new(uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            Self::NAME.as_bytes(),
        ))
    }
}

impl auth::PrincipalHandle {
    /// Whether the principal is the node, acting in system work
    pub fn is_node(&self) -> bool {
        self.r#type == *auth::Node::type_uri()
    }

    /// The account of a principal that is a user; `None` for any other
    /// principal
    pub fn user_account_did(&self) -> Option<AccountID> {
        if self.r#type != *auth::User::type_uri() {
            return None;
        }
        self.did.clone().map(AccountID::from)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// DatasetRef
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The short form `Dataset:[account/]name`: a reference of any other type is
/// not a dataset reference
impl std::str::FromStr for datasets::DatasetRef {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let Some((typ, account, name)) = Grammar::match_resource_ref(s) else {
            return Err(::multiformats::ParseError::<Self>::new(s));
        };

        let is_dataset_type = datasets::Dataset::type_uri_str()
            .rsplit_once('/')
            .is_some_and(|(_, type_name)| typ.eq_ignore_ascii_case(type_name));
        if !is_dataset_type {
            return Err(::multiformats::ParseError::<Self>::new(s));
        }

        Ok(Self {
            account: account.map(|s| AccountName::new_unchecked(s).into()),
            id: None,
            did: None,
            name: Some(resources::ResourceName::new_unchecked(name)),
        })
    }
}

impl_parse_error!(datasets::DatasetRef);
impl_try_from_str!(datasets::DatasetRef);

impl From<DatasetID> for datasets::DatasetRef {
    fn from(value: DatasetID) -> Self {
        Self {
            account: None,
            id: None,
            did: Some(value),
            name: None,
        }
    }
}

impl From<datasets::DatasetHandle> for datasets::DatasetRef {
    fn from(value: datasets::DatasetHandle) -> Self {
        let datasets::DatasetHandle {
            account,
            id,
            did,
            name,
            kind: _,
        } = value;
        Self {
            account: Some(account.into()),
            id: Some(id),
            did: Some(did),
            name: Some(name),
        }
    }
}

impl From<datasets::DatasetRef> for resources::ResourceRef {
    fn from(value: datasets::DatasetRef) -> Self {
        let datasets::DatasetRef {
            account,
            id,
            did,
            name,
        } = value;
        Self {
            account,
            r#type: Some(datasets::Dataset::type_uri().cheap_clone().into()),
            id,
            did: did.map(Into::into),
            name,
        }
    }
}

impl datasets::DatasetRef {
    /// Whether every field this reference gives agrees with `handle`
    pub fn matches(&self, handle: &datasets::DatasetHandle) -> bool {
        let Self {
            account,
            id,
            did,
            name,
        } = self;

        account
            .as_ref()
            .is_none_or(|account| account.matches(&handle.account))
            && id.is_none_or(|id| id == handle.id)
            && did.as_ref().is_none_or(|did| *did == handle.did)
            && name.as_ref().is_none_or(|name| *name == handle.name)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// DatasetHandle
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::DatasetHandle {
    pub fn new(
        account: auth::ResourceOwnerHandle,
        id: resources::ResourceID,
        did: datasets::DatasetDid,
        name: DatasetName,
        kind: datasets::DatasetKind,
    ) -> Self {
        Self {
            account,
            id,
            did,
            name,
            kind,
        }
    }

    /// Handle for tests, with a resource ID derived from the DID, so handles
    /// built separately for one dataset compare equal
    #[cfg(feature = "testing")]
    pub fn new_with_seeded_id(
        account: auth::ResourceOwnerHandle,
        did: datasets::DatasetDid,
        name: DatasetName,
        kind: datasets::DatasetKind,
    ) -> Self {
        let id = resources::ResourceID::new_seeded(did.as_did_str().to_string().as_bytes());
        Self::new(account, id, did, name, kind)
    }

    #[cfg(feature = "testing")]
    pub fn new_seeded(
        account: auth::ResourceOwnerHandle,
        name: impl AsRef<str>,
        kind: datasets::DatasetKind,
    ) -> Self {
        let did = {
            let mut seed = Vec::new();
            seed.extend(account.name.as_bytes());
            seed.extend(name.as_ref().as_bytes());
            datasets::DatasetDid::new_seeded_ed25519(&seed)
        };

        Self::new_with_seeded_id(
            account,
            did,
            DatasetName::new_unchecked(&name.as_ref()),
            kind,
        )
    }

    pub fn alias(&self) -> DatasetAliasResolved {
        DatasetAliasResolved {
            account_name: self.account.name.cheap_clone(),
            dataset_name: self.name.cheap_clone(),
        }
    }

    pub fn as_local_ref(&self) -> DatasetRef {
        DatasetRef::from(self)
    }

    pub fn as_any_ref(&self) -> DatasetRefAny {
        DatasetRefAny::from(self)
    }

    // TODO: Create a by-ref version of alias
    pub fn cmp_by_alias(&self, other: &Self) -> Ordering {
        let ord = self.account.name.cmp(&other.account.name);
        if !ord.is_eq() {
            ord
        } else {
            self.name.cmp(&other.name)
        }
    }
}

impl Display for datasets::DatasetHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.account.name, self.name)
    }
}

impl Hash for datasets::DatasetHandle {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}

impl From<datasets::DatasetHandle> for resources::ResourceRef {
    fn from(value: datasets::DatasetHandle) -> Self {
        datasets::DatasetRef::from(value).into()
    }
}

/// Drops the resource IDs, which the target type lacks
impl From<datasets::DatasetHandle> for DatasetHandle {
    fn from(value: datasets::DatasetHandle) -> Self {
        Self::new(
            value.did,
            DatasetAlias::new(
                Some(AccountName::new_unchecked(value.account.name.as_str())),
                DatasetName::new_unchecked(value.name.as_str()),
            ),
            value.kind,
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Secret
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl std::str::FromStr for config::Secret {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self {
            value: s.into(),
            content_encoding: None,
        })
    }
}

impl_parse_error!(config::Secret);
impl_try_from_str!(config::Secret);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Variable
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl std::str::FromStr for config::Variable {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self { value: s.into() })
    }
}

impl_parse_error!(config::Variable);
impl_try_from_str!(config::Variable);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ValueRef
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `ValueRef` has no string form: parsing one is refused rather than guessed
impl std::str::FromStr for config::ValueRef {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Err(::multiformats::ParseError::new(s))
    }
}

impl_parse_error!(config::ValueRef);
impl_try_from_str!(config::ValueRef);

impl From<config::ValueRef> for resources::ResourceRef {
    fn from(value: config::ValueRef) -> Self {
        let config::ValueRef {
            account,
            r#type,
            id,
            name,
            path: _,
        } = value;
        Self {
            account,
            r#type,
            id,
            did: None,
            name,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ValueHandle
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A reference to the same value, by the ID of its set
impl From<config::ValueHandle> for config::ValueRef {
    fn from(value: config::ValueHandle) -> Self {
        Self {
            account: None,
            id: Some(value.id),
            r#type: Some(value.r#type.into()),
            name: None,
            path: value.path,
        }
    }
}

impl From<config::ValueHandle> for resources::ResourceRef {
    fn from(value: config::ValueHandle) -> Self {
        let config::ValueHandle {
            account,
            r#type,
            id,
            name,
            path: _,
        } = value;
        Self {
            account: Some(account.into()),
            r#type: Some(r#type.into()),
            id: Some(id),
            did: None,
            name: Some(name),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// SyncAuth
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The same credentials, each value referenced by the ID of its set
impl From<tasks::SyncAuth> for tasks::SyncAuthInput {
    fn from(value: tasks::SyncAuth) -> Self {
        match value {
            tasks::SyncAuth::Bearer(auth) => Self::Bearer(tasks::SyncAuthInputBearer {
                token: auth.token.into(),
            }),
            tasks::SyncAuth::Aws(auth) => Self::Aws(tasks::SyncAuthInputAws {
                endpoint: auth.endpoint,
                region: auth.region,
                access_key: auth.access_key.map(Into::into),
                secret_key: auth.secret_key.map(Into::into),
            }),
            tasks::SyncAuth::Headers(auth) => Self::Headers(tasks::SyncAuthInputHeaders {
                headers: auth
                    .headers
                    .into_iter()
                    .map(|header| tasks::SyncAuthHeaderInput {
                        name: header.name,
                        value: header.value.into(),
                    })
                    .collect(),
            }),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// PersistentVolumeRef
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl std::str::FromStr for storage::PersistentVolumeRef {
    type Err = ::multiformats::ParseError<Self>;

    fn from_str(_s: &str) -> Result<Self, Self::Err> {
        todo!()
    }
}

impl_parse_error!(storage::PersistentVolumeRef);
impl_try_from_str!(storage::PersistentVolumeRef);

impl From<storage::PersistentVolumeRef> for resources::ResourceRef {
    fn from(value: storage::PersistentVolumeRef) -> Self {
        let storage::PersistentVolumeRef { account, id, name } = value;
        Self {
            account,
            r#type: Some(storage::PersistentVolume::type_uri().cheap_clone().into()),
            id,
            did: None,
            name,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// OffsetInterval
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::OffsetInterval {
    pub fn len(&self) -> usize {
        usize::try_from(self.end - self.start + 1).unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// AddData
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::AddData {
    /// Helper for determining the last record offset in the dataset
    pub fn last_offset(&self) -> Option<u64> {
        self.new_data
            .as_ref()
            .map(|d| d.offset_interval.end)
            .or(self.prev_offset)
    }

    pub fn is_empty(&self) -> bool {
        self.new_data.is_none()
            && self.new_checkpoint.is_none()
            && self.new_watermark.is_none()
            && self.new_source_state.is_none()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ExecuteTransform
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::ExecuteTransform {
    /// Helper for determining the last record offset in the dataset
    pub fn last_offset(&self) -> Option<u64> {
        self.new_data
            .as_ref()
            .map(|d| d.offset_interval.end)
            .or(self.prev_offset)
    }

    pub fn is_empty(&self) -> bool {
        self.new_data.is_none() && self.new_checkpoint.is_none() && self.new_watermark.is_none()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ExecuteTransformInput
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::ExecuteTransformInput {
    /// Helper for determining the input's last block hash included in the
    /// transaction
    pub fn last_block_hash(&self) -> Option<&Multihash> {
        self.new_block_hash
            .as_ref()
            .or(self.prev_block_hash.as_ref())
    }

    /// Helper for determining the input's last record offset included in the
    /// transaction
    pub fn last_offset(&self) -> Option<u64> {
        self.new_offset.or(self.prev_offset)
    }

    /// Helper for determining the number of records included in the transaction
    /// from this input
    pub fn num_records(&self) -> u64 {
        if let Some(new_offset) = self.new_offset {
            if let Some(prev_offset) = self.prev_offset {
                new_offset - prev_offset
            } else {
                new_offset + 1
            }
        } else {
            0
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Transform
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::Transform {
    pub fn engine(&self) -> &str {
        match self {
            Self::Sql(v) => v.engine.as_str(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// SetVocab
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<datasets::SetVocab> for datasets::DatasetVocabulary {
    fn from(v: datasets::SetVocab) -> Self {
        Self {
            offset_column: v.offset_column,
            operation_type_column: v.operation_type_column,
            system_time_column: v.system_time_column,
            event_time_column: v.event_time_column,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// ReadStep
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl sources::ReadStep {
    pub fn ddl_schema(&self) -> Option<&Vec<String>> {
        match self {
            Self::Csv(v) => v.ddl_schema.as_ref(),
            Self::Json(v) => v.ddl_schema.as_ref(),
            Self::NdJson(v) => v.ddl_schema.as_ref(),
            Self::GeoJson(v) => v.ddl_schema.as_ref(),
            Self::NdGeoJson(v) => v.ddl_schema.as_ref(),
            Self::EsriShapefile(v) => v.ddl_schema.as_ref(),
            Self::Parquet(v) => v.ddl_schema.as_ref(),
        }
    }

    pub fn schema(&self) -> Option<&data::DataSchema> {
        match self {
            Self::Csv(v) => v.schema.as_ref(),
            Self::Json(v) => v.schema.as_ref(),
            Self::NdJson(v) => v.schema.as_ref(),
            Self::GeoJson(v) => v.schema.as_ref(),
            Self::NdGeoJson(v) => v.schema.as_ref(),
            Self::EsriShapefile(v) => v.schema.as_ref(),
            Self::Parquet(v) => v.schema.as_ref(),
        }
    }

    pub fn set_schema(&mut self, schema: data::DataSchema) {
        match self {
            Self::Csv(v) => {
                v.ddl_schema = None;
                v.schema = Some(schema);
            }
            Self::Json(v) => {
                v.ddl_schema = None;
                v.schema = Some(schema);
            }
            Self::NdJson(v) => {
                v.ddl_schema = None;
                v.schema = Some(schema);
            }
            Self::GeoJson(v) => {
                v.ddl_schema = None;
                v.schema = Some(schema);
            }
            Self::NdGeoJson(v) => {
                v.ddl_schema = None;
                v.schema = Some(schema);
            }
            Self::EsriShapefile(v) => {
                v.ddl_schema = None;
                v.schema = Some(schema);
            }
            Self::Parquet(v) => {
                v.ddl_schema = None;
                v.schema = Some(schema);
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// DatasetVocabulary
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::DatasetVocabulary {
    pub fn set_defaults(&mut self) -> &mut Self {
        self.offset_column
            .get_or_insert_with(|| Self::default_offset_column().into());
        self.operation_type_column
            .get_or_insert_with(|| Self::default_operation_type_column().into());
        self.system_time_column
            .get_or_insert_with(|| Self::default_system_time_column().into());
        self.event_time_column
            .get_or_insert_with(|| Self::default_event_time_column().into());
        self
    }

    pub fn with_defaults(mut self) -> Self {
        self.set_defaults();
        self
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// MergeStrategy
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl sources::MergeStrategy {
    pub fn primary_key(self) -> Option<Vec<String>> {
        match self {
            Self::Append(_a) => None,
            Self::Ledger(l) => Some(l.primary_key),
            Self::Snapshot(s) => Some(s.primary_key),
            Self::ChangelogStream(c) => Some(c.primary_key),
            Self::UpsertStream(u) => Some(u.primary_key),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// RawQueryResponse
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl Display for engines::RawQueryResponseInvalidQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl Display for engines::RawQueryResponseInternalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)?;
        if let Some(bt) = &self.backtrace {
            write!(f, "\n\n--- Engine Backtrace ---\n{bt}")?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// TransformResponse
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl Display for engines::TransformResponseInvalidQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl Display for engines::TransformResponseInternalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)?;
        if let Some(bt) = &self.backtrace {
            write!(f, "\n\n--- Engine Backtrace ---\n{bt}")?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// DataSlice
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::DataSlice {
    pub fn num_records(&self) -> u64 {
        self.offset_interval.end - self.offset_interval.start + 1
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// SetDataSchema
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Normalized representation of [`SetDataSchema`] that uses new schema format
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SetDataSchemaV2 {
    /// Defines the logical schema of the data files that follow this event.
    /// Will become a required field after migration.
    pub schema: data::DataSchema,
}

impl datasets::SetDataSchema {
    pub fn new(schema: data::DataSchema) -> Self {
        Self {
            raw_arrow_schema: None,
            schema: Some(schema),
        }
    }

    // Convert legacy schema into new schema
    #[cfg(feature = "arrow")]
    pub fn upgrade(self) -> SetDataSchemaV2 {
        if let Some(schema) = self.schema {
            SetDataSchemaV2 { schema }
        } else {
            let arrow_schema = self
                .schema_as_arrow(&data::ToArrowSettings::default())
                .unwrap();

            // SAFETY: Old version of the event was writing schemas after execution of our
            // engines which produce the subset of types that we know for certain are
            // compatible with ODF schema, so unwrapping is safe.
            let schema = data::DataSchema::new_from_arrow(&arrow_schema).unwrap();

            // NOTE: Previously Arrow schema was written as it appeared in the output
            // DataFrame. This included View type encodings. ODF schema makes a decision to
            // only store logical types, thus we strip all possible encodings.
            let schema = schema.strip_encoding();

            SetDataSchemaV2 { schema }
        }
    }

    #[cfg(feature = "arrow")]
    #[deprecated(
        note = "Legacy format is being phased out. All new events of this type must be written \
                with ODF schema. Arrow schema remains for compatibility with existing datasets, \
                but will be dropped in the upcoming versions when all datasets migrate to ODF \
                schema."
    )]
    pub fn new_legacy_raw_arrow(schema: &arrow::datatypes::Schema) -> Self {
        let mut encoder = arrow::ipc::convert::IpcSchemaEncoder::new();
        let (mut buf, head) = encoder.schema_to_fb(schema).collapse();
        buf.drain(0..head);
        Self {
            raw_arrow_schema: Some(buf),
            schema: None,
        }
    }

    #[cfg(feature = "arrow")]
    pub fn schema_as_arrow(
        &self,
        settings: &data::ToArrowSettings,
    ) -> Result<arrow::datatypes::Schema, SchemaAsArrowError> {
        if let Some(raw_arrow_schema) = &self.raw_arrow_schema {
            assert!(self.schema.is_none());

            let schema_proxy =
                flatbuffers::root::<arrow::ipc::r#gen::Schema::Schema>(raw_arrow_schema)
                    .map_err(crate::serde::Error::serde)?;
            let schema = arrow::ipc::convert::fb_to_schema(schema_proxy);
            Ok(schema)
        } else if let Some(schema) = &self.schema {
            Ok(schema.to_arrow(settings)?)
        } else {
            unreachable!("Neither raw or structured schema found")
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub enum SchemaAsArrowError {
    Serde(#[from] crate::serde::Error),
    Unsupported(#[from] crate::data::UnsupportedSchema),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// SourceState
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl sources::SourceState {
    pub const DEFAULT_SOURCE_NAME: &'static str = "default";
    pub const KIND_ETAG: &'static str = "odf/etag";
    pub const KIND_LAST_MODIFIED: &'static str = "odf/last-modified";
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// MetadataEventTypeFlags
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl datasets::MetadataEventTypeFlags {
    pub const DATA_BLOCK: Self =
        Self::from_bits_retain(Self::ADD_DATA.bits() | Self::EXECUTE_TRANSFORM.bits());

    pub const KEY_BLOCK: Self =
        Self::from_bits_retain(Self::all().difference(Self::DATA_BLOCK).bits());

    pub fn has_data_flags(&self) -> bool {
        !(*self & Self::DATA_BLOCK).is_empty()
    }

    pub fn has_key_block_flags(&self) -> bool {
        !(*self & Self::KEY_BLOCK).is_empty()
    }

    /// Event types whose flags are set
    pub fn event_types(self) -> impl Iterator<Item = MetadataEventType> {
        use strum::IntoEnumIterator;

        MetadataEventType::iter().filter(move |event_type| self.contains((*event_type).into()))
    }
}

impl From<crate::datasets::MetadataEventType> for datasets::MetadataEventTypeFlags {
    fn from(value: crate::datasets::MetadataEventType) -> Self {
        match value {
            MetadataEventType::AddData => Self::ADD_DATA,
            MetadataEventType::ExecuteTransform => Self::EXECUTE_TRANSFORM,
            MetadataEventType::Seed => Self::SEED,
            MetadataEventType::SetPollingSource => Self::SET_POLLING_SOURCE,
            MetadataEventType::SetVocab => Self::SET_VOCAB,
            MetadataEventType::SetAttachments => Self::SET_ATTACHMENTS,
            MetadataEventType::SetInfo => Self::SET_INFO,
            MetadataEventType::SetLicense => Self::SET_LICENSE,
            MetadataEventType::SetDataSchema => Self::SET_DATA_SCHEMA,
            MetadataEventType::SetTransform => Self::SET_TRANSFORM,
            MetadataEventType::AddPushSource => Self::ADD_PUSH_SOURCE,
            MetadataEventType::DisablePushSource => Self::DISABLE_PUSH_SOURCE,
            MetadataEventType::DisablePollingSource => Self::DISABLE_POLLING_SOURCE,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// SecretSetSpec
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<config::SecretSetSpec> for config::SecretSetSpecInput {
    fn from(v: config::SecretSetSpec) -> Self {
        let config::SecretSetSpec { secrets } = v;
        Self { secrets }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

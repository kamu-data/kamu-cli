// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use database_common::PaginationOpts;
use kamu_resources_facade::ResourceSearchTargets;

use crate::prelude::*;
use crate::scalars::{AccountDid, AccountName, ResourcePhase, TypeName, UInt64};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Type aliases for cleaner From implementations

type BatchGetResourcesResponse = kamu_resources_facade::BatchResourceResponse<
    kamu_resources::Resource,
    kamu_resources_facade::ResourceLookupProblem,
>;

type BatchGetResourceHandlesResponse = kamu_resources_facade::BatchResourceResponse<
    kamu_resources::ResourceHandle,
    kamu_resources_facade::ResourceLookupProblem,
>;

type BatchRenderResourceManifestsResponse = kamu_resources_facade::BatchResourceResponse<
    kamu_resources_facade::RenderResourceManifestResult,
    kamu_resources_facade::ResourceLookupProblem,
>;

type BatchGetResourceProblem =
    kamu_resources_facade::BatchResourceProblem<kamu_resources_facade::ResourceLookupProblem>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Identifies a resource type by selector, alias, ODF type name or schema URI
#[derive(InputObject, Debug, Clone)]
pub struct ResourceTypeSelectorInput {
    /// Canonical selector (`variablesets`), alias (`vs`), ODF type name
    /// (`VariableSet`), or full schema URI
    pub selector: ResourceTypeSelectorRaw<'static>,
}

impl ResourceTypeSelectorInput {
    /// Reinterprets the authored selector as an ODF type reference.
    ///
    /// Lossless in practice: descriptors resolve canonical selectors, aliases,
    /// ODF type names, and schema URIs alike, and `TypeRef::from_str` routes
    /// `https:`-prefixed input to `Uri` and everything else to `Name`. Both
    /// arms are matched by the same descriptor lookup.
    pub fn into_type_ref(self) -> kamu_resources::TypeRef {
        let selector: kamu_resources::ResourceTypeSelectorRaw = self.selector.into();
        selector
            .as_str()
            .parse()
            .unwrap_or_else(|_| kamu_resources::TypeName::new_unchecked(selector.as_str()).into())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// One authored `key = value` label predicate.
#[derive(InputObject, Debug, Clone)]
pub struct ResourceLabelFilterEntryInput {
    /// Label key to match
    pub key: String,
    /// Required label value, must be a string
    pub value: serde_json::Value,
}

/// Selects resources by label predicates.
/// A list preserves duplicate keys for validation.
#[derive(InputObject, Debug, Clone)]
pub struct ResourceLabelFilterInput {
    /// Predicates that must all hold, each key at most once
    pub entries: Vec<ResourceLabelFilterEntryInput>,
}

impl ResourceLabelFilterInput {
    /// Rejects duplicate keys before entries collapse into a map.
    pub fn into_facade_filter(self) -> Result<kamu_resources::ResourceLabelFilterInput, GqlError> {
        let mut entries = std::collections::BTreeMap::new();

        for entry in self.entries {
            if entries.contains_key(&entry.key) {
                return Err(GqlError::gql(format!(
                    "label filter key '{}' is specified more than once",
                    entry.key
                )));
            }
            entries.insert(entry.key, entry.value);
        }

        Ok(kamu_resources::ResourceLabelFilterInput { entries })
    }
}

/// Reference to an account, mirroring the ODF `auth/v1alpha1/ResourceOwnerRef`.
///
/// Resolves by `did` if given, else by `name`; any other field present is then
/// checked for agreement, so a mismatch is reported rather than ignored.
#[derive(InputObject, Debug, Clone, Default)]
pub struct ResourceOwnerRefInput {
    /// Schema URI identifying the type
    pub r#type: Option<TypeRef<'static>>,
    /// Resource ID of the account, only checked for agreement
    pub id: Option<ResourceID<'static>>,
    /// Account DID, used for lookup when given
    pub did: Option<AccountDid<'static>>,
    /// Account name, used for lookup when `did` is absent
    pub name: Option<AccountName<'static>>,
}

impl ResourceOwnerRefInput {
    pub fn into_manifest_account(self) -> kamu_resources::ResourceOwnerRef {
        kamu_resources::ResourceOwnerRef {
            r#type: self.r#type.map(Into::into),
            id: self.id.map(Into::into),
            did: self.did.map(Into::into),
            name: self.name.map(Into::into),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Options controlling how a resource's spec is rendered. A struct rather than
/// a bare `revealed: bool` argument, so future spec-view options can be added
/// here without growing the resolver's argument list.
#[derive(InputObject, Debug, Clone, Copy, Default)]
pub struct SpecViewOptsInput {
    /// Show actual (decrypted) secret values instead of ciphertext
    /// placeholders.
    #[graphql(default)]
    pub revealed: bool,
}

impl SpecViewOptsInput {
    pub fn into_spec_view_opts(self) -> kamu_resources_facade::SpecViewOpts {
        kamu_resources_facade::SpecViewOpts {
            revealed: self.revealed,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Converts a batch of authored refs, validating each.
///
/// Every ref carries its own type and account, so one call may span both.
pub(crate) fn into_resource_refs(
    resource_refs: Vec<ResourceRefInput>,
) -> Result<Vec<kamu_resources::ResourceRef>, GqlError> {
    resource_refs.into_iter().map(TryInto::try_into).collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Matches zero or many resources, mirroring the ODF `ResourceSelector`.
///
/// Several selectors in one call act as a logical OR, which is what lets a
/// single call span resource types. Every field is optional: a selector with no
/// `type` spans every type, and one narrowing by nothing matches all of them.
#[derive(InputObject, Debug, Clone)]
pub struct ResourceSelectorInput {
    /// The account this selector spans. Defaults to the calling subject's own
    /// when unset, so one call can span several accounts — subject to the
    /// caller being authorized for each; any denial fails the whole call.
    ///
    /// ODF specifies this field for selectors embedded in a manifest (RFC-018
    /// § Selectors), which have no call to inherit an account from; using it as
    /// a per-selector override within a query extends beyond that.
    pub account: Option<ResourceOwnerRefInput>,
    /// Canonical selector (`variablesets`), alias (`vs`), ODF type name
    /// (`VariableSet`), or full schema URI. `null` spans every type.
    pub r#type: Option<ResourceTypeSelectorInput>,
    /// Matches only the resource with this ID
    pub id: Option<ResourceID<'static>>,
    /// Name pattern in SQL `LIKE` format, per the ODF schema. Only `%` acts as
    /// a wildcard — `_` is escaped to a literal underscore. A pattern with no
    /// `%` matches that name exactly.
    pub name: Option<String>,
    /// Labels this selector requires, all of which must be present. Applies to
    /// this selector alone, so one call may filter differently per type.
    /// Values must be strings — only string-valued labels are indexed.
    pub labels: Option<ResourceLabelFilterInput>,
}

impl TryFrom<ResourceSelectorInput> for kamu_resources::ResourceSelector {
    type Error = GqlError;

    fn try_from(value: ResourceSelectorInput) -> Result<Self, GqlError> {
        let selector = Self {
            account: value
                .account
                .map(ResourceOwnerRefInput::into_manifest_account),
            r#type: value.r#type.map(ResourceTypeSelectorInput::into_type_ref),
            id: value.id.map(Into::into),
            // Reserved in ODF for when datasets and accounts become resources;
            // the facade rejects a populated `did`, so it is not accepted here.
            did: None,
            name: value.name,
            labels: value
                .labels
                .map(ResourceLabelFilterInput::into_facade_filter)
                .transpose()?,
        };

        kamu_resources_facade::validate_selector(&selector)
            .map_err(|e| GqlError::gql(e.to_string()))?;

        Ok(selector)
    }
}

pub(crate) fn into_resource_selectors(
    selectors: Vec<ResourceSelectorInput>,
) -> Result<Vec<kamu_resources::ResourceSelector>, GqlError> {
    selectors.into_iter().map(TryInto::try_into).collect()
}

/// The all-types, unnarrowed selector — what a listing means with no selectors
/// given.
pub(crate) fn any_resource_selector() -> kamu_resources::ResourceSelector {
    kamu_resources::ResourceSelector::default()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Selects resources to search, for both `search` and `searchHandles` — only
/// the response shape differs.
///
/// Accounts and labels live on the selectors: there is no call-level `account`
/// or `labelFilter`. A uniform filter is the special case where every selector
/// carries the same one, and selectors being OR'd makes that exactly
/// equivalent.
#[derive(InputObject, Debug, Clone)]
pub struct SearchResourcesInput {
    /// Several selectors act as a logical OR, while the fields within one are a
    /// conjunction. Omitted spans every type; an empty list matches nothing — a
    /// narrowing to zero, not a widening to everything.
    pub selectors: Option<Vec<ResourceSelectorInput>>,
    /// Matches only the resources this one owns. By ID the owner may be in any
    /// state, even purged; by name it must be live.
    pub owner: Option<ResourceRefInput>,
    /// Matches only the resources that work on one of these datasets, such as
    /// their tasks. Selectors naming no account then search the accounts of the
    /// datasets' owners. Reading the datasets is enough to list their tasks
    /// there. A pattern matches existing datasets the caller may read, of the
    /// caller's own account unless it names another. An empty list matches
    /// nothing. An ID of a dataset the caller cannot read, such as a deleted
    /// one, is searched for in the caller's own account only: together with
    /// datasets of other accounts it fails the search, so search for it
    /// separately
    pub targets: Option<Vec<DatasetRefPattern<'static>>>,
    /// Which resources to match
    #[graphql(default)]
    pub visibility: ResourceVisibility,
}

impl SearchResourcesInput {
    /// `targets` are the looked up [`Self::targets`]
    pub fn into_facade_request(
        self,
        targets: Option<ResourceSearchTargets>,
        pagination: PaginationOpts,
        with_total_count: bool,
    ) -> Result<kamu_resources_facade::SearchResourcesRequest, GqlError> {
        Ok(kamu_resources_facade::SearchResourcesRequest {
            selectors: match self.selectors {
                Some(selectors) => into_resource_selectors(selectors)?,
                None => vec![any_resource_selector()],
            },
            owner: self.owner.map(TryInto::try_into).transpose()?,
            targets,
            visibility: self.visibility.into(),
            pagination,
            with_total_count,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Which resources a query returns, by the state of their deletion
#[derive(Enum, Debug, Copy, Clone, Default, Eq, PartialEq)]
#[graphql(remote = "kamu_resources::ResourceVisibility")]
pub enum ResourceVisibility {
    /// Resources whose deletion was not requested
    Active,
    /// Also resources whose deletion is in progress. A reference by name finds
    /// them only when no live resource holds the name
    #[default]
    IncludeDeleting,
    /// Resources in any state. Listings return the live ones first, then the
    /// others, newest deletion first
    IncludeDeleted,
    /// Only resources whose deletion is in progress or completed, newest
    /// deletion first in listings
    DeletedOnly,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reference to one resource, mirroring the ODF `ResourceRef`. A name matches
/// the live resource holding it; unless `visibility` is `ACTIVE`, it may also
/// match resources that gave it up on their deletion, and so resolve to
/// several.
///
/// A resource is addressed either by `id`, or by `type` **and** `name` — ODF's
/// uniqueness key is `(account, type, name)`, and resources of different types
/// may share a name under one account, so a name alone does not identify
/// anything (RFC-018 § References).
///
/// Not a `oneOf`: ODF allows `id` and `name` together as a consistency
/// assertion, so both are accepted. Validation happens at conversion rather
/// than in the schema, which cannot express "at least one of".
///
/// To match resources *without* knowing their type, use a selector
/// (`bySelectors`): selectors ask which resources match and may span every
/// type, while a ref names one resource.
#[derive(InputObject, Debug, Clone)]
pub struct ResourceRefInput {
    /// Account owning the resource, defaults to the calling account
    pub account: Option<ResourceOwnerRefInput>,
    /// Canonical selector (`variablesets`), alias (`vs`), ODF type name
    /// (`VariableSet`), or full schema URI — all resolve to the same type.
    ///
    /// Required when addressing by `name`, since a name is unique only within
    /// one type. May be omitted only when `id` is given, which identifies a
    /// resource on its own.
    pub r#type: Option<ResourceTypeSelectorInput>,
    /// Unique identifier of the resource
    pub id: Option<ResourceID<'static>>,
    /// Exact name. Never a pattern; use a selector for pattern matching.
    pub name: Option<ResourceName<'static>>,
}

impl TryFrom<ResourceRefInput> for kamu_resources::ResourceRef {
    type Error = GqlError;

    fn try_from(value: ResourceRefInput) -> Result<Self, GqlError> {
        let resource_ref = Self {
            account: value
                .account
                .map(ResourceOwnerRefInput::into_manifest_account),
            r#type: value.r#type.map(ResourceTypeSelectorInput::into_type_ref),
            id: value.id.map(Into::into),
            // Reserved in ODF for when datasets and accounts become resources;
            // the facade rejects a populated `did`, so it is not accepted here.
            did: None,
            name: value.name.map(Into::into),
        };

        kamu_resources_facade::validate_ref(&resource_ref)
            .map_err(|e| GqlError::gql(e.to_string()))?;

        Ok(resource_ref)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Registered resource type with its selectors and list columns
#[derive(SimpleObject, Debug, Clone, PartialEq, Eq)]
pub struct ResourceTypeDescriptor {
    /// Main selector name of the type, e.g. `variablesets`
    pub canonical_selector: ResourceSelectorName<'static>,
    /// Short alternative selector names, e.g. `vs`
    pub selector_aliases: Vec<ResourceSelectorName<'static>>,
    /// Schema URI identifying the type
    pub schema: TypeUri<'static>,
    /// Type-specific columns to show when listing resources
    pub list_columns: Vec<ResourceListColumnDescriptor>,
}

impl From<kamu_resources::ResourceTypeDescriptor> for ResourceTypeDescriptor {
    fn from(value: kamu_resources::ResourceTypeDescriptor) -> Self {
        Self {
            canonical_selector: value.canonical_selector.into(),
            selector_aliases: value.selector_aliases.into_iter().map(Into::into).collect(),
            schema: value.schema.into(),
            list_columns: value.list_columns.into_iter().map(Into::into).collect(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A resource type was addressed by its canonical schema URI, but no descriptor
/// is registered for it. This is reachable *only* on the apply-manifest path,
/// where the `$schema` URI comes straight from the user's manifest; selector
/// lookups surface [`ResourceUnsupportedSelectorProblem`] instead, so this
/// field never carries a short selector masquerading as a URI.
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceUnsupportedDescriptorProblem {
    /// Schema URI that matched no registered type
    pub schema: TypeUri<'static>,
    /// Human-readable description of the problem
    pub message: String,
}

/// A resource type was addressed by a short selector (main name or alias, e.g.
/// `vs`), but no descriptor matches it. The `selector` is the raw user-supplied
/// string — never a schema URI (the public API selects resource types by
/// selector).
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceUnsupportedSelectorProblem {
    /// Selector as supplied by the caller
    pub selector: ResourceTypeSelectorRaw<'static>,
    /// Human-readable description of the problem
    pub message: String,
}

/// Maps an [`UnsupportedResourceDescriptorError`] (apply/URI path) to the
/// apply-path problem.
pub(crate) fn map_unsupported_descriptor_problem(
    err: kamu_resources::UnsupportedResourceDescriptorError,
) -> ResourceUnsupportedDescriptorProblem {
    use kamu_resources::UnsupportedResourceDescriptorError as E;

    let message = err.to_string();
    match err {
        E::NotFound { schema } => ResourceUnsupportedDescriptorProblem {
            schema: schema.into(),
            message,
        },
    }
}

/// Maps an [`UnsupportedResourceSelectorError`] (selector path) to the
/// selector-path problem.
pub(crate) fn map_unsupported_selector_problem(
    err: kamu_resources::UnsupportedResourceSelectorError,
) -> ResourceUnsupportedSelectorProblem {
    use kamu_resources::UnsupportedResourceSelectorError as E;

    let message = err.to_string();
    match err {
        E::NotFound {
            raw_selector: selector,
        } => ResourceUnsupportedSelectorProblem {
            selector: selector.into(),
            message,
        },
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The account selector supplied for this operation could not be resolved to a
/// concrete account (empty selector, unknown id/name, or a selector whose
/// fields disagree with each other). This is an input-validation problem, not
/// an authorization outcome — a caller denied access to another account's
/// resources gets a top-level GraphQL error, never this type.
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceAccountResolutionProblem {
    /// Reason the account could not be resolved
    pub code: ResourceAccountResolutionProblemCode,
    /// Human-readable description of the problem
    pub message: String,
}

impl From<kamu_resources_facade::ResourceAccountResolutionError>
    for ResourceAccountResolutionProblem
{
    fn from(value: kamu_resources_facade::ResourceAccountResolutionError) -> Self {
        use kamu_resources_facade::ResourceAccountResolutionProblemCode as C;

        let code = match value.code {
            C::EmptySelector => ResourceAccountResolutionProblemCode::EmptySelector,
            C::AccountNotFoundById => ResourceAccountResolutionProblemCode::AccountNotFoundById,
            C::AccountNotFoundByName => ResourceAccountResolutionProblemCode::AccountNotFoundByName,
            C::SelectorMismatch => ResourceAccountResolutionProblemCode::SelectorMismatch,
        };

        Self {
            code,
            message: value.message,
        }
    }
}

/// Reason an account reference could not be resolved
#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceAccountResolutionProblemCode {
    /// The reference has neither a DID nor a name to look up by
    EmptySelector,
    /// No account exists with the given DID
    AccountNotFoundById,
    /// No account exists with the given name
    AccountNotFoundByName,
    /// The resolved account does not match the other given fields
    SelectorMismatch,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// No resource exists with the referenced ID
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceIDNotFoundProblem {
    /// ID that was not found
    pub id: ResourceID<'static>,
    /// Human-readable description of the problem
    pub message: String,
}

/// No resource of the referenced type has the referenced name
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceNameNotFoundProblem {
    /// Resource type that was searched
    pub type_name: TypeName<'static>,
    /// Name that was not found
    pub name: ResourceName<'static>,
    /// Human-readable description of the problem
    pub message: String,
}

/// The resource with the referenced ID is of a different type than requested
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceSchemaMismatchProblem {
    /// ID of the resource found
    pub id: ResourceID<'static>,
    /// Schema URI of the requested type
    pub expected_schema: TypeUri<'static>,
    /// Schema URI of the resource's actual type
    pub actual_schema: TypeUri<'static>,
    /// Human-readable description of the problem
    pub message: String,
}

/// A reference supplied both an `id` and a `name` that name different
/// resources. The pair is a consistency assertion, so the mismatch fails the
/// entry rather than letting the `id` silently win.
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceNameMismatchProblem {
    /// ID given in the reference
    pub id: ResourceID<'static>,
    /// Name given in the reference
    pub expected_name: ResourceName<'static>,
    /// Actual name of the resource with that ID
    pub actual_name: ResourceName<'static>,
    /// Human-readable description of the problem
    pub message: String,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A reference that named neither an id nor a name.
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceEmptyRefProblem {
    /// Human-readable description of the problem
    pub message: String,
}

/// A reference addressing by `name` without a `type`. A name is unique only
/// within one type, so the reference identifies nothing as posed.
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceUntypedNameProblem {
    /// Human-readable description of the problem
    pub message: String,
}

/// A reveal of the spec was requested, but the resource is deleted
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceDeletedNotRevealedProblem {
    /// ID of the deleted resource
    pub id: ResourceID<'static>,
    /// Human-readable description of the problem
    pub message: String,
}

/// The caller may see the resource, but not run the operation on it
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceAccessDeniedProblem {
    /// Human-readable description of the problem
    pub message: String,
}

impl From<odf::AccessError> for ResourceAccessDeniedProblem {
    /// The message is the detail the denial carries, when it has one
    fn from(err: odf::AccessError) -> Self {
        let detail = match &err {
            odf::AccessError::ReadOnly(detail) => detail.as_ref(),
            odf::AccessError::Unauthenticated(detail) | odf::AccessError::Unauthorized(detail) => {
                Some(detail)
            }
        };

        Self {
            message: detail.map_or_else(|| err.to_string(), ToString::to_string),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reason a resource reference could not be resolved
#[derive(Union, Debug, Clone)]
pub enum ResourceLookupProblem {
    UidNotFound(ResourceIDNotFoundProblem),
    NameNotFound(ResourceNameNotFoundProblem),
    SchemaMismatch(ResourceSchemaMismatchProblem),
    NameMismatch(ResourceNameMismatchProblem),
    EmptyRef(ResourceEmptyRefProblem),
    UntypedName(ResourceUntypedNameProblem),
    DeletedNotRevealed(ResourceDeletedNotRevealedProblem),
    AccessDenied(ResourceAccessDeniedProblem),
}

impl From<kamu_resources_facade::ResourceLookupProblem> for ResourceLookupProblem {
    fn from(value: kamu_resources_facade::ResourceLookupProblem) -> Self {
        use kamu_resources_facade::ResourceLookupProblem as P;
        match value {
            P::IDNotFound(e) => Self::UidNotFound(ResourceIDNotFoundProblem {
                id: e.0.into(),
                message: e.to_string(),
            }),
            P::NameNotFound(e) => Self::NameNotFound(ResourceNameNotFoundProblem {
                type_name: e.type_name.clone().into(),
                name: e.name.clone().into(),
                message: e.to_string(),
            }),
            P::SchemaMismatch(e) => {
                let message = e.to_string();
                Self::SchemaMismatch(ResourceSchemaMismatchProblem {
                    id: e.id.into(),
                    expected_schema: e.expected_schema.into(),
                    actual_schema: e.actual_schema.into(),
                    message,
                })
            }
            P::NameMismatch(e) => {
                let message = e.to_string();
                Self::NameMismatch(ResourceNameMismatchProblem {
                    id: e.id.into(),
                    expected_name: e.expected_name.clone().into(),
                    actual_name: e.actual_name.clone().into(),
                    message,
                })
            }
            P::EmptyRef => Self::EmptyRef(ResourceEmptyRefProblem {
                message: P::EmptyRef.to_string(),
            }),
            P::UntypedName => Self::UntypedName(ResourceUntypedNameProblem {
                message: P::UntypedName.to_string(),
            }),
            P::DeletedNotRevealed(e) => {
                Self::DeletedNotRevealed(ResourceDeletedNotRevealedProblem {
                    id: e.id.into(),
                    message: e.to_string(),
                })
            }
            P::Access(e) => Self::AccessDenied(e.into()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The owner to search by could not be resolved
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceOwnerLookupProblem {
    /// Why the reference to the owner could not be resolved
    pub problem: ResourceLookupProblem,
}

impl From<kamu_resources_facade::ResourceLookupProblem> for ResourceOwnerLookupProblem {
    fn from(value: kamu_resources_facade::ResourceLookupProblem) -> Self {
        Self {
            problem: value.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The caller can read no dataset of the given name to search by
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceTargetLookupProblem {
    /// Reference to the dataset as supplied by the caller
    pub dataset_ref: DatasetRef<'static>,
    /// Human-readable explanation
    pub message: String,
}

impl From<odf::DatasetNotFoundError> for ResourceTargetLookupProblem {
    fn from(value: odf::DatasetNotFoundError) -> Self {
        Self {
            message: value.to_string(),
            dataset_ref: value.dataset_ref.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A selector's `labels` could not be resolved into a matchable filter.
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceInvalidLabelFilterProblem {
    /// Reason the label filter was rejected
    pub code: ResourceLabelFilterProblemCode,
    /// Human-readable description of the problem
    pub message: String,
}

/// Reason a label filter was rejected
#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceLabelFilterProblemCode {
    /// A label key could not be parsed
    InvalidKey,
    /// A label key could not be resolved to a registered extension schema
    /// applicable to the resource type, or its value is invalid for it
    ResourceExtensionSchema,
    /// A label value is not a string
    NonStringValue,
    /// Two different keys resolve to the same canonical label
    DuplicateAfterCanonicalization,
    /// The filter uses an expression that is not supported
    UnsupportedExpression,
}

impl From<kamu_resources_facade::ResourceInvalidLabelFilterError>
    for ResourceInvalidLabelFilterProblem
{
    fn from(value: kamu_resources_facade::ResourceInvalidLabelFilterError) -> Self {
        use kamu_resources_facade::ResourceLabelFilterProblemCode as C;

        let code = match value.code {
            C::InvalidKey => ResourceLabelFilterProblemCode::InvalidKey,
            C::ResourceExtensionSchema => ResourceLabelFilterProblemCode::ResourceExtensionSchema,
            C::NonStringValue => ResourceLabelFilterProblemCode::NonStringValue,
            C::DuplicateAfterCanonicalization => {
                ResourceLabelFilterProblemCode::DuplicateAfterCanonicalization
            }
            C::UnsupportedExpression => ResourceLabelFilterProblemCode::UnsupportedExpression,
        };

        Self {
            code,
            message: value.message,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Text format of a resource manifest
#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
#[graphql(remote = "kamu_resources_facade::ResourceManifestFormat")]
pub enum ResourceManifestFormat {
    /// JSON document
    Json,
    /// YAML document
    Yaml,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resource rendered as a manifest document
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceRenderManifestResult {
    /// Manifest text
    pub manifest: String,
    /// Format the manifest text is in
    pub format: ResourceManifestFormat,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub use crate::scalars::Resource;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Result of looking up resources by reference
#[derive(Union, Debug, Clone)]
pub enum BatchResourcesOutcome {
    Success(BatchResourcesResult),
    UnsupportedSelector(ResourceUnsupportedSelectorProblem),
    AccountResolution(ResourceAccountResolutionProblem),
}

/// Resources found and references that could not be resolved
#[derive(SimpleObject, Debug, Clone)]
pub struct BatchResourcesResult {
    /// Resources found, one per resolved reference; unless `visibility` is
    /// `ACTIVE`, a name may match several, which share its `requestIndex`
    pub resources: Vec<BatchResourceSuccess>,
    /// References that could not be resolved
    pub problems: Vec<BatchResourceProblem>,
}

impl From<BatchGetResourcesResponse> for BatchResourcesResult {
    fn from(value: BatchGetResourcesResponse) -> Self {
        Self {
            resources: value
                .successes
                .into_iter()
                .map(|success| BatchResourceSuccess {
                    request_index: success.request_index,
                    resource: success.item.into(),
                })
                .collect(),
            problems: value.problems.into_iter().map(Into::into).collect(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resource found for one reference of a batch
#[derive(SimpleObject, Debug, Clone)]
pub struct BatchResourceSuccess {
    /// Zero-based position of the reference in the request
    pub request_index: usize,
    /// Resource the reference resolved to
    pub resource: Resource,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Result of rendering manifests for resources looked up by reference
#[derive(Union, Debug, Clone)]
pub enum BatchResourceManifestsOutcome {
    Success(BatchResourceManifestsResult),
    UnsupportedSelector(ResourceUnsupportedSelectorProblem),
    AccountResolution(ResourceAccountResolutionProblem),
}

/// Rendered manifests and references that could not be resolved
#[derive(SimpleObject, Debug, Clone)]
pub struct BatchResourceManifestsResult {
    /// Manifests rendered, one per resolved reference; unless `visibility` is
    /// `ACTIVE`, a name may match several, which share its `requestIndex`
    pub manifests: Vec<BatchResourceManifestSuccess>,
    /// References that could not be resolved
    pub problems: Vec<BatchResourceProblem>,
}

impl From<BatchRenderResourceManifestsResponse> for BatchResourceManifestsResult {
    fn from(value: BatchRenderResourceManifestsResponse) -> Self {
        Self {
            manifests: value
                .successes
                .into_iter()
                .map(|success| BatchResourceManifestSuccess {
                    request_index: success.request_index,
                    manifest: ResourceRenderManifestResult {
                        manifest: success.item.manifest,
                        format: success.item.format.into(),
                    },
                })
                .collect(),
            problems: value.problems.into_iter().map(Into::into).collect(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Manifest rendered for one reference of a batch
#[derive(SimpleObject, Debug, Clone)]
pub struct BatchResourceManifestSuccess {
    /// Zero-based position of the reference in the request
    pub request_index: usize,
    /// Manifest of the resource the reference resolved to
    pub manifest: ResourceRenderManifestResult,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Result of looking up resource handles by reference
#[derive(Union, Debug, Clone)]
pub enum BatchResourceHandlesOutcome {
    Success(BatchResourceHandlesResult),
    UnsupportedSelector(ResourceUnsupportedSelectorProblem),
    AccountResolution(ResourceAccountResolutionProblem),
}

/// Resource handles found and references that could not be resolved
#[derive(SimpleObject, Debug, Clone)]
pub struct BatchResourceHandlesResult {
    /// Handles found, one per resolved reference; unless `visibility` is
    /// `ACTIVE`, a name may match several, which share its `requestIndex`
    pub handles: Vec<BatchResourceHandleSuccess>,
    /// References that could not be resolved
    pub problems: Vec<BatchResourceProblem>,
}

impl From<BatchGetResourceHandlesResponse> for BatchResourceHandlesResult {
    fn from(value: BatchGetResourceHandlesResponse) -> Self {
        Self {
            handles: value
                .successes
                .into_iter()
                .map(|success| BatchResourceHandleSuccess {
                    request_index: success.request_index,
                    handle: success.item.into(),
                })
                .collect(),
            problems: value.problems.into_iter().map(Into::into).collect(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resource handle found for one reference of a batch
#[derive(SimpleObject, Debug, Clone)]
pub struct BatchResourceHandleSuccess {
    /// Zero-based position of the reference in the request
    pub request_index: usize,
    /// Handle of the resource the reference resolved to
    pub handle: ResourceHandle,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reference of a batch that could not be resolved
#[derive(SimpleObject, Debug, Clone)]
pub struct BatchResourceProblem {
    /// Zero-based position of the reference in the request
    pub request_index: usize,
    /// Why the reference could not be resolved
    pub problem: ResourceLookupProblem,
}

impl From<BatchGetResourceProblem> for BatchResourceProblem {
    fn from(value: BatchGetResourceProblem) -> Self {
        Self {
            request_index: value.request_index,
            problem: value.error.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Condensed view of a resource for listings
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceSummary {
    /// Unique and stable identifier of the resource
    pub id: ResourceID<'static>,
    /// Schema URI of the resource type
    pub schema: TypeUri<'static>,
    /// Name of the resource, unique within its type and account
    pub name: ResourceName<'static>,
    /// Description from the resource annotations, null if not set
    pub description: Option<String>,
    /// Revision of the desired state, bumped on each spec or headers change
    pub generation: UInt64,
    /// Time the resource was created
    pub created_at: DateTime<Utc>,
    /// Time the resource was last updated
    pub updated_at: DateTime<Utc>,
    /// Reconciliation status, null if not yet recorded
    pub status: Option<ResourceStatusSummary>,
    /// Values of the type-specific list columns
    pub list_values: Vec<ResourceListColumnValueView>,
}

impl From<kamu_resources::ResourceSummaryView> for ResourceSummary {
    fn from(value: kamu_resources::ResourceSummaryView) -> Self {
        Self {
            id: value.id.into(),
            schema: value.schema.into(),
            name: value.name.clone().into(),
            description: value.description,
            generation: value.generation.into(),
            created_at: value.created_at,
            updated_at: value.updated_at,
            status: value.status.map(Into::into),
            list_values: value.list_values.into_iter().map(Into::into).collect(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Data type of a list column's values
#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
#[graphql(remote = "kamu_resources::ResourceListColumnDataType")]
pub enum ResourceListColumnDataType {
    /// Text value, read from `stringValue`
    String,
    /// Unsigned 64-bit integer, read from `uint64Value`
    UInt64,
    /// Boolean value, read from `boolValue`
    Bool,
    /// Point in time, read from `dateTimeValue`
    DateTime,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// When a list column is shown
#[derive(Enum, Debug, Clone, Copy, PartialEq, Eq)]
#[graphql(remote = "kamu_resources::ResourceListColumnVisibility")]
pub enum ResourceListColumnVisibility {
    /// Shown in every listing
    Default,
    /// Shown only in the wide listing
    WideOnly,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Type-specific column to show when listing resources
#[derive(SimpleObject, Debug, Clone, PartialEq, Eq)]
pub struct ResourceListColumnDescriptor {
    /// Column key, matching `ResourceListColumnValueView.key`
    pub key: String,
    /// Column title to display
    pub header: String,
    /// Data type of the column's values
    pub data_type: ResourceListColumnDataType,
    /// When the column is shown
    pub visibility: ResourceListColumnVisibility,
}

impl From<kamu_resources::ResourceListColumnDescriptor> for ResourceListColumnDescriptor {
    fn from(value: kamu_resources::ResourceListColumnDescriptor) -> Self {
        Self {
            key: value.key,
            header: value.header,
            data_type: value.data_type.into(),
            visibility: value.visibility.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Value of one list column for a resource; exactly one value field is set
#[derive(SimpleObject, Debug, Clone, PartialEq, Eq)]
pub struct ResourceListColumnValueView {
    /// Key of the column this value belongs to
    pub key: String,
    /// Value of a `STRING` column, null otherwise
    pub string_value: Option<String>,
    /// Value of a `U_INT_64` column, null otherwise
    pub uint64_value: Option<UInt64>,
    /// Value of a `BOOL` column, null otherwise
    pub bool_value: Option<bool>,
    /// Value of a `DATE_TIME` column, null otherwise
    pub date_time_value: Option<DateTime<Utc>>,
}

impl From<kamu_resources::ResourceListColumnValueView> for ResourceListColumnValueView {
    fn from(value: kamu_resources::ResourceListColumnValueView) -> Self {
        use kamu_resources::ResourceListColumnValue as V;

        let mut view = Self {
            key: value.key,
            string_value: None,
            uint64_value: None,
            bool_value: None,
            date_time_value: None,
        };
        match value.value {
            V::String(value) => view.string_value = Some(value),
            V::UInt64(value) => view.uint64_value = Some(value.into()),
            V::Bool(value) => view.bool_value = Some(value),
            V::DateTime(value) => view.date_time_value = Some(value),
        }
        view
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Condensed reconciliation status of a resource
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceStatusSummary {
    /// Current reconciliation phase
    pub phase: Option<ResourcePhase>,
    /// Generation last seen by the controller, null if never observed
    pub observed_generation: Option<UInt64>,
    /// Time the controller observed `observedGeneration`
    pub observed_at: Option<DateTime<Utc>>,
    /// Generation last successfully reconciled, null if never reconciled
    pub reconciled_generation: Option<UInt64>,
    /// Time `reconciledGeneration` was reconciled
    pub reconciled_at: Option<DateTime<Utc>>,
}

impl From<kamu_resources::ResourceStatusSummaryView> for ResourceStatusSummary {
    fn from(value: kamu_resources::ResourceStatusSummaryView) -> Self {
        let kamu_resources::ResourceStatusSummaryView {
            phase,
            observed_generation,
            observed_at,
            reconciled_generation,
            reconciled_at,
        } = value;
        Self {
            phase: phase.map(Into::into),
            observed_generation: observed_generation.map(Into::into),
            observed_at,
            reconciled_generation: reconciled_generation.map(Into::into),
            reconciled_at,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resource counts of an account, per type
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourcesSummary {
    /// Counts for each resource type
    pub resource_counts: Vec<ResourceTypeCountSummary>,
}

impl From<kamu_resources::ResourcesSummary> for ResourcesSummary {
    fn from(value: kamu_resources::ResourcesSummary) -> Self {
        Self {
            resource_counts: value.resource_counts.into_iter().map(Into::into).collect(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resource counts for one resource type
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourceTypeCountSummary {
    /// Schema URI of the resource type
    pub schema: TypeUri<'static>,
    /// ODF type name of the resource type, e.g. `VariableSet`
    pub type_name: TypeName<'static>,
    /// Number of resources of this type, including deleted ones that are still
    /// stored
    pub total_count: UInt64,
    /// Number of resources of this type in each phase
    pub phase_counts: ResourcePhaseCounts,
}

impl From<kamu_resources::ResourceTypeCountSummary> for ResourceTypeCountSummary {
    fn from(value: kamu_resources::ResourceTypeCountSummary) -> Self {
        Self {
            schema: value.schema.into(),
            type_name: value.type_name.into(),
            total_count: value.total_count.into(),
            phase_counts: value.phase_counts.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Number of resources in each phase
#[derive(SimpleObject, Debug, Clone)]
pub struct ResourcePhaseCounts {
    /// Resources waiting to be reconciled
    pub pending: UInt64,
    /// Resources being reconciled
    pub reconciling: UInt64,
    /// Resources whose latest generation is reconciled
    pub ready: UInt64,
    /// Resources whose last reconcile failed after an earlier success
    pub degraded: UInt64,
    /// Resources that failed and were never reconciled
    pub failed: UInt64,
    /// Resources whose deletion waits for their controllers to clean up
    pub deleting: UInt64,
    /// Deleted resources that are still stored
    pub deleted: UInt64,
}

impl From<kamu_resources::ResourcePhaseCounts> for ResourcePhaseCounts {
    fn from(value: kamu_resources::ResourcePhaseCounts) -> Self {
        let kamu_resources::ResourcePhaseCounts {
            pending,
            reconciling,
            ready,
            degraded,
            failed,
            deleting,
            deleted,
        } = value;
        Self {
            pending: pending.into(),
            reconciling: reconciling.into(),
            ready: ready.into(),
            degraded: degraded.into(),
            failed: failed.into(),
            deleting: deleting.into(),
            deleted: deleted.into(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

page_based_connection!(ResourceSummary, ResourceConnection, ResourceEdge);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

page_based_connection!(ResourceHandle, ResourceHandleConnection, ResourceHandleEdge);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

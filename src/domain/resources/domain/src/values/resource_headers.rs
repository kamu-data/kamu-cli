// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};

use crate::{ResourceHeadersInput, ResourceID, have_same_owners, owner_handles_from_input};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type ResourceName = odf::metadata::resources::ResourceName;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type ResourceHeaders = odf::metadata::resources::ResourceHeaders;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Placeholder account name used when a resource's owning account can no
/// longer be found (e.g. account deletion raced ahead of the async outbox
/// cleanup of that account's resources). Repos substitute this instead of
/// failing the read, since `resource_id` FK on `account_id` is not
/// cascade-enforced across this bounded-context boundary.
///
/// Postgres/SQLite embed this same literal directly in their
/// `COALESCE(a.account_name, 'deleted-account')` queries. It cannot be
/// spliced in via this constant: `sqlx::query!` inspects its SQL argument as
/// a raw token *before* macro expansion, so neither this `const` nor a
/// `concat!`-based `macro_rules!` twin of it can be substituted in — the
/// macro requires a literal written out in place. Keep both in sync by hand
/// if this value ever changes.
pub const DELETED_ACCOUNT_NAME_SENTINEL: &str = "deleted-account";

pub fn deleted_account_name_sentinel() -> odf::AccountName {
    odf::AccountName::new_unchecked(DELETED_ACCOUNT_NAME_SENTINEL)
}

/// Placeholder account-resource id substituted alongside
/// [`DELETED_ACCOUNT_NAME_SENTINEL`] when a resource's owning account can no
/// longer be found (e.g. deletion racing async cleanup). The nil UUID.
///
/// The SQL backends embed the equivalent nil-UUID literal directly in their
/// `COALESCE(a.resource_id, '00000000-0000-0000-0000-000000000000')` reads
/// (`sqlx::query!` cannot splice a Rust const into its SQL, same caveat as the
/// name sentinel), so keep the two in sync by hand if this ever changes.
pub fn deleted_account_resource_id_sentinel() -> ResourceID {
    ResourceID::new(uuid::Uuid::nil())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// `ResourceHeaders::status_generation` of a new resource. Every status update
/// increments it, including the phase moves of a deletion request and deletion.
pub const INITIAL_STATUS_GENERATION: u64 = 1;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait ResourceHeadersExt {
    fn simple(
        now: DateTime<Utc>,
        id: ResourceID,
        account: odf::ResourceOwnerHandle,
        name: &str,
    ) -> Self;
    fn from_input(now: DateTime<Utc>, id: ResourceID, input: ResourceHeadersInput) -> Self;
    /// Inverse of [`Self::from_input`] for read-modify-write edits. Drops the
    /// server-owned fields and pins `id`, so the apply targets this resource
    /// rather than resolving by name.
    fn into_input(self) -> ResourceHeadersInput;

    /// [`Self::into_input`] for callers that still need their headers after.
    fn to_input(&self) -> ResourceHeadersInput;
    fn is_equivalent_to(&self, input: &ResourceHeadersInput) -> bool;
    fn apply_update(&mut self, now: DateTime<Utc>, input: ResourceHeadersInput);

    /// Replaces the account of the resource and of its owners, which share it
    fn set_account(&mut self, account: odf::ResourceOwnerHandle);

    /// Whether the resource is deleted, not only being deleted
    fn is_deleted(&self) -> bool;
}

impl ResourceHeadersExt for ResourceHeaders {
    fn simple(
        now: DateTime<Utc>,
        id: ResourceID,
        account: odf::ResourceOwnerHandle,
        name: &str,
    ) -> Self {
        Self {
            id,
            account,
            name: ResourceName::new_unchecked(name),
            labels: odf::metadata::resources::ResourceLabels {
                entries: std::collections::BTreeMap::new(),
            },
            annotations: odf::metadata::resources::ResourceAnnotations {
                entries: std::collections::BTreeMap::new(),
            },
            owner_references: None,
            generation: 0,
            status_generation: INITIAL_STATUS_GENERATION,
            created_at: now,
            updated_at: now,
            deletion_requested_at: None,
            deleted_at: None,
        }
    }

    fn from_input(now: DateTime<Utc>, id: ResourceID, input: ResourceHeadersInput) -> Self {
        let account = account_handle_from_input(input.account.as_ref());

        Self {
            id,
            account,
            name: input.name.expect("validated resource headers carry a name"),
            labels: input
                .labels
                .unwrap_or_else(|| odf::metadata::resources::ResourceLabels {
                    entries: std::collections::BTreeMap::new(),
                }),
            annotations: input.annotations.unwrap_or_else(|| {
                odf::metadata::resources::ResourceAnnotations {
                    entries: std::collections::BTreeMap::new(),
                }
            }),
            owner_references: owner_handles_from_input(input.owner_references, &account),
            account,
            generation: 1,
            status_generation: INITIAL_STATUS_GENERATION,
            created_at: now,
            updated_at: now,
            deletion_requested_at: None,
            deleted_at: None,
        }
    }

    fn into_input(self) -> ResourceHeadersInput {
        ResourceHeadersInput {
            id: Some(self.id),
            account: Some(self.account.into()),
            name: Some(self.name),
            labels: Some(self.labels),
            annotations: Some(self.annotations),
            owner_references: self
                .owner_references
                .map(|v| v.into_iter().map(Into::into).collect()),
        }
    }

    fn to_input(&self) -> ResourceHeadersInput {
        self.clone().into_input()
    }

    fn is_equivalent_to(&self, input: &ResourceHeadersInput) -> bool {
        let empty_map = std::collections::BTreeMap::new();
        let input_labels = input.labels.as_ref().map_or(&empty_map, |l| &l.entries);
        let input_annotations = input
            .annotations
            .as_ref()
            .map_or(&empty_map, |a| &a.entries);

        self.account == account_handle_from_input(input.account.as_ref())
            && input.name.as_ref().is_none_or(|name| *name == self.name)
            && self.labels.entries == *input_labels
            && self.annotations.entries == *input_annotations
            && have_same_owners(
                self.owner_references.as_ref(),
                input.owner_references.as_ref(),
            )
    }

    fn apply_update(&mut self, now: DateTime<Utc>, input: ResourceHeadersInput) {
        self.account = account_handle_from_input(input.account.as_ref());
        if let Some(name) = input.name {
            self.name = name;
        }
        self.labels = input
            .labels
            .unwrap_or_else(|| odf::metadata::resources::ResourceLabels {
                entries: std::collections::BTreeMap::new(),
            });
        self.annotations =
            input
                .annotations
                .unwrap_or_else(|| odf::metadata::resources::ResourceAnnotations {
                    entries: std::collections::BTreeMap::new(),
                });
        self.owner_references = owner_handles_from_input(input.owner_references, &self.account);

        self.updated_at = now;
    }

    fn set_account(&mut self, account: odf::ResourceOwnerHandle) {
        for owner in self.owner_references.iter_mut().flatten() {
            owner.account = account.clone();
        }
        self.account = account;
    }

    fn is_deleted(&self) -> bool {
        self.deleted_at.is_some()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Account resolution (id + did + name lookup) happens upstream, as part of
/// the apply process (see `ResourceAccountResolver`), before a
/// [`ResourceHeadersInput`] is ever constructed — every production caller
/// populates `account` with a fully-resolved [`odf::metadata::auth::ResourceOwnerRef`]. Panics if
/// handed a partially-resolved reference, which would indicate a caller
/// bypassed account resolution.
pub(crate) fn account_handle_from_input(
    input: Option<&odf::metadata::auth::ResourceOwnerRef>,
) -> odf::ResourceOwnerHandle {
    match input {
        Some(odf::metadata::auth::ResourceOwnerRef {
            r#type: Some(odf::metadata::resources::TypeRef::Uri(r#type)),
            id: Some(id),
            did: Some(did),
            name: Some(name),
        }) => odf::ResourceOwnerHandle {
            r#type: r#type.clone(),
            id: *id,
            did: did.clone(),
            name: name.clone(),
        },
        other => panic!(
            "ResourceHeadersInput.account must be a fully resolved ResourceOwnerRef (id, did, and \
             name all present) by the time headers are constructed, got: {other:?}"
        ),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

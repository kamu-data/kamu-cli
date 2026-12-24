// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use dill::BuilderExt;
use internal_error::{InternalError, ResultIntoInternal};
use kamu_resources::{
    ResourceCrudDispatcher,
    ResourceDispatcherMeta,
    ResourcePresentationDispatcher,
    ResourceSpecViewDispatcher,
    TypeName,
    TypeUri,
    UnsupportedResourceDescriptorError,
    resource_type_name,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, thiserror::Error)]
pub enum GetResourceCrudDispatcherError {
    #[error(transparent)]
    Unsupported(#[from] UnsupportedResourceDescriptorError),

    #[error(transparent)]
    Internal(#[from] InternalError),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resolves per-resource-type dispatchers on behalf of services, so that they
/// don't have to hold a [`dill::Catalog`] themselves.
///
/// Dispatchers are `Transient` and their dependencies (use cases, query
/// services) are transaction-scoped, so nothing here can be cached: every
/// lookup must construct the dispatcher against the *current* catalog. That
/// catalog is the one this factory was itself resolved from — dill resolves
/// builders against the catalog the resolution started from, so a factory
/// injected into a component built from a transaction-chained catalog carries
/// that chained catalog, and the dispatchers it builds see the transaction.
///
/// This is why the factory is `Transient` and injects the catalog by value:
/// dill only permits by-value catalog injection in a `Transient` scope,
/// precisely because longer-lived scopes would capture a stale catalog.
///
/// **Invariant: never make this reachable from a `Singleton`.** A singleton
/// holding it — directly, or transitively through any injected dependency —
/// would pin the catalog it was first built from and keep serving dispatchers
/// bound to an already-committed transaction. `CatalogBuilder::validate()`
/// catches only the *direct* edge (`Singleton` -> `Transient` scope
/// inversion); it does not check transitive paths, and it cannot see
/// components that resolve implementations dynamically via `builders_for*`
/// (e.g. `TaskAgentImpl`, which enumerates `dyn TaskRunner` against a
/// transaction-less base catalog). If this type ever needs to be reached from
/// a long-lived scope, inject `dill::CatalogWeakRef` and resolve per call
/// instead of capturing a `Catalog`.
pub struct ResourceDispatcherFactory {
    catalog: dill::Catalog,
}

#[dill::component(pub)]
impl ResourceDispatcherFactory {
    pub fn new(catalog: dill::Catalog) -> Self {
        Self { catalog }
    }

    /// Resolves the single dispatcher of kind `TDispatcher` registered for
    /// `schema`, or `None` if there is none. Shared by every dispatcher kind:
    /// they differ only in how a miss is reported, never in how the lookup
    /// runs.
    ///
    /// A duplicate registration is a static wiring bug and is always an
    /// [`InternalError`], regardless of how the caller treats a miss.
    fn try_dispatcher<TDispatcher: ?Sized + 'static>(
        &self,
        schema: &str,
        dispatcher_name: &str,
    ) -> Result<Option<Arc<TDispatcher>>, InternalError> {
        let mut dispatchers = self.catalog.builders_for_with_meta::<TDispatcher, _>(
            |meta: &ResourceDispatcherMeta| meta.schema == schema,
        );

        let Some(builder) = dispatchers.next() else {
            return Ok(None);
        };

        if dispatchers.next().is_some() {
            return Err(InternalError::new(format!(
                "Duplicate {dispatcher_name} registered for schema='{schema}'"
            )));
        }

        builder.get(&self.catalog).int_err().map(Some)
    }

    /// The short names of the types that have a CRUD dispatcher in
    /// `target_catalog`
    pub fn registered_type_names_in(
        target_catalog: &dill::Catalog,
    ) -> Result<Vec<TypeName>, InternalError> {
        target_catalog
            .builders_for::<dyn ResourceCrudDispatcher>()
            .filter_map(|builder| {
                builder
                    .metadata_get_first::<ResourceDispatcherMeta>()
                    .map(|meta| meta.schema)
            })
            .map(|schema| resource_type_name(&TypeUri::new_unchecked(schema)))
            .collect()
    }

    /// Whether things of this type are stored as resources
    pub(crate) fn is_resource_type(&self, schema: &TypeUri) -> bool {
        self.catalog
            .builders_for_with_meta::<dyn ResourceCrudDispatcher, _>(
                |meta: &ResourceDispatcherMeta| meta.schema == schema.as_str(),
            )
            .next()
            .is_some()
    }

    /// Resolves a CRUD dispatcher for a schema that came from unvalidated input
    /// (e.g. the `$schema` of a user-supplied manifest), so an unknown schema
    /// is a user-facing error rather than an internal one.
    pub fn crud_dispatcher(
        &self,
        schema: &str,
    ) -> Result<Arc<dyn ResourceCrudDispatcher>, GetResourceCrudDispatcherError> {
        self.try_crud_dispatcher(schema)?.ok_or_else(|| {
            UnsupportedResourceDescriptorError::NotFound {
                schema: TypeUri::new_unchecked(schema),
            }
            .into()
        })
    }

    /// Resolves a CRUD dispatcher for a schema that is already known to be
    /// valid (e.g. read from a stored snapshot, or resolved from a
    /// registered selector). A missing/duplicate dispatcher is therefore a
    /// data-integrity catastrophe, so every failure — including "not found"
    /// — is surfaced as an [`InternalError`] rather than a user-facing
    /// unsupported-descriptor error.
    pub fn crud_dispatcher_for_trusted_schema(
        &self,
        schema: &str,
    ) -> Result<Arc<dyn ResourceCrudDispatcher>, InternalError> {
        self.try_crud_dispatcher(schema)?.ok_or_else(|| {
            InternalError::new(format!(
                "No CRUD dispatcher registered for trusted schema '{schema}'"
            ))
        })
    }

    fn try_crud_dispatcher(
        &self,
        schema: &str,
    ) -> Result<Option<Arc<dyn ResourceCrudDispatcher>>, InternalError> {
        self.try_dispatcher(schema, "CRUD dispatcher")
    }

    /// Returns the spec view dispatcher for the given resource schema, or
    /// `None` if none is registered. Absence is normal for resource types that
    /// have no sensitive fields.
    pub fn spec_view_dispatcher(
        &self,
        schema: &TypeUri,
    ) -> Result<Option<Arc<dyn ResourceSpecViewDispatcher>>, InternalError> {
        self.try_dispatcher(schema.as_str(), "resource spec view dispatcher")
    }

    /// Constructs every registered presentation dispatcher.
    ///
    /// Callers typically index the result by
    /// [`ResourcePresentationDispatcher::schema`]; this is deliberately not
    /// done here so that a caller spanning several resource types pays for
    /// the construction only once.
    pub fn presentation_dispatchers(
        &self,
    ) -> Result<Vec<Arc<dyn ResourcePresentationDispatcher>>, InternalError> {
        self.catalog
            .builders_for::<dyn ResourcePresentationDispatcher>()
            .map(|builder| builder.get(&self.catalog).int_err())
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

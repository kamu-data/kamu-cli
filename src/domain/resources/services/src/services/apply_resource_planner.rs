// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::mem;

use chrono::{DateTime, Utc};
use event_sourcing::ConcurrentModificationError;
use internal_error::ResultIntoInternal;
use kamu_resources::{
    ResourceVisibility,
    ResourceWarning,
    resource_replaces_resource_being_deleted_warning,
    resource_type_name,
};
use serde::Serialize;
use time_source::SystemTimeSource;

use crate::domain::{
    ApplyResourceAction,
    ApplyResourceLifecycleErrorHandling,
    ApplyResourceParams,
    ApplyResourcePlan,
    ApplyResourcePlanningDecision,
    ApplyResourcePrecondition,
    ApplyResourceRejection,
    ApplyResourceUseCaseError,
    DeclarativeResource,
    EventSourcedResource,
    GenericResourceQueryService,
    IntoApplyResourceRejection,
    InvariantViolationOf,
    ManagedResource,
    ResourceEventStore,
    ResourceHandle,
    ResourceHeadersInput,
    ResourceHeadersInputExt,
    ResourceHeadersValidationError,
    ResourceID,
    ResourceIDNotFoundError,
    ResourceLinterSpec,
    ResourceLoadError,
    ResourceName,
    ResourceRef,
    ResourceSchemaProvider,
    ResourceSpecFromInput,
    ResourceSpecPreApply,
    ResourceSpecPreApplyContext,
    ResourceSpecPreApplyOutcome,
    ResourceValidateSpec,
    TypedResourceQueryService,
};
use crate::{
    NewOwnerCheck,
    OwnerReferenceResolver,
    ResolveOwnerReferencesError,
    ResourceDispatcherFactory,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ApplyResourcePlanner<'a, R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
{
    generic_resource_query_service: &'a dyn GenericResourceQueryService,
    typed_resource_query_service: &'a dyn TypedResourceQueryService<R>,
    event_store: &'a ResourceEventStore<R::ResourceState>,
    resource_dispatcher_factory: &'a ResourceDispatcherFactory,
    maybe_resource_spec_pre_apply: Option<&'a dyn ResourceSpecPreApply<R>>,
    time_source: &'a dyn SystemTimeSource,
}

impl<'a, R> ApplyResourcePlanner<'a, R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
    R::Spec: Serialize + PartialEq + Clone + ResourceSpecFromInput<R::SpecInput>,
    R::SpecInput: ResourceValidateSpec + ResourceLinterSpec + Clone,
    R::LifecycleError: InvariantViolationOf<<R as DeclarativeResource>::ResourceState>
        + From<ResourceHeadersValidationError>
        + From<<R::SpecInput as ResourceValidateSpec>::ValidationError>
        + IntoApplyResourceRejection,
{
    pub fn new(
        generic_resource_query_service: &'a dyn GenericResourceQueryService,
        typed_resource_query_service: &'a dyn TypedResourceQueryService<R>,
        event_store: &'a ResourceEventStore<R::ResourceState>,
        resource_dispatcher_factory: &'a ResourceDispatcherFactory,
        maybe_resource_spec_pre_apply: Option<&'a dyn ResourceSpecPreApply<R>>,
        time_source: &'a dyn SystemTimeSource,
    ) -> Self {
        Self {
            generic_resource_query_service,
            typed_resource_query_service,
            event_store,
            resource_dispatcher_factory,
            maybe_resource_spec_pre_apply,
            time_source,
        }
    }

    /// Finds the resource the apply addresses, and prepares the spec against
    /// it with the type's [`ResourceSpecPreApply`]. Preparation and planning
    /// must see the same resource, so the one returned is planned against
    pub(crate) async fn find_and_prepare(
        &self,
        params: &ApplyResourceParams<R>,
    ) -> Result<
        Result<(ApplyResourceParams<R>, ExistingResource<R>), ApplyResourceRejection>,
        ApplyResourceUseCaseError<R>,
    > {
        let existing = self.find_existing(params).await?;
        match self.prepare(params, existing.resource()).await? {
            Some(Ok(prepared)) => Ok(Ok((prepared, existing))),
            Some(Err(rejection)) => Ok(Err(rejection)),
            None => Ok(Ok((params.clone(), existing))),
        }
    }

    /// The resource the apply addresses in its account. One addressed by an ID
    /// is looked for there only
    async fn find_existing(
        &self,
        params: &ApplyResourceParams<R>,
    ) -> Result<ExistingResource<R>, ApplyResourceUseCaseError<R>> {
        if let Some(id) = params.id {
            let in_account = self
                .generic_resource_query_service
                .find_resource_handles_by_ids(Some(params.headers.resolved_account_id()), &[id])
                .await?
                .into_iter()
                .any(|row| row.deleted_at.is_none());
            if !in_account {
                return Ok(ExistingResource::Unavailable(
                    ResourceIDNotFoundError(id).into(),
                ));
            }
        }

        match self.find_existing_resource(params).await {
            Ok(Some(resource)) => Ok(ExistingResource::Found(resource)),
            Ok(None) => Ok(ExistingResource::Absent),
            Err(err @ ApplyResourceUseCaseError::ResourceTypeMismatch(_)) => {
                Ok(ExistingResource::Unavailable(err))
            }
            Err(
                err @ (ApplyResourceUseCaseError::InvalidHeaders(_)
                | ApplyResourceUseCaseError::LoadFailed(_)
                | ApplyResourceUseCaseError::ResourceIDNotFound(_)
                | ApplyResourceUseCaseError::ConcurrentModification(_)
                | ApplyResourceUseCaseError::Access(_)
                | ApplyResourceUseCaseError::Internal(_)),
            ) => Err(err),
        }
    }

    /// Runs the type's [`ResourceSpecPreApply`]; `None` without one
    async fn prepare(
        &self,
        params: &ApplyResourceParams<R>,
        maybe_existing: Option<&R>,
    ) -> Result<
        Option<Result<ApplyResourceParams<R>, ApplyResourceRejection>>,
        ApplyResourceUseCaseError<R>,
    > {
        let Some(pre_apply) = self.maybe_resource_spec_pre_apply else {
            return Ok(None);
        };

        let account = params.headers.resolved_account_handle();
        let outcome = pre_apply
            .pre_apply(
                params.spec.clone(),
                ResourceSpecPreApplyContext {
                    principal: &params.provenance.principal,
                    account: &account,
                    maybe_current_spec: maybe_existing.map(R::spec),
                },
            )
            .await
            .map_err(ApplyResourceUseCaseError::Internal)?;

        Ok(Some(match outcome {
            ResourceSpecPreApplyOutcome::Prepared(spec) => Ok(ApplyResourceParams {
                spec,
                ..params.clone()
            }),
            ResourceSpecPreApplyOutcome::Rejected(rejection) => Err(rejection),
        }))
    }

    /// `maybe_existing` is the result of [`Self::find_existing_resource`]
    pub async fn plan(
        &self,
        params: ApplyResourceParams<R>,
        maybe_existing: Option<R>,
    ) -> Result<ApplyResourcePlanningDecision<R>, ApplyResourceUseCaseError<R>> {
        let plan = self
            .plan_with_naming(
                params,
                maybe_existing,
                ApplyResourcePrecondition::None,
                OmittedNameHandling::LeavePending,
                NewOwnerCheck::Read,
            )
            .await?;
        Ok(match plan {
            PlannedApplyResourceDecision::Planned(plan) => {
                ApplyResourcePlanningDecision::Planned(plan.into_public_plan())
            }
            PlannedApplyResourceDecision::Rejected(rejection) => {
                ApplyResourcePlanningDecision::Rejected(rejection)
            }
        })
    }

    /// `maybe_existing` is the result of [`Self::find_existing_resource`]
    pub async fn plan_internal(
        &self,
        params: ApplyResourceParams<R>,
        maybe_existing: Option<R>,
        precondition: ApplyResourcePrecondition,
    ) -> Result<PlannedApplyResourceDecision<R>, ApplyResourceUseCaseError<R>> {
        self.plan_with_naming(
            params,
            maybe_existing,
            precondition,
            OmittedNameHandling::Generate,
            NewOwnerCheck::Touch,
        )
        .await
    }

    /// A plan reads the new owners, since its transaction may commit; an
    /// apply touches them
    async fn plan_with_naming(
        &self,
        params: ApplyResourceParams<R>,
        maybe_existing: Option<R>,
        precondition: ApplyResourcePrecondition,
        omitted_name_handling: OmittedNameHandling,
        new_owner_check: NewOwnerCheck,
    ) -> Result<PlannedApplyResourceDecision<R>, ApplyResourceUseCaseError<R>> {
        let now = self.time_source.now();

        let Some(resource) = maybe_existing else {
            return match precondition {
                ApplyResourcePrecondition::None | ApplyResourcePrecondition::Absent => {
                    match self
                        .resolve_owner_references(params, None, new_owner_check)
                        .await?
                    {
                        OwnerReferencesResolution::Resolved(params) => {
                            self.plan_create_resource(params, now, omitted_name_handling)
                                .await
                        }
                        OwnerReferencesResolution::Rejected(rejection) => {
                            Ok(PlannedApplyResourceDecision::Rejected(rejection))
                        }
                    }
                }
                ApplyResourcePrecondition::Generation(_) => {
                    Err(ApplyResourceUseCaseError::ConcurrentModification(
                        ConcurrentModificationError {},
                    ))
                }
            };
        };

        let precondition_holds = match precondition {
            ApplyResourcePrecondition::None => true,
            ApplyResourcePrecondition::Absent => false,
            ApplyResourcePrecondition::Generation(generation) => {
                resource.headers().generation == generation
            }
        };
        if !precondition_holds {
            return Err(ApplyResourceUseCaseError::ConcurrentModification(
                ConcurrentModificationError {},
            ));
        }

        match self
            .resolve_owner_references(params, Some(&resource), new_owner_check)
            .await?
        {
            OwnerReferencesResolution::Resolved(params) => {
                self.plan_update_resource(resource, params, now)
            }
            OwnerReferencesResolution::Rejected(rejection) => {
                Ok(PlannedApplyResourceDecision::Rejected(rejection))
            }
        }
    }

    async fn resolve_owner_references(
        &self,
        mut params: ApplyResourceParams<R>,
        maybe_existing: Option<&R>,
        new_owner_check: NewOwnerCheck,
    ) -> Result<OwnerReferencesResolution<R>, ApplyResourceUseCaseError<R>> {
        let account = params.headers.resolved_account_handle();
        let current_owners = maybe_existing
            .and_then(|resource| resource.headers().owner_references.as_deref())
            .unwrap_or_default();

        let new_non_resource_owners =
            mem::take(&mut params.non_resource_owners)
                .into_iter()
                .map(|owner| ResourceHandle {
                    account: account.clone(),
                    r#type: owner.r#type,
                    id: owner.id,
                    did: None,
                    name: owner.name,
                });
        // A manifest can't add such an owner, so omitting one doesn't drop it
        let non_resource_owners = current_owners
            .iter()
            .filter(|owner| {
                !self
                    .resource_dispatcher_factory
                    .is_resource_type(&owner.r#type)
            })
            .cloned()
            .chain(new_non_resource_owners)
            .collect::<Vec<_>>();
        let owner_references = params.headers.owner_references.take().unwrap_or_default();

        // Events record an empty list as no list
        if owner_references.is_empty() && non_resource_owners.is_empty() {
            return Ok(OwnerReferencesResolution::Resolved(params));
        }

        let resolver = OwnerReferenceResolver {
            generic_resource_query_service: self.generic_resource_query_service,
            resource_dispatcher_factory: self.resource_dispatcher_factory,
            principal: &params.provenance.principal,
            account: &account,
            owned_id: maybe_existing.map(|resource| *resource.id()),
            current_owners,
            new_owner_check,
        };

        use ResolveOwnerReferencesError as E;
        match resolver.resolve(&owner_references).await {
            Ok(mut owners) => {
                for owner in non_resource_owners {
                    if owners.iter().all(|known| known.id != owner.id) {
                        owners.push(owner);
                    }
                }
                params.headers.owner_references =
                    Some(owners.into_iter().map(ResourceRef::from).collect());
                Ok(OwnerReferencesResolution::Resolved(params))
            }
            Err(E::Rejected(err)) => Ok(OwnerReferencesResolution::Rejected(err.into())),
            Err(E::InvalidHeaders(err)) => Err(err.into()),
            Err(E::Internal(err)) => Err(err.into()),
        }
    }

    fn missing_name_error() -> ResourceHeadersValidationError {
        ResourceHeadersValidationError::MissingName {
            schema: R::type_uri().cheap_clone(),
        }
    }

    /// The resource to update, `None` for one to create. An apply plans
    /// against the one [`Self::find_and_prepare`] returns, so that saving
    /// detects any change made since.
    pub async fn find_existing_resource(
        &self,
        params: &ApplyResourceParams<R>,
    ) -> Result<Option<R>, ApplyResourceUseCaseError<R>> {
        let Some(id) = self
            .resolve_existing_resource_id(params.id, &params.headers)
            .await?
        else {
            return Ok(None);
        };

        self.ensure_resource_id_matches_type(&id).await?;

        let resource = R::load(&id, self.event_store)
            .await
            .map_err(ResourceLoadError)
            .map_err(ApplyResourceUseCaseError::LoadFailed)?;

        Ok(Some(resource))
    }

    /// `None` for a resource to create, which one without an ID and a name
    /// always is
    async fn resolve_existing_resource_id(
        &self,
        id: Option<ResourceID>,
        headers: &ResourceHeadersInput,
    ) -> Result<Option<ResourceID>, ApplyResourceUseCaseError<R>> {
        if id.is_some() {
            return Ok(id);
        }

        let Some(name) = &headers.name else {
            return Ok(None);
        };

        self.generic_resource_query_service
            .find_resource_id_by_name(headers.resolved_account_id(), R::type_uri(), name)
            .await
            .map_err(ApplyResourceUseCaseError::Internal)
    }

    async fn ensure_resource_id_matches_type(
        &self,
        id: &ResourceID,
    ) -> Result<(), ApplyResourceUseCaseError<R>> {
        self.typed_resource_query_service
            .ensure_resource_id_matches_type(id)
            .await
            .map_err(ApplyResourceUseCaseError::from)
    }

    async fn plan_create_resource(
        &self,
        params: ApplyResourceParams<R>,
        now: DateTime<Utc>,
        omitted_name_handling: OmittedNameHandling,
    ) -> Result<PlannedApplyResourceDecision<R>, ApplyResourceUseCaseError<R>> {
        let id = self
            .generic_resource_query_service
            .allocate_id()
            .await
            .map_err(ApplyResourceUseCaseError::Internal)?;

        let mut warnings = params.spec.lint_warnings();

        let (headers, naming) = match params.headers.name.clone() {
            Some(name) => {
                warnings.extend(
                    self.replaced_resources_warnings(&params.headers, &name)
                        .await?,
                );
                (params.headers, ResourceNaming::Given)
            }
            None => Self::name_resource(params.headers, &id, omitted_name_handling)?,
        };

        let resource = match <R as ManagedResource>::try_create(
            now,
            id,
            headers,
            params.spec,
            &params.provenance,
        ) {
            Ok(resource) => resource,
            Err(err) => {
                return Ok(PlannedApplyResourceDecision::Rejected(
                    Self::map_lifecycle_error(err)?,
                ));
            }
        };

        Ok(PlannedApplyResourceDecision::Planned(
            PlannedApplyResource {
                reconciliation_required: resource.needs_reconciliation(),
                resource,
                action: ApplyResourceAction::Create,
                naming,
                executable: true,
                planned_at: now,
                warnings,
                previous_state: None,
            },
        ))
    }

    /// Names a resource to create that was applied without a name
    /// `<type>-<id>`. The new ID makes it unique, unless a manifest gave that
    /// name explicitly. A plan marks it pending: the apply creates the
    /// resource under another ID.
    fn name_resource(
        headers: ResourceHeadersInput,
        id: &ResourceID,
        omitted_name_handling: OmittedNameHandling,
    ) -> Result<(ResourceHeadersInput, ResourceNaming), ApplyResourceUseCaseError<R>> {
        if !R::GENERATES_NAMES {
            return Err(Self::missing_name_error().into());
        }

        let type_name = resource_type_name(R::type_uri())?;
        let name = ResourceHeadersInput::parse_name(&format!(
            "{}-{id}",
            type_name.as_str().to_ascii_lowercase()
        ))
        .int_err()
        .map_err(|err| err.with_context(format!("schema='{}'", R::type_uri())))?;

        let naming = match omitted_name_handling {
            OmittedNameHandling::LeavePending => ResourceNaming::Pending,
            OmittedNameHandling::Generate => ResourceNaming::Generated,
        };
        Ok((headers.with_name(name), naming))
    }

    /// The resources of the type holding `name` in the account of `headers`
    async fn name_holders(
        &self,
        headers: &ResourceHeadersInput,
        name: &ResourceName,
        visibility: ResourceVisibility,
    ) -> Result<Vec<(ResourceName, ResourceID)>, ApplyResourceUseCaseError<R>> {
        self.generic_resource_query_service
            .resolve_resource_ids_by_names(
                headers.resolved_account_id(),
                R::type_uri(),
                std::slice::from_ref(name),
                visibility,
            )
            .await
            .map_err(ApplyResourceUseCaseError::Internal)
    }

    /// Warns about each resource being deleted whose name the created resource
    /// takes.
    async fn replaced_resources_warnings(
        &self,
        headers: &ResourceHeadersInput,
        name: &ResourceName,
    ) -> Result<Vec<ResourceWarning>, ApplyResourceUseCaseError<R>> {
        let replaced = self
            .name_holders(headers, name, ResourceVisibility::IncludeDeleting)
            .await?;

        Ok(replaced
            .iter()
            .map(|(_, id)| resource_replaces_resource_being_deleted_warning(id))
            .collect())
    }

    fn plan_update_resource(
        &self,
        mut resource: R,
        params: ApplyResourceParams<R>,
        now: DateTime<Utc>,
    ) -> Result<PlannedApplyResourceDecision<R>, ApplyResourceUseCaseError<R>> {
        // Snapshot the pre-apply state before any mutation. This is the `before`
        // side of the apply documents and it is free here — the aggregate is
        // already loaded, so nothing has to be re-read from storage.
        let previous_state = resource.as_ref().clone();

        let name = params
            .headers
            .name
            .clone()
            .unwrap_or_else(|| resource.headers().name.clone());

        // Headers and spec changes of one apply bump the generation once
        let new_generation = resource.headers().generation + 1;

        if let Err(err) = <R as ManagedResource>::try_update_headers(
            &mut resource,
            now,
            params.headers.with_name(name),
            new_generation,
        ) {
            return Ok(PlannedApplyResourceDecision::Rejected(
                Self::map_lifecycle_error(err)?,
            ));
        }

        let warnings = params.spec.lint_warnings();

        if let Err(err) =
            <R as ManagedResource>::try_update_spec(&mut resource, now, params.spec, new_generation)
        {
            return Ok(PlannedApplyResourceDecision::Rejected(
                Self::map_lifecycle_error(err)?,
            ));
        }

        let action = if resource.aggregate().has_updates() {
            ApplyResourceAction::Update
        } else {
            ApplyResourceAction::Untouched
        };

        Ok(PlannedApplyResourceDecision::Planned(
            PlannedApplyResource {
                reconciliation_required: resource.needs_reconciliation(),
                resource,
                action,
                naming: ResourceNaming::Given,
                executable: true,
                planned_at: now,
                warnings,
                previous_state: Some(previous_state),
            },
        ))
    }

    fn map_lifecycle_error(
        err: R::LifecycleError,
    ) -> Result<ApplyResourceRejection, ApplyResourceUseCaseError<R>> {
        match err.into_apply_resource_rejection() {
            ApplyResourceLifecycleErrorHandling::Rejected(rejection) => Ok(rejection),
            ApplyResourceLifecycleErrorHandling::Internal(err) => {
                Err(ApplyResourceUseCaseError::Internal(err))
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

enum OwnerReferencesResolution<R: DeclarativeResource> {
    Resolved(ApplyResourceParams<R>),
    Rejected(ApplyResourceRejection),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What planning does about the name of a new resource applied without one
#[derive(Debug, Clone, Copy)]
enum OmittedNameHandling {
    /// Names it after the plan's ID, which the apply does not keep
    LeavePending,
    Generate,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Where the name of a planned resource comes from
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResourceNaming {
    /// The manifest, or the existing resource
    Given,
    /// A placeholder, as the apply generates the name
    Pending,
    Generated,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub enum PlannedApplyResourceDecision<R: EventSourcedResource> {
    Planned(PlannedApplyResource<R>),
    Rejected(ApplyResourceRejection),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
pub struct PlannedApplyResource<R: EventSourcedResource> {
    pub(crate) resource: R,
    pub(crate) action: ApplyResourceAction,
    pub(crate) naming: ResourceNaming,
    pub(crate) reconciliation_required: bool,
    pub(crate) executable: bool,
    pub(crate) planned_at: DateTime<Utc>,
    pub(crate) warnings: Vec<ResourceWarning>,

    /// State captured before the plan mutated the aggregate, i.e. the `before`
    /// side of the apply documents. `None` for a create. Taken straight from
    /// the already-loaded aggregate, so it costs no additional read.
    pub(crate) previous_state: Option<R::ResourceState>,
}

impl<R> PlannedApplyResource<R>
where
    R: EventSourcedResource,
{
    fn into_public_plan(mut self) -> ApplyResourcePlan<R> {
        let id = *self.resource.id();
        let state = self.resource.as_ref().clone();
        self.resource.revert();

        ApplyResourcePlan {
            id,
            state,
            action: self.action,
            reconciliation_required: self.reconciliation_required,
            executable: self.executable,
            warnings: self.warnings,
            previous_state: self.previous_state,
            name_pending: self.naming == ResourceNaming::Pending,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The resource an apply addresses, as found before it is prepared
pub(crate) enum ExistingResource<R: EventSourcedResource> {
    Absent,
    Found(R),
    /// The ID names no resource of the type in the account; reported once
    /// the principal may apply there
    Unavailable(ApplyResourceUseCaseError<R>),
}

impl<R: EventSourcedResource> ExistingResource<R> {
    fn resource(&self) -> Option<&R> {
        match self {
            Self::Found(resource) => Some(resource),
            Self::Absent | Self::Unavailable(_) => None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

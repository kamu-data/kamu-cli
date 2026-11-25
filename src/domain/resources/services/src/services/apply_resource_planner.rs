// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use event_sourcing::ConcurrentModificationError;
use internal_error::{ErrorIntoInternal, ResultIntoInternal};
use kamu_resources::{
    ResourceVisibility,
    ResourceWarning,
    resource_replaces_resource_being_deleted_warning,
};
use serde::Serialize;
use time_source::SystemTimeSource;

use crate::GENERATED_NAME_SUFFIX_LENGTH;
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
    ResourceHeadersInput,
    ResourceHeadersInputExt,
    ResourceHeadersValidationError,
    ResourceID,
    ResourceLinterSpec,
    ResourceLoadError,
    ResourceName,
    ResourceNameSuffixGenerator,
    ResourceSchemaProvider,
    ResourceSpecFromInput,
    ResourceSpecSanitizer,
    ResourceValidateSpec,
    SanitizeSpecOutcome,
    TypedResourceQueryService,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// How many names are tried for a resource applied without one
pub(crate) const MAX_GENERATED_NAME_ATTEMPTS: usize = 5;

/// Fills the place of the random suffix in a plan
const PENDING_NAME_SUFFIX_CHAR: &str = "x";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ApplyResourcePlanner<'a, R>
where
    R: EventSourcedResource + ResourceSchemaProvider,
{
    generic_resource_query_service: &'a dyn GenericResourceQueryService,
    typed_resource_query_service: &'a dyn TypedResourceQueryService<R>,
    event_store: &'a ResourceEventStore<R::ResourceState>,
    resource_spec_sanitizer: Option<&'a dyn ResourceSpecSanitizer<R>>,
    name_suffix_generator: &'a dyn ResourceNameSuffixGenerator,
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
        resource_spec_sanitizer: Option<&'a dyn ResourceSpecSanitizer<R>>,
        name_suffix_generator: &'a dyn ResourceNameSuffixGenerator,
        time_source: &'a dyn SystemTimeSource,
    ) -> Self {
        Self {
            generic_resource_query_service,
            typed_resource_query_service,
            event_store,
            resource_spec_sanitizer,
            name_suffix_generator,
            time_source,
        }
    }

    pub async fn plan(
        &self,
        params: ApplyResourceParams<R>,
    ) -> Result<ApplyResourcePlanningDecision<R>, ApplyResourceUseCaseError<R>> {
        let plan = self
            .plan_with_naming(
                params,
                ApplyResourcePrecondition::None,
                OmittedNameHandling::LeavePending,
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

    pub async fn plan_internal(
        &self,
        params: ApplyResourceParams<R>,
        precondition: ApplyResourcePrecondition,
    ) -> Result<PlannedApplyResourceDecision<R>, ApplyResourceUseCaseError<R>> {
        self.plan_with_naming(
            params,
            precondition,
            OmittedNameHandling::Generate {
                max_attempts: MAX_GENERATED_NAME_ATTEMPTS,
            },
        )
        .await
    }

    async fn plan_with_naming(
        &self,
        params: ApplyResourceParams<R>,
        precondition: ApplyResourcePrecondition,
        omitted_name_handling: OmittedNameHandling,
    ) -> Result<PlannedApplyResourceDecision<R>, ApplyResourceUseCaseError<R>> {
        Self::ensure_name_given_or_generated(&params.headers)?;

        let now = self.time_source.now();

        let maybe_resource = self
            .find_existing_resource(params.id, &params.headers)
            .await?;

        let params = match self
            .sanitize_params(params, maybe_resource.as_ref())
            .await?
        {
            SanitizeParamsOutcome::Sanitized(params) => params,
            SanitizeParamsOutcome::Rejected(rejection) => {
                return Ok(PlannedApplyResourceDecision::Rejected(rejection));
            }
        };

        let Some(resource) = maybe_resource else {
            return match precondition {
                ApplyResourcePrecondition::None | ApplyResourcePrecondition::Absent => {
                    self.plan_create_resource(params, now, omitted_name_handling)
                        .await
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

        self.plan_update_resource(resource, params, now)
    }

    /// The stored resource that an apply of `id`, or of the name in `headers`
    /// when there is no `id`, updates; `None` when the apply creates one
    pub(crate) async fn find_existing_resource(
        &self,
        id: Option<ResourceID>,
        headers: &ResourceHeadersInput,
    ) -> Result<Option<R>, ApplyResourceUseCaseError<R>> {
        let id = match id {
            Some(id) => id,
            None => {
                // A resource without an ID and a name is always new
                let Some(name) = &headers.name else {
                    return Ok(None);
                };
                let maybe_id = self
                    .generic_resource_query_service
                    .find_resource_id_by_name(
                        Self::resolved_account_id(headers),
                        R::type_uri(),
                        name,
                    )
                    .await
                    .map_err(ApplyResourceUseCaseError::Internal)?;
                let Some(id) = maybe_id else {
                    return Ok(None);
                };
                id
            }
        };

        self.typed_resource_query_service
            .ensure_resource_id_matches_type(&id)
            .await
            .map_err(ApplyResourceUseCaseError::from)?;

        let resource = R::load(&id, self.event_store)
            .await
            .map_err(ResourceLoadError)
            .map_err(ApplyResourceUseCaseError::LoadFailed)?;

        Ok(Some(resource))
    }

    /// Runs the type's sanitizer, if it has one, over the new spec; it
    /// compares the new spec with the stored one
    async fn sanitize_params(
        &self,
        params: ApplyResourceParams<R>,
        maybe_resource: Option<&R>,
    ) -> Result<SanitizeParamsOutcome<R>, ApplyResourceUseCaseError<R>> {
        let Some(sanitizer) = self.resource_spec_sanitizer else {
            return Ok(SanitizeParamsOutcome::Sanitized(params));
        };

        let outcome = sanitizer
            .sanitize_new_spec(params.spec, maybe_resource.map(R::spec))
            .await
            .map_err(ApplyResourceUseCaseError::Internal)?;

        Ok(match outcome {
            SanitizeSpecOutcome::Sanitized(spec) => {
                SanitizeParamsOutcome::Sanitized(ApplyResourceParams { spec, ..params })
            }
            SanitizeSpecOutcome::Rejected(rejection) => SanitizeParamsOutcome::Rejected(rejection),
        })
    }

    /// Fails for an omitted name that the type does not generate
    fn ensure_name_given_or_generated(
        headers: &ResourceHeadersInput,
    ) -> Result<(), ResourceHeadersValidationError> {
        if headers.name.is_none() && R::GENERATED_NAME_PREFIX.is_none() {
            return Err(Self::missing_name_error());
        }
        Ok(())
    }

    fn missing_name_error() -> ResourceHeadersValidationError {
        ResourceHeadersValidationError::MissingName {
            schema: R::type_uri().cheap_clone(),
        }
    }

    /// Account resolution (id + did + name lookup) already happened upstream,
    /// as part of the apply process (see `ResourceAccountResolver`), so
    /// `headers.account` is always fully resolved by this point.
    fn resolved_account_id(headers: &ResourceHeadersInput) -> &odf::AccountID {
        headers
            .account
            .as_ref()
            .and_then(|a| a.did.as_ref())
            .expect("resource headers must carry a resolved account by apply time")
    }

    pub(crate) async fn plan_create_resource(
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
            None => {
                self.name_resource(params.headers, &params.spec, omitted_name_handling)
                    .await?
            }
        };

        let resource = match <R as ManagedResource>::try_create(now, id, headers, params.spec) {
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
    async fn name_resource(
        &self,
        headers: ResourceHeadersInput,
        spec: &R::SpecInput,
        omitted_name_handling: OmittedNameHandling,
    ) -> Result<(ResourceHeadersInput, ResourceNaming), ApplyResourceUseCaseError<R>> {
        let Some(make_prefix) = R::GENERATED_NAME_PREFIX else {
            return Err(Self::missing_name_error().into());
        };
        let prefix = make_prefix(spec);

        match omitted_name_handling {
            OmittedNameHandling::LeavePending => {
                let placeholder = PENDING_NAME_SUFFIX_CHAR.repeat(GENERATED_NAME_SUFFIX_LENGTH);
                let name = Self::make_name(&prefix, &placeholder)?;
                Ok((headers.with_name(name), ResourceNaming::Pending))
            }
            OmittedNameHandling::Generate { max_attempts } => {
                for attempt in 1..=max_attempts {
                    let name =
                        Self::make_name(&prefix, &self.name_suffix_generator.generate_suffix())?;
                    if self.is_name_unused(&headers, &name).await? {
                        return Ok((
                            headers.with_name(name),
                            ResourceNaming::Generated {
                                attempts_left: max_attempts - attempt,
                            },
                        ));
                    }
                }

                Err(ApplyResourceUseCaseError::Internal(
                    "Every generated resource name is taken"
                        .int_err()
                        .with_context(format!("schema='{}', prefix='{prefix}'", R::type_uri())),
                ))
            }
        }
    }

    fn make_name(prefix: &str, suffix: &str) -> Result<ResourceName, ApplyResourceUseCaseError<R>> {
        format!("{prefix}-{suffix}")
            .parse::<ResourceName>()
            .int_err()
            .map_err(ApplyResourceUseCaseError::Internal)
    }

    /// Counts deleted resources as well, which keep their names, so that a
    /// generated name finds one resource in the history too
    async fn is_name_unused(
        &self,
        headers: &ResourceHeadersInput,
        name: &ResourceName,
    ) -> Result<bool, ApplyResourceUseCaseError<R>> {
        let holders = self
            .generic_resource_query_service
            .resolve_resource_ids_by_names(
                Self::resolved_account_id(headers),
                R::type_uri(),
                std::slice::from_ref(name),
                ResourceVisibility::IncludeDeleted,
            )
            .await
            .map_err(ApplyResourceUseCaseError::Internal)?;

        Ok(holders.is_empty())
    }

    /// Warns about each resource being deleted whose name the created resource
    /// takes.
    async fn replaced_resources_warnings(
        &self,
        headers: &ResourceHeadersInput,
        name: &ResourceName,
    ) -> Result<Vec<ResourceWarning>, ApplyResourceUseCaseError<R>> {
        let replaced = self
            .generic_resource_query_service
            .resolve_resource_ids_by_names(
                Self::resolved_account_id(headers),
                R::type_uri(),
                std::slice::from_ref(name),
                ResourceVisibility::IncludeDeleting,
            )
            .await
            .map_err(ApplyResourceUseCaseError::Internal)?;

        Ok(replaced
            .iter()
            .map(|(_, id)| resource_replaces_resource_being_deleted_warning(id))
            .collect())
    }

    pub(crate) fn plan_update_resource(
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

/// Outcome of running a resource's sanitizer over `ApplyResourceParams`
enum SanitizeParamsOutcome<R: DeclarativeResource> {
    Sanitized(ApplyResourceParams<R>),
    Rejected(ApplyResourceRejection),
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What planning does about the name of a new resource applied without one
#[derive(Debug, Clone, Copy)]
pub(crate) enum OmittedNameHandling {
    /// Puts a placeholder in its place
    LeavePending,
    Generate {
        max_attempts: usize,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Where the name of a planned resource comes from
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResourceNaming {
    /// The manifest, or the existing resource
    Given,
    /// A placeholder, as the apply generates the name
    Pending,
    Generated {
        /// How many more names may be tried if this one gets taken
        attempts_left: usize,
    },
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

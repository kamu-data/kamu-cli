// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;

use database_common::{PaginationOpts, sql_like_escape_literal};
use internal_error::InternalError;
use kamu_resources::{
    Resource,
    ResourceHandle,
    ResourceID,
    ResourceRef,
    ResourceSelector,
    ResourceSelectorName,
    ResourceTypeDescriptor,
    ResourceTypeSelectorRaw,
    ResourceVisibility,
    TypeUri,
};
use kamu_resources_facade::{
    BatchResourceResponse,
    GetResourceError,
    ResourceFacade,
    ResourceLookupProblem,
    SearchResourcesRequest,
    SpecViewOpts,
};

use crate::resources::{
    ExactResourceRef,
    ResourceIgnoredSelector,
    ResourceSelectionItem,
    ResourceSelectionResolution,
    ResourceSelectionResolutionOptions,
    ResourceSelectionResolutionService,
    ResourceSelectionSyntax,
    ResourceTarget,
};
use crate::{CLIError, ResourceLookupCliError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::interface(dyn ResourceSelectionResolutionService)]
pub struct ResourceSelectionResolutionServiceImpl;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const RESOURCE_PAGE_SIZE: usize = 100;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
impl ResourceSelectionResolutionService for ResourceSelectionResolutionServiceImpl {
    async fn resolve(
        &self,
        selection: ResourceSelectionSyntax,
        resource_facade: &dyn ResourceFacade,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<ResourceSelectionResolution, CLIError> {
        let mut targets = Vec::with_capacity(selection.items.len());
        let mut ignored_selectors = Vec::new();
        let mut expanded_results = 0;
        let mut seen_target_keys = HashSet::new();

        let supported_resource_types =
            Self::supported_resource_types_for_cross_type_items(&selection, resource_facade)
                .await?;

        // Prefetch exact-any-type selectors (bare IDs) in batches, replayed by index.
        let exact_any_type_results =
            Self::fetch_exact_any_type_identities(&selection, resource_facade, options).await?;
        let mut exact_any_type_results = exact_any_type_results.into_iter();

        // Prefetch exact selectors in batches, then replay them in input order.
        let exact_results =
            Self::fetch_exact_identities(&selection, resource_facade, options).await?;
        let mut exact_results = exact_results.into_iter();

        for item in selection.items {
            match item {
                ResourceSelectionItem::All => {
                    let matched_resource_types = supported_resource_types
                        .as_deref()
                        .expect("`all` requires supported types");
                    let new_targets = Self::process_all_item(
                        resource_facade,
                        matched_resource_types,
                        &seen_target_keys,
                        expanded_results,
                        options,
                    )
                    .await?;
                    expanded_results +=
                        Self::append_new_targets(&mut targets, &mut seen_target_keys, new_targets);
                }

                ResourceSelectionItem::AllByType {
                    type_descriptor,
                    selector_input,
                } => {
                    let new_targets = Self::process_all_by_type_item(
                        resource_facade,
                        &type_descriptor,
                        &seen_target_keys,
                        selector_input,
                        expanded_results,
                        options,
                    )
                    .await?;
                    expanded_results +=
                        Self::append_new_targets(&mut targets, &mut seen_target_keys, new_targets);
                }

                ResourceSelectionItem::Exact(selector) => {
                    expanded_results += Self::process_exact_item(
                        selector,
                        &mut exact_results,
                        &mut seen_target_keys,
                        &mut targets,
                        expanded_results,
                        &mut ignored_selectors,
                        options,
                    )?;
                }

                ResourceSelectionItem::ExactAnyType { selector_input, .. } => {
                    let matched_resource_types = supported_resource_types
                        .as_deref()
                        .expect("ExactAnyType requires supported types");
                    Self::process_exact_any_type_item(
                        selector_input,
                        matched_resource_types,
                        &mut exact_any_type_results,
                        &mut seen_target_keys,
                        &mut targets,
                        &mut ignored_selectors,
                        options,
                    )?;
                }

                ResourceSelectionItem::NamePattern {
                    type_descriptor,
                    selector_input,
                    name_pattern,
                } => {
                    let new_targets = Self::process_name_pattern_item(
                        resource_facade,
                        &type_descriptor,
                        &seen_target_keys,
                        selector_input,
                        name_pattern,
                        expanded_results,
                        &mut ignored_selectors,
                        options,
                    )
                    .await?;
                    expanded_results +=
                        Self::append_new_targets(&mut targets, &mut seen_target_keys, new_targets);
                }

                ResourceSelectionItem::AnyTypeExactRef {
                    selector_input,
                    resource_ref,
                } => {
                    let all_resource_types = supported_resource_types
                        .as_deref()
                        .expect("AnyTypeExactRef requires supported types");
                    let new_targets = Self::process_any_type_exact_ref_item(
                        resource_facade,
                        all_resource_types,
                        &seen_target_keys,
                        selector_input,
                        resource_ref,
                        expanded_results,
                        &mut ignored_selectors,
                        options,
                    )
                    .await?;
                    expanded_results +=
                        Self::append_new_targets(&mut targets, &mut seen_target_keys, new_targets);
                }

                ResourceSelectionItem::AnyTypeNamePattern {
                    selector_input,
                    name_pattern,
                } => {
                    let all_resource_types = supported_resource_types
                        .as_deref()
                        .expect("AnyTypeNamePattern requires supported types");
                    let new_targets = Self::process_any_type_name_pattern_item(
                        resource_facade,
                        all_resource_types,
                        &seen_target_keys,
                        selector_input,
                        name_pattern,
                        expanded_results,
                        &mut ignored_selectors,
                        options,
                    )
                    .await?;
                    expanded_results +=
                        Self::append_new_targets(&mut targets, &mut seen_target_keys, new_targets);
                }
            }
        }

        Ok(ResourceSelectionResolution {
            targets,
            ignored_selectors,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl ResourceSelectionResolutionServiceImpl {
    fn target_key_from_handle(handle: &ResourceHandle) -> ResourceTargetKey {
        (handle.r#type.clone(), handle.id)
    }

    fn target_key(target: &ResourceTarget) -> ResourceTargetKey {
        (target.schema.clone(), target.id)
    }

    fn append_new_targets(
        targets: &mut Vec<ResourceTarget>,
        seen_target_keys: &mut HashSet<ResourceTargetKey>,
        new_targets: Vec<ResourceTarget>,
    ) -> usize {
        let mut appended = 0;

        for target in new_targets {
            if seen_target_keys.insert(Self::target_key(&target)) {
                targets.push(target);
                appended += 1;
            }
        }

        appended
    }

    /// Cross-type items label their results by each handle's own schema, so
    /// they need the full descriptor list; single-type items already carry it.
    async fn supported_resource_types_for_cross_type_items(
        selection: &ResourceSelectionSyntax,
        resource_facade: &dyn ResourceFacade,
    ) -> Result<Option<Vec<ResourceTypeDescriptor>>, CLIError> {
        let needs_supported_types = selection.items.iter().any(|item| {
            matches!(
                item,
                ResourceSelectionItem::All
                    | ResourceSelectionItem::ExactAnyType { .. }
                    | ResourceSelectionItem::AnyTypeExactRef { .. }
                    | ResourceSelectionItem::AnyTypeNamePattern { .. }
            )
        });

        if needs_supported_types {
            Ok(Some(resource_facade.list_supported_resource_types().await?))
        } else {
            Ok(None)
        }
    }

    /// An exact name may resolve to several resources: those being deleted when
    /// no live one holds it, or every match when deleted ones are visible.
    async fn fetch_exact_identities(
        selection: &ResourceSelectionSyntax,
        resource_facade: &dyn ResourceFacade,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<Vec<Result<Vec<ResourceHandle>, GetResourceError>>, CLIError> {
        let label_filter = options.label_filter.as_ref();
        let exact_selectors = selection
            .items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| match item {
                ResourceSelectionItem::Exact(selector) => Some((
                    index,
                    selector.type_descriptor.canonical_selector.clone().into(),
                    selector.type_descriptor.schema.clone(),
                    selector.resource_ref.clone(),
                )),
                ResourceSelectionItem::All
                | ResourceSelectionItem::AllByType { .. }
                | ResourceSelectionItem::ExactAnyType { .. }
                | ResourceSelectionItem::NamePattern { .. }
                | ResourceSelectionItem::AnyTypeExactRef { .. }
                | ResourceSelectionItem::AnyTypeNamePattern { .. } => None,
            })
            .collect::<Vec<_>>();

        let exact_request_count = exact_selectors.len();
        let mut exact_results = (0..exact_request_count)
            .map(|_| None)
            .collect::<Vec<Option<Result<Vec<ResourceHandle>, GetResourceError>>>>();
        let mut groups: BTreeMap<ResourceTypeSelectorRaw, (TypeUri, Vec<_>)> = BTreeMap::new();

        for (exact_index, (_, resource_type, schema, resource_ref)) in
            exact_selectors.into_iter().enumerate()
        {
            groups
                .entry(resource_type)
                .or_insert_with(|| (schema, Vec::new()))
                .1
                .push((exact_index, resource_ref));
        }

        for (_resource_type, (schema, entries)) in groups {
            // IDs and names take different lookups
            let mut by_id = Vec::new();
            let mut by_name = Vec::new();
            for (exact_index, resource_ref) in &entries {
                match resource_ref {
                    ExactResourceRef::ById(id) => {
                        by_id.push((*exact_index, *id));
                    }
                    ExactResourceRef::ByName(name) => {
                        by_name.push((*exact_index, name.clone()));
                    }
                }
            }

            if !by_id.is_empty() {
                let ids = by_id.iter().map(|(_, id)| *id).collect::<Vec<_>>();
                let found =
                    Self::find_handles_by_ids(resource_facade, Some(&schema), ids, options).await?;

                for (exact_index, id) in by_id {
                    exact_results[exact_index] = Some(match found.get(&id) {
                        Some(handle) => Ok(vec![handle.clone()]),
                        None => Err(GetResourceError::LookupProblem(
                            kamu_resources_facade::ResourceLookupProblem::IDNotFound(
                                kamu_resources::ResourceIDNotFoundError(id),
                            ),
                        )),
                    });
                }
            }

            if !by_name.is_empty() {
                // Two paths, because the ref API carries no label or owner filter.
                //
                // Unfiltered, exact names go through the ref API rather than
                // selectors: a selector's `name` is a `LIKE` pattern by ODF
                // definition, so routing names through it would turn one
                // batched `ExactNames` row into one `ILIKE` row per name.
                //
                // With a filter there is no ref-API equivalent, so names
                // are escaped into wildcard-free patterns and searched. That
                // costs one `ILIKE` row per name, which is the price of
                // filtering; correctness wins over the batching.
                let found = if label_filter.is_some() || options.owner.is_some() {
                    Self::search_all_handles(
                        resource_facade,
                        with_labels(
                            by_name
                                .iter()
                                .map(|(_, name)| {
                                    ResourceSelector::name_pattern(
                                        schema.clone().into(),
                                        sql_like_escape_literal(name.as_str()),
                                    )
                                })
                                .collect(),
                            label_filter,
                        ),
                        options.owner.as_ref(),
                        options.visibility,
                        by_name.len(),
                    )
                    .await?
                } else {
                    let refs = by_name
                        .iter()
                        .map(|(_, name)| kamu_resources::ResourceRef {
                            account: None,
                            r#type: Some(schema.clone().into()),
                            id: None,
                            did: None,
                            name: Some(name.clone()),
                        })
                        .collect::<Vec<_>>();

                    resource_facade
                        .get_handles(refs, options.visibility)
                        .await
                        .map_err(CLIError::critical)?
                        .successes
                        .into_iter()
                        .map(|success| success.item)
                        .collect()
                };
                let found = Self::group_handles_by_name(found);

                // Registered descriptor schemas must parse back into TypeUri.
                let type_name =
                    kamu_resources::resource_type_name(&schema).map_err(CLIError::critical)?;

                for (exact_index, name) in by_name {
                    exact_results[exact_index] =
                        Some(match found.get(&name.to_ascii_lowercase()) {
                            Some(handles) => Ok(handles.clone()),
                            None => Err(GetResourceError::LookupProblem(
                                kamu_resources_facade::ResourceLookupProblem::NameNotFound(
                                    kamu_resources::ResourceNameNotFoundError {
                                        type_name: type_name.clone(),
                                        name,
                                    },
                                ),
                            )),
                        });
                }
            }
        }

        Ok(exact_results.into_iter().flatten().collect())
    }

    /// Finds resources by ID, of `schema` or of any type. Without a label or
    /// owner filter, which the ref API does not carry, a resource in another
    /// account is found too; a search covers the caller's own account.
    async fn find_handles_by_ids(
        resource_facade: &dyn ResourceFacade,
        schema: Option<&TypeUri>,
        ids: Vec<ResourceID>,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<HashMap<ResourceID, ResourceHandle>, CLIError> {
        let handles = if options.label_filter.is_some() || options.owner.is_some() {
            let pagination = PaginationOpts {
                limit: ids.len(),
                offset: 0,
            };
            let selectors = match schema {
                Some(schema) => ResourceSelector::ids_of_type(&schema.clone().into(), ids),
                None => ResourceSelector::any_type_ids(ids),
            };
            resource_facade
                .search_handles(Self::search_request(
                    options,
                    selectors,
                    options.id_visibility,
                    pagination,
                ))
                .await?
                .items
        } else {
            let refs = ids
                .into_iter()
                .map(|id| ResourceRef {
                    account: None,
                    r#type: schema.cloned().map(Into::into),
                    id: Some(id),
                    did: None,
                    name: None,
                })
                .collect();
            if options.id_visibility.includes_deleted() {
                let response = resource_facade
                    .get_handles(refs, options.id_visibility)
                    .await?;
                Self::found_items(response)?
            } else {
                // The ref API finds an ID in any state, which a handle does not
                // tell
                let response = resource_facade
                    .get(refs, SpecViewOpts::ENCRYPTED, options.id_visibility)
                    .await?;
                Self::found_items(response)?
                    .into_iter()
                    .filter(|Resource { headers, .. }| {
                        options
                            .id_visibility
                            .includes(headers.deletion_requested_at, headers.deleted_at)
                    })
                    .map(
                        |Resource {
                             schema, headers, ..
                         }| ResourceHandle {
                            account: headers.account,
                            r#type: schema,
                            id: headers.id,
                            did: None,
                            name: headers.name,
                        },
                    )
                    .collect()
            }
        };

        Ok(handles
            .into_iter()
            .map(|handle| (handle.id, handle))
            .collect())
    }

    /// The items of a lookup by ID. An ID of another type is not found either,
    /// as in a search; only a denied access is an error.
    fn found_items<T>(
        response: BatchResourceResponse<T, ResourceLookupProblem>,
    ) -> Result<Vec<T>, CLIError> {
        for problem in response.problems {
            match problem.error {
                error @ ResourceLookupProblem::Access(_) => {
                    return Err(GetResourceError::LookupProblem(error).into());
                }
                ResourceLookupProblem::IDNotFound(_)
                | ResourceLookupProblem::NameNotFound(_)
                | ResourceLookupProblem::SchemaMismatch(_)
                | ResourceLookupProblem::NameMismatch(_)
                | ResourceLookupProblem::EmptyRef
                | ResourceLookupProblem::UntypedName
                | ResourceLookupProblem::DeletedNotRevealed(_) => {}
            }
        }

        Ok(response
            .successes
            .into_iter()
            .map(|success| success.item)
            .collect())
    }

    /// Batches `ExactAnyType` selectors (bare IDs) into one lookup spanning
    /// every resource type, with no schema filter needed.
    async fn fetch_exact_any_type_identities(
        selection: &ResourceSelectionSyntax,
        resource_facade: &dyn ResourceFacade,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<Vec<Result<ResourceHandle, GetResourceError>>, CLIError> {
        let ids = selection
            .items
            .iter()
            .filter_map(|item| match item {
                ResourceSelectionItem::ExactAnyType { resource_ref, .. } => match resource_ref {
                    ExactResourceRef::ById(id) => Some(*id),
                    ExactResourceRef::ByName(_) => None,
                },
                ResourceSelectionItem::All
                | ResourceSelectionItem::AllByType { .. }
                | ResourceSelectionItem::Exact(_)
                | ResourceSelectionItem::NamePattern { .. }
                | ResourceSelectionItem::AnyTypeExactRef { .. }
                | ResourceSelectionItem::AnyTypeNamePattern { .. } => None,
            })
            .collect::<Vec<_>>();

        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let found = Self::find_handles_by_ids(resource_facade, None, ids.clone(), options).await?;

        Ok(ids
            .into_iter()
            .map(|id| match found.get(&id) {
                Some(handle) => Ok(handle.clone()),
                None => Err(GetResourceError::LookupProblem(
                    kamu_resources_facade::ResourceLookupProblem::IDNotFound(
                        kamu_resources::ResourceIDNotFoundError(id),
                    ),
                )),
            })
            .collect())
    }

    fn process_exact_any_type_item(
        selector_input: String,
        supported_resource_types: &[ResourceTypeDescriptor],
        exact_any_type_results: &mut std::vec::IntoIter<Result<ResourceHandle, GetResourceError>>,
        seen_target_keys: &mut HashSet<ResourceTargetKey>,
        targets: &mut Vec<ResourceTarget>,
        ignored_selectors: &mut Vec<ResourceIgnoredSelector>,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<(), CLIError> {
        let result = exact_any_type_results
            .next()
            .expect("Every ExactAnyType selector must have a batch result");

        match result {
            Ok(handle) => {
                let canonical_selectors_by_schema =
                    Self::canonical_selectors_by_schema(supported_resource_types);
                let canonical_selector = Self::canonical_selector_for_schema(
                    &canonical_selectors_by_schema,
                    &handle.r#type,
                )?
                .clone();

                let target = Self::target_from_handle(handle, canonical_selector, selector_input);

                if seen_target_keys.insert(Self::target_key(&target)) {
                    targets.push(target);
                }
            }
            Err(GetResourceError::LookupProblem(
                ResourceLookupProblem::NameNotFound(_) | ResourceLookupProblem::IDNotFound(_),
            )) if options.ignore_not_found => {
                // Type is unknown for an unmatched ID; only `selector_input` is
                // actually surfaced, so any type descriptor works as a placeholder.
                let type_descriptor = supported_resource_types
                    .first()
                    .expect("at least one resource type must be supported")
                    .clone();
                ignored_selectors.push(ResourceIgnoredSelector {
                    type_descriptor,
                    selector_input,
                });
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    async fn process_all_item(
        resource_facade: &dyn ResourceFacade,
        supported_resource_types: &[ResourceTypeDescriptor],
        seen_target_keys: &HashSet<ResourceTargetKey>,
        expanded_results: usize,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<Vec<ResourceTarget>, CLIError> {
        let collected = Self::collect_unique_bounded_identities(
            Self::remaining_expanded_results(expanded_results, options),
            options.max_expanded_results,
            seen_target_keys,
            |pagination| {
                async move {
                    let response = resource_facade
                        .search_handles(Self::search_request(
                            options,
                            // A lone type-less unnarrowed selector spans every
                            // type.
                            vec![ResourceSelector::default()],
                            options.visibility,
                            pagination,
                        ))
                        .await?;
                    Ok(response.items)
                }
            },
        )
        .await?;

        // Reconstruct command-routing selectors from the loaded descriptors.
        let canonical_selectors_by_schema =
            Self::canonical_selectors_by_schema(supported_resource_types);

        collected
            .identities
            .into_iter()
            .map(|handle| {
                let canonical_selector = Self::canonical_selector_for_schema(
                    &canonical_selectors_by_schema,
                    &handle.r#type,
                )?;
                Ok(Self::target_from_handle(
                    handle,
                    canonical_selector.clone(),
                    "all".to_owned(),
                ))
            })
            .collect()
    }

    /// Resolves the canonical selector for a handle's schema.
    fn canonical_selector_for_schema<'a>(
        canonical_selectors_by_schema: &'a CanonicalSelectorsBySchema<'a>,
        schema: &TypeUri,
    ) -> Result<&'a ResourceSelectorName, CLIError> {
        canonical_selectors_by_schema
            .get(schema)
            .copied()
            .ok_or_else(|| {
                CLIError::critical(InternalError::new(format!(
                    "No resource descriptor registered for {schema}"
                )))
            })
    }

    async fn process_all_by_type_item(
        resource_facade: &dyn ResourceFacade,
        type_descriptor: &ResourceTypeDescriptor,
        seen_target_keys: &HashSet<ResourceTargetKey>,
        selector_input: String,
        expanded_results: usize,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<Vec<ResourceTarget>, CLIError> {
        let collected = Self::collect_unique_bounded_identities(
            Self::remaining_expanded_results(expanded_results, options),
            options.max_expanded_results,
            seen_target_keys,
            |pagination| async move {
                let response = resource_facade
                    .search_handles(Self::search_request(
                        options,
                        vec![ResourceSelector::of_type(
                            type_descriptor.schema.clone().into(),
                        )],
                        options.visibility,
                        pagination,
                    ))
                    .await?;
                Ok(response.items)
            },
        )
        .await?;

        Ok(collected
            .identities
            .into_iter()
            .map(|handle| {
                Self::target_from_handle(
                    handle,
                    type_descriptor.canonical_selector.clone(),
                    selector_input.clone(),
                )
            })
            .collect())
    }

    async fn process_name_pattern_item(
        resource_facade: &dyn ResourceFacade,
        type_descriptor: &ResourceTypeDescriptor,
        seen_target_keys: &HashSet<ResourceTargetKey>,
        selector_input: String,
        name_pattern: String,
        expanded_results: usize,
        ignored_selectors: &mut Vec<ResourceIgnoredSelector>,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<Vec<ResourceTarget>, CLIError> {
        let collected = Self::collect_unique_bounded_identities(
            Self::remaining_expanded_results(expanded_results, options),
            options.max_expanded_results,
            seen_target_keys,
            |pagination| {
                let request_name_pattern = name_pattern.clone();
                async move {
                    resource_facade
                        .search_handles(Self::search_request(
                            options,
                            vec![ResourceSelector::name_pattern(
                                type_descriptor.schema.clone().into(),
                                request_name_pattern,
                            )],
                            options.visibility,
                            pagination,
                        ))
                        .await
                        .map(|response| response.items)
                        .map_err(Into::into)
                }
            },
        )
        .await?;

        if collected.identities.is_empty() && !collected.had_any_match {
            if options.ignore_not_found {
                ignored_selectors.push(ResourceIgnoredSelector {
                    type_descriptor: type_descriptor.clone(),
                    selector_input,
                });
                return Ok(Vec::new());
            }

            return Err(Self::name_pattern_not_found_error(
                type_descriptor,
                &name_pattern,
            ));
        }

        Ok(collected
            .identities
            .into_iter()
            .map(|handle| {
                Self::target_from_handle(
                    handle,
                    type_descriptor.canonical_selector.clone(),
                    selector_input.clone(),
                )
            })
            .collect())
    }

    /// `%/<name>` or `%/<id>` — one exact reference, searched across every
    /// type.
    async fn process_any_type_exact_ref_item(
        resource_facade: &dyn ResourceFacade,
        supported_resource_types: &[ResourceTypeDescriptor],
        seen_target_keys: &HashSet<ResourceTargetKey>,
        selector_input: String,
        resource_ref: ExactResourceRef,
        expanded_results: usize,
        ignored_selectors: &mut Vec<ResourceIgnoredSelector>,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<Vec<ResourceTarget>, CLIError> {
        // Neither bounded nor deduplicated before the lookup has dropped what
        // the name does not select
        let mut identities =
            Self::collect_unique_bounded_identities(None, None, &HashSet::new(), |pagination| {
                let resource_ref = &resource_ref;
                async move {
                    match resource_ref {
                        // At most one resource, so the first page has it all
                        ExactResourceRef::ById(_) if pagination.offset > 0 => Ok(Vec::new()),
                        ExactResourceRef::ById(id) => {
                            let found = Self::find_handles_by_ids(
                                resource_facade,
                                None,
                                vec![*id],
                                options,
                            )
                            .await?;
                            Ok(found.into_values().collect())
                        }
                        // A single selector, so the escape-to-pattern cost that
                        // rules selectors out for name *batches* does not apply
                        ExactResourceRef::ByName(name) => resource_facade
                            .search_handles(Self::search_request(
                                options,
                                vec![ResourceSelector::any_type_name_pattern(
                                    sql_like_escape_literal(name.as_str()),
                                )],
                                options.visibility,
                                pagination,
                            ))
                            .await
                            .map(|response| response.items)
                            .map_err(Into::into),
                    }
                }
            })
            .await?
            .identities;

        match &resource_ref {
            ExactResourceRef::ById(_) => {}
            ExactResourceRef::ByName(_) => {
                Self::select_as_name_lookup(resource_facade, options.visibility, &mut identities)
                    .await?;
            }
        }

        if identities.is_empty() {
            if options.ignore_not_found {
                Self::push_any_type_ignored_selector(
                    ignored_selectors,
                    supported_resource_types,
                    selector_input,
                );
                return Ok(Vec::new());
            }

            return Err(Self::any_type_exact_selector_not_found_error(&resource_ref));
        }

        identities
            .retain(|handle| !seen_target_keys.contains(&Self::target_key_from_handle(handle)));
        Self::ensure_within_expansion_limit(identities.len(), expanded_results, options)?;

        Self::targets_labelled_by_schema(identities, supported_resource_types, &selector_input)
    }

    /// `%/<pattern>` — one name pattern, searched across every type.
    async fn process_any_type_name_pattern_item(
        resource_facade: &dyn ResourceFacade,
        supported_resource_types: &[ResourceTypeDescriptor],
        seen_target_keys: &HashSet<ResourceTargetKey>,
        selector_input: String,
        name_pattern: String,
        expanded_results: usize,
        ignored_selectors: &mut Vec<ResourceIgnoredSelector>,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<Vec<ResourceTarget>, CLIError> {
        let collected = Self::collect_unique_bounded_identities(
            Self::remaining_expanded_results(expanded_results, options),
            options.max_expanded_results,
            seen_target_keys,
            |pagination| {
                let request_name_pattern = name_pattern.clone();
                async move {
                    resource_facade
                        .search_handles(Self::search_request(
                            options,
                            vec![ResourceSelector::any_type_name_pattern(
                                request_name_pattern,
                            )],
                            options.visibility,
                            pagination,
                        ))
                        .await
                        .map(|response| response.items)
                        .map_err(Into::into)
                }
            },
        )
        .await?;

        if collected.identities.is_empty() && !collected.had_any_match {
            if options.ignore_not_found {
                Self::push_any_type_ignored_selector(
                    ignored_selectors,
                    supported_resource_types,
                    selector_input,
                );
                return Ok(Vec::new());
            }

            return Err(Self::any_type_name_pattern_not_found_error(&name_pattern));
        }

        Self::targets_labelled_by_schema(
            collected.identities,
            supported_resource_types,
            &selector_input,
        )
    }

    /// Labels each handle with the canonical selector of its own schema.
    fn targets_labelled_by_schema(
        identities: Vec<ResourceHandle>,
        supported_resource_types: &[ResourceTypeDescriptor],
        selector_input: &str,
    ) -> Result<Vec<ResourceTarget>, CLIError> {
        let canonical_selectors_by_schema =
            Self::canonical_selectors_by_schema(supported_resource_types);

        identities
            .into_iter()
            .map(|handle| {
                let canonical_selector = Self::canonical_selector_for_schema(
                    &canonical_selectors_by_schema,
                    &handle.r#type,
                )?;
                Ok(Self::target_from_handle(
                    handle,
                    canonical_selector.clone(),
                    selector_input.to_owned(),
                ))
            })
            .collect()
    }

    /// An unmatched any-type selector has no single type to attribute; only
    /// `selector_input` is surfaced, so any descriptor serves as a placeholder.
    fn push_any_type_ignored_selector(
        ignored_selectors: &mut Vec<ResourceIgnoredSelector>,
        supported_resource_types: &[ResourceTypeDescriptor],
        selector_input: String,
    ) {
        let type_descriptor = supported_resource_types
            .first()
            .expect("at least one resource type must be supported")
            .clone();

        ignored_selectors.push(ResourceIgnoredSelector {
            type_descriptor,
            selector_input,
        });
    }

    /// Returns how many new targets count towards the expansion limit. A name
    /// matching one resource is no expansion; one matching several is.
    fn process_exact_item(
        selector: crate::resources::ResourceExactSelector,
        exact_results: &mut std::vec::IntoIter<Result<Vec<ResourceHandle>, GetResourceError>>,
        seen_target_keys: &mut HashSet<ResourceTargetKey>,
        targets: &mut Vec<ResourceTarget>,
        expanded_results: usize,
        ignored_selectors: &mut Vec<ResourceIgnoredSelector>,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<usize, CLIError> {
        match exact_results
            .next()
            .expect("Every exact selector must have a batch result")
        {
            Ok(handles) => {
                let is_expansion = handles.len() > 1;
                let new_targets = handles
                    .into_iter()
                    .filter(|handle| {
                        !seen_target_keys.contains(&Self::target_key_from_handle(handle))
                    })
                    .map(|handle| {
                        Self::target_from_handle(
                            handle,
                            selector.type_descriptor.canonical_selector.clone(),
                            selector.selector_input.clone(),
                        )
                    })
                    .collect::<Vec<_>>();

                if is_expansion {
                    Self::ensure_within_expansion_limit(
                        new_targets.len(),
                        expanded_results,
                        options,
                    )?;
                }
                let appended = Self::append_new_targets(targets, seen_target_keys, new_targets);
                Ok(if is_expansion { appended } else { 0 })
            }
            Err(GetResourceError::LookupProblem(
                ResourceLookupProblem::NameNotFound(_) | ResourceLookupProblem::IDNotFound(_),
            )) if options.ignore_not_found => {
                ignored_selectors.push(ResourceIgnoredSelector {
                    type_descriptor: selector.type_descriptor,
                    selector_input: selector.selector_input,
                });
                Ok(0)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Searches past `expected_count` when the name patterns match more
    /// resources, as a name does when not only live resources are visible.
    async fn search_all_handles(
        resource_facade: &dyn ResourceFacade,
        selectors: Vec<ResourceSelector>,
        owner: Option<&ResourceRef>,
        visibility: ResourceVisibility,
        expected_count: usize,
    ) -> Result<Vec<ResourceHandle>, CLIError> {
        let search = |limit| {
            resource_facade.search_handles(SearchResourcesRequest {
                owner: owner.cloned(),
                visibility,
                ..SearchResourcesRequest::new(
                    selectors.clone(),
                    PaginationOpts { limit, offset: 0 },
                )
            })
        };

        let mut response = search(expected_count).await?;
        if let Some(total_count) = response.total_count
            && total_count > response.items.len()
        {
            response = search(total_count).await?;
        }
        let mut handles = response.items;

        Self::select_as_name_lookup(resource_facade, visibility, &mut handles).await?;

        Ok(handles)
    }

    /// Keeps the handles the unfiltered lookup of their names finds, in its
    /// order: a search returns every match by time, while a lookup prefers the
    /// live resource and orders by the state of the deletion. So a filter only
    /// narrows what a name selects. Each type and name keeps the place of its
    /// first handle.
    async fn select_as_name_lookup(
        resource_facade: &dyn ResourceFacade,
        visibility: ResourceVisibility,
        handles: &mut Vec<ResourceHandle>,
    ) -> Result<(), CLIError> {
        let is_settled = match visibility {
            // A live resource is the only one under its name
            ResourceVisibility::Active => true,
            // Even a lone match is not selected if a live resource that the
            // filter leaves out holds the name
            ResourceVisibility::IncludeDeleting => handles.is_empty(),
            ResourceVisibility::IncludeDeleted | ResourceVisibility::DeletedOnly => {
                handles.len() < 2
            }
        };
        if is_settled {
            return Ok(());
        }

        let mut seen_names = HashSet::new();
        let refs = handles
            .iter()
            .filter(|handle| {
                seen_names.insert((handle.r#type.clone(), handle.name.to_ascii_lowercase()))
            })
            .map(|handle| ResourceRef {
                account: None,
                r#type: Some(handle.r#type.clone().into()),
                id: None,
                did: None,
                name: Some(handle.name.clone()),
            })
            .collect::<Vec<_>>();

        let positions = resource_facade
            .get_handles(refs, visibility)
            .await
            .map_err(CLIError::critical)?
            .successes
            .into_iter()
            .enumerate()
            .map(|(position, success)| (success.item.id, position))
            .collect::<HashMap<_, _>>();
        handles.retain(|handle| positions.contains_key(&handle.id));
        handles.sort_by_key(|handle| positions[&handle.id]);

        Ok(())
    }

    /// Keys by the lowercase name, keeping the order of the handles.
    fn group_handles_by_name(handles: Vec<ResourceHandle>) -> HashMap<String, Vec<ResourceHandle>> {
        let mut grouped = HashMap::<_, Vec<_>>::new();
        for handle in handles {
            grouped
                .entry(handle.name.to_ascii_lowercase())
                .or_default()
                .push(handle);
        }
        grouped
    }

    async fn collect_unique_bounded_identities<F, Fut>(
        remaining_limit: Option<usize>,
        error_limit: Option<usize>,
        seen_target_keys: &HashSet<ResourceTargetKey>,
        mut fetch_page: F,
    ) -> Result<CollectedUniqueIdentities, CLIError>
    where
        F: FnMut(PaginationOpts) -> Fut,
        Fut: Future<Output = Result<Vec<ResourceHandle>, CLIError>>,
    {
        let mut offset = 0;
        let mut items = Vec::new();
        let mut local_seen_target_keys = HashSet::new();
        let mut had_any_match = false;

        loop {
            let page_items = fetch_page(PaginationOpts {
                limit: RESOURCE_PAGE_SIZE,
                offset,
            })
            .await?;
            let fetched = page_items.len();
            had_any_match |= fetched > 0;

            for handle in page_items {
                let target_key = Self::target_key_from_handle(&handle);

                if seen_target_keys.contains(&target_key)
                    || !local_seen_target_keys.insert(target_key)
                {
                    continue;
                }

                items.push(handle);

                if let Some(limit) = remaining_limit
                    && items.len() > limit
                {
                    return Err(Self::max_expanded_results_exceeded_error(
                        error_limit.unwrap_or(limit),
                    ));
                }
            }

            if fetched < RESOURCE_PAGE_SIZE {
                break;
            }

            offset += fetched;
        }

        Ok(CollectedUniqueIdentities {
            identities: items,
            had_any_match,
        })
    }

    /// A search for `selectors` under the invocation's label filter and owner
    fn search_request(
        options: &ResourceSelectionResolutionOptions,
        selectors: Vec<ResourceSelector>,
        visibility: ResourceVisibility,
        pagination: PaginationOpts,
    ) -> SearchResourcesRequest {
        SearchResourcesRequest {
            owner: options.owner.clone(),
            visibility,
            ..SearchResourcesRequest::new(
                with_labels(selectors, options.label_filter.as_ref()),
                pagination,
            )
        }
    }

    fn remaining_expanded_results(
        expanded_results: usize,
        options: &ResourceSelectionResolutionOptions,
    ) -> Option<usize> {
        options
            .max_expanded_results
            .map(|max_expanded_results| max_expanded_results.saturating_sub(expanded_results))
    }

    fn ensure_within_expansion_limit(
        new_results: usize,
        expanded_results: usize,
        options: &ResourceSelectionResolutionOptions,
    ) -> Result<(), CLIError> {
        match options.max_expanded_results {
            Some(limit) if expanded_results + new_results > limit => {
                Err(Self::max_expanded_results_exceeded_error(limit))
            }
            Some(_) | None => Ok(()),
        }
    }

    fn max_expanded_results_exceeded_error(limit: usize) -> CLIError {
        CLIError::usage_error(format!(
            "Selection matched more than {limit} resources; refine selectors, pass --max-results \
             N, or pass --unbounded"
        ))
    }

    fn canonical_selectors_by_schema(
        resource_types: &[ResourceTypeDescriptor],
    ) -> CanonicalSelectorsBySchema<'_> {
        resource_types
            .iter()
            .map(|descriptor| (&descriptor.schema, &descriptor.canonical_selector))
            .collect()
    }

    fn name_pattern_not_found_error(
        type_descriptor: &ResourceTypeDescriptor,
        name_pattern: &str,
    ) -> CLIError {
        CLIError::usage_error(format!(
            "Pattern `{name_pattern}` did not match any {}",
            type_descriptor.canonical_selector
        ))
    }

    /// An exact ref that matched nothing is a *not-found*, not a pattern miss —
    /// even when no type was named. `%/my-vars` and `vs/my-vars` both name one
    /// resource, so they report the same shape; only a genuine pattern reports
    /// "did not match any".
    ///
    /// The type is deliberately absent from the message: an any-type ref
    /// searched every type, so there is no single type to blame.
    fn any_type_exact_selector_not_found_error(resource_ref: &ExactResourceRef) -> CLIError {
        CLIError::failure(match resource_ref {
            ExactResourceRef::ById(id) => ResourceLookupCliError::IDNotFound(*id),
            ExactResourceRef::ByName(name) => {
                ResourceLookupCliError::AnyTypeNameNotFound { name: name.clone() }
            }
        })
    }

    fn any_type_name_pattern_not_found_error(name_pattern: &str) -> CLIError {
        CLIError::usage_error(format!(
            "Pattern `{name_pattern}` did not match any resource of any type"
        ))
    }

    fn target_from_handle(
        handle: ResourceHandle,
        canonical_selector: ResourceSelectorName,
        selector_input: String,
    ) -> ResourceTarget {
        ResourceTarget {
            canonical_selector,
            schema: handle.r#type,
            id: handle.id,
            name: handle.name,
            account: handle.account,
            selector_input,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type ResourceTargetKey = (TypeUri, ResourceID);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type CanonicalSelectorsBySchema<'a> = HashMap<&'a TypeUri, &'a ResourceSelectorName>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct CollectedUniqueIdentities {
    identities: Vec<ResourceHandle>,
    had_any_match: bool,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Stamps the invocation's `-l` filter onto every selector.
///
/// The CLI's label filter narrows the whole invocation, which the facade
/// expresses as the same filter on each selector. Selectors are OR'd and one
/// selector's fields are a conjunction, so `(A ∧ L) ∨ (B ∧ L)` is exactly
/// `(A ∨ B) ∧ L` — the same query the retired call-level filter ran.
fn with_labels(
    selectors: Vec<ResourceSelector>,
    label_filter: Option<&kamu_resources::ResourceLabelFilterInput>,
) -> Vec<ResourceSelector> {
    let Some(label_filter) = label_filter else {
        return selectors;
    };

    selectors
        .into_iter()
        .map(|selector| ResourceSelector {
            labels: Some(label_filter.clone()),
            ..selector
        })
        .collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

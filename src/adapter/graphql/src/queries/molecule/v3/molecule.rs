// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use database_common::PaginationOpts;
use kamu_molecule_domain::{
    MoleculeConfig,
    MoleculeFindProjectError,
    MoleculeFindProjectUseCase,
    MoleculeGlobalActivity,
    MoleculeProjectListing,
    MoleculeSearchError,
    MoleculeSearchHitEntity,
    MoleculeSearchUseCase,
    MoleculeViewGlobalActivitiesError,
    MoleculeViewGlobalActivitiesUseCase,
    MoleculeViewProjectsError,
    MoleculeViewProjectsLatestFileActivityError,
    MoleculeViewProjectsLatestFileActivityUseCase,
    MoleculeViewProjectsMode,
    MoleculeViewProjectsUseCase,
};

use crate::molecule::molecule_subject;
use crate::prelude::*;
use crate::queries::molecule::v3::{
    MoleculeAccessLevelRuleInput,
    MoleculeActivityEvent,
    MoleculeActivityEventConnection,
    MoleculeAnnouncementEntry,
    MoleculeDataRoomEntry,
    MoleculeProject,
    MoleculeProjectActivityFilters,
    MoleculeProjectConnection,
    MoleculeProjectLatestFileActivity,
    MoleculeProjectLatestFileActivityConnection,
    MoleculeVersionedFileActivityEvent,
    OclId,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// NOTE: A top-level type already takes Molecule GQL name
pub struct MoleculeV3;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

impl MoleculeV3 {
    async fn get_molecule_projects_listing(
        ctx: &Context<'_>,
        pagination: Option<PaginationOpts>,
    ) -> Result<MoleculeProjectListing> {
        let molecule_subject = molecule_subject(ctx)?;

        let (view_projects_uc, molecule_config) =
            from_catalog_n!(ctx, dyn MoleculeViewProjectsUseCase, MoleculeConfig);

        let listing = view_projects_uc
            .execute(
                &molecule_subject,
                molecule_config.view_projects_mode(),
                pagination,
            )
            .await
            .map_err(|e| match e {
                MoleculeViewProjectsError::NoProjectsDataset(e) => GqlError::Gql(e.into()),
                MoleculeViewProjectsError::Access(e) => GqlError::Access(e),
                e @ MoleculeViewProjectsError::Internal(_) => e.int_err().into(),
            })?;

        Ok(listing)
    }

    async fn get_molecule_projects_mapping(
        molecule_subject: &kamu_accounts::AccountHandle,
        molecule_view_projects_uc: &dyn MoleculeViewProjectsUseCase,
        mode: MoleculeViewProjectsMode,
    ) -> Result<HashMap<kamu_molecule_domain::OclId, Arc<MoleculeProject>>, GqlError> {
        let listing = molecule_view_projects_uc
            .execute(molecule_subject, mode, None)
            .await
            .map_err(|e| -> GqlError {
                use MoleculeViewProjectsError as E;
                match e {
                    E::Access(e) => e.into(),
                    E::NoProjectsDataset(_) | E::Internal(_) => e.int_err().into(),
                }
            })?;

        let map = listing
            .list
            .into_iter()
            .map(|project| {
                (
                    project.ocl_id.clone(),
                    Arc::new(MoleculeProject::new(project)),
                )
            })
            .collect();

        Ok(map)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[common_macros::method_names_consts(const_value_prefix = "Gql::")]
#[Object]
impl MoleculeV3 {
    const DEFAULT_PROJECTS_PER_PAGE: usize = 15;
    const DEFAULT_ACTIVITY_EVENTS_PER_PAGE: usize = 15;
    const DEFAULT_SEARCH_RESULTS_PER_PAGE: usize = 15;
    const DEFAULT_PROJECTS_LATEST_FILE_ACTIVITY_PER_PAGE: usize = 15;

    /// Looks up the project
    #[tracing::instrument(level = "info", name = MoleculeV3_project, skip_all, fields(?ocl_id))]
    async fn project(
        &self,
        ctx: &Context<'_>,
        ocl_id: OclId<'_>,
    ) -> Result<Option<MoleculeProject>> {
        let molecule_subject = molecule_subject(ctx)?;

        let (find_project_uc, molecule_config) =
            from_catalog_n!(ctx, dyn MoleculeFindProjectUseCase, MoleculeConfig);

        let maybe_project_entity = find_project_uc
            .execute(
                &molecule_subject,
                molecule_config.view_projects_mode(),
                ocl_id.into(),
            )
            .await
            .map_err(|e| match e {
                MoleculeFindProjectError::NoProjectsDataset(e) => GqlError::Gql(e.into()),
                MoleculeFindProjectError::Access(e) => GqlError::Access(e),
                e @ MoleculeFindProjectError::Internal(_) => e.int_err().into(),
            })?;

        Ok(maybe_project_entity.map(MoleculeProject::new))
    }

    /// List the registered projects
    #[tracing::instrument(level = "info", name = MoleculeV3_projects, skip_all)]
    async fn projects(
        &self,
        ctx: &Context<'_>,
        page: Option<usize>,
        per_page: Option<usize>,
    ) -> Result<MoleculeProjectConnection> {
        let page = page.unwrap_or(0);
        let per_page = per_page.unwrap_or(Self::DEFAULT_PROJECTS_PER_PAGE);

        let listing = Self::get_molecule_projects_listing(
            ctx,
            Some(PaginationOpts {
                offset: page * per_page,
                limit: per_page,
            }),
        )
        .await?;

        let nodes = listing.list.into_iter().map(MoleculeProject::new).collect();

        Ok(MoleculeProjectConnection::new(
            nodes,
            page,
            per_page,
            listing.total_count,
        ))
    }

    /// Time of each project's latest data room file activity: a file added,
    /// updated, moved or removed, or its metadata changed. Announcements are
    /// not counted.
    ///
    /// `oclIds` omitted or null: all enabled projects, ordered by `oclId`. An
    /// empty list returns an empty page. With a list, results keep its order;
    /// unknown and disabled projects and repeated IDs are left out.
    #[tracing::instrument(level = "info", name = MoleculeV3_projects_latest_file_activity, skip_all, fields(?page, ?per_page))]
    async fn projects_latest_file_activity(
        &self,
        ctx: &Context<'_>,
        ocl_ids: Option<Vec<OclId<'static>>>,
        page: Option<usize>,
        per_page: Option<usize>,
    ) -> Result<MoleculeProjectLatestFileActivityConnection> {
        let page = page.unwrap_or(0);
        let per_page = per_page.unwrap_or(Self::DEFAULT_PROJECTS_LATEST_FILE_ACTIVITY_PER_PAGE);
        let pagination = PaginationOpts::from_page(page, per_page);

        let molecule_subject = molecule_subject(ctx)?;

        let (view_projects_uc, view_latest_file_activity_uc, molecule_config) = from_catalog_n!(
            ctx,
            dyn MoleculeViewProjectsUseCase,
            dyn MoleculeViewProjectsLatestFileActivityUseCase,
            MoleculeConfig
        );

        // Resolve the enabled projects: the given ones in their order, or all of
        // them by OCL ID
        let projects_mapping = Self::get_molecule_projects_mapping(
            &molecule_subject,
            view_projects_uc.as_ref(),
            molecule_config.view_projects_mode(),
        )
        .await?;

        let ocl_ids = if let Some(ocl_ids) = ocl_ids {
            let mut seen_ocl_ids = HashSet::new();
            ocl_ids
                .into_iter()
                .map(kamu_molecule_domain::OclId::from)
                .filter(|ocl_id| {
                    projects_mapping.contains_key(ocl_id) && seen_ocl_ids.insert(ocl_id.clone())
                })
                .collect::<Vec<_>>()
        } else {
            let mut ocl_ids = projects_mapping.into_keys().collect::<Vec<_>>();
            ocl_ids.sort_by(|a, b| a.as_ref().cmp(b.as_ref()));
            ocl_ids
        };

        let total_count = ocl_ids.len();
        let page_ocl_ids = ocl_ids
            .into_iter()
            .skip(pagination.offset)
            .take(pagination.limit)
            .collect::<Vec<_>>();

        let mut latest_event_times = view_latest_file_activity_uc
            .execute(
                &molecule_subject,
                molecule_config.view_global_activities_mode(),
                &page_ocl_ids,
            )
            .await
            .map_err(|e| -> GqlError {
                use MoleculeViewProjectsLatestFileActivityError as E;
                match e {
                    E::Access(e) => e.into(),
                    E::Internal(_) => e.int_err().into(),
                }
            })?;

        let nodes = page_ocl_ids
            .into_iter()
            .map(|ocl_id| MoleculeProjectLatestFileActivity {
                latest_event_time: latest_event_times.remove(&ocl_id),
                ocl_id: ocl_id.into(),
            })
            .collect();

        Ok(MoleculeProjectLatestFileActivityConnection::new(
            nodes,
            page,
            per_page,
            total_count,
        ))
    }

    /// Latest activity events across all projects in reverse chronological
    /// order
    #[tracing::instrument(level = "info", name = MoleculeV3_activity, skip_all)]
    async fn activity(
        &self,
        ctx: &Context<'_>,
        page: Option<usize>,
        per_page: Option<usize>,
        filters: Option<MoleculeProjectActivityFilters>,
    ) -> Result<MoleculeActivityEventConnection> {
        let molecule_subject = molecule_subject(ctx)?;

        let (view_global_activities_uc, molecule_view_projects_uc, molecule_config) = from_catalog_n!(
            ctx,
            dyn MoleculeViewGlobalActivitiesUseCase,
            dyn MoleculeViewProjectsUseCase,
            MoleculeConfig
        );

        let page = page.unwrap_or(0);
        let per_page = per_page.unwrap_or(Self::DEFAULT_ACTIVITY_EVENTS_PER_PAGE);

        let listing = view_global_activities_uc
            .execute(
                &molecule_subject,
                molecule_config.view_global_activities_mode(),
                filters.map(Into::into),
                Some(PaginationOpts::from_page(page, per_page)),
            )
            .await
            .map_err(|e| -> GqlError {
                use MoleculeViewGlobalActivitiesError as E;
                match e {
                    E::Access(e) => e.into(),
                    E::Internal(_) => e.int_err().into(),
                }
            })?;

        let projects_mapping = Self::get_molecule_projects_mapping(
            &molecule_subject,
            molecule_view_projects_uc.as_ref(),
            molecule_config.view_projects_mode(),
        )
        .await?;

        let nodes = listing
            .list
            .into_iter()
            .filter_map(|activity| {
                let ocl_id = activity.ocl_id();
                if let Some(project) = projects_mapping.get(ocl_id) {
                    Some((activity, project))
                } else {
                    tracing::warn!(
                        "Project [{ocl_id}] not found for activity, skipping the activity event"
                    );
                    None
                }
            })
            .map(|(activity, project)| match activity {
                MoleculeGlobalActivity::DataRoomActivity(data_room_activity_entity) => {
                    MoleculeActivityEvent::VersionedFile(
                        MoleculeVersionedFileActivityEvent::from_data_room_activity(
                            project,
                            data_room_activity_entity,
                        ),
                    )
                }
                MoleculeGlobalActivity::Announcement(announcement_activity_entity) => {
                    let entry = MoleculeAnnouncementEntry::new_from_global_announcement(
                        project,
                        announcement_activity_entity,
                    );
                    MoleculeActivityEvent::announcement(entry)
                }
            })
            .collect();

        Ok(MoleculeActivityEventConnection::new(nodes, page, per_page))
    }

    /// Performs a semantic search
    /// Using `filters` parameters, a search can be narrowed down to:
    /// - a specific set of projects
    /// - specific categories and tags
    /// - only returning files or announcements
    #[tracing::instrument(level = "info", name = MoleculeV3_search, skip_all)]
    async fn search(
        &self,
        ctx: &Context<'_>,
        prompt: String,
        filters: Option<MoleculeSemanticSearchFilters>,
        page: Option<usize>,
        per_page: Option<usize>,
        #[graphql(visible = false)] explain: Option<bool>,
    ) -> Result<MoleculeSemanticSearchHitConnection> {
        let molecule_subject = molecule_subject(ctx)?;

        let (search_uc, molecule_view_projects_uc, molecule_config) = from_catalog_n!(
            ctx,
            dyn MoleculeSearchUseCase,
            dyn MoleculeViewProjectsUseCase,
            MoleculeConfig
        );

        let page = page.unwrap_or(0);
        let per_page = per_page.unwrap_or(Self::DEFAULT_SEARCH_RESULTS_PER_PAGE);

        let listing = search_uc
            .execute(
                &molecule_subject,
                molecule_config.search_mode(),
                prompt.as_str(),
                filters.map(Into::into),
                PaginationOpts::from_page(page, per_page),
                explain.unwrap_or(false),
            )
            .await
            .map_err(|e| -> GqlError {
                use MoleculeSearchError as E;
                match e {
                    E::Access(e) => e.into(),
                    E::Internal(_) => e.int_err().into(),
                }
            })?;

        let projects_mapping = Self::get_molecule_projects_mapping(
            &molecule_subject,
            molecule_view_projects_uc.as_ref(),
            molecule_config.view_projects_mode(),
        )
        .await?;

        let nodes = listing
            .list
            .into_iter()
            .filter_map(|search_hit| {
                let ocl_id = search_hit.entity.ocl_id();
                if let Some(project) = projects_mapping.get(ocl_id) {
                    Some((search_hit, project))
                } else {
                    tracing::warn!("Project [{ocl_id}] not found, skipping the search hit");
                    None
                }
            })
            .map(|(search_hit, project)| match search_hit.entity {
                MoleculeSearchHitEntity::DataRoomActivity(data_room_activity) => {
                    let entry = MoleculeDataRoomEntry::new_from_data_room_activity_entity(
                        project,
                        data_room_activity,
                    );
                    MoleculeSemanticSearchHit::data_room_entry(
                        entry,
                        search_hit.score,
                        search_hit.explanation,
                    )
                }
                MoleculeSearchHitEntity::Announcement(announcement) => {
                    let entry = MoleculeAnnouncementEntry::new_from_global_announcement(
                        project,
                        announcement,
                    );
                    MoleculeSemanticSearchHit::announcement(
                        entry,
                        search_hit.score,
                        search_hit.explanation,
                    )
                }
            })
            .collect();

        Ok(MoleculeSemanticSearchHitConnection::new(
            nodes,
            page,
            per_page,
            listing.total_count,
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(InputObject)]
pub struct MoleculeSemanticSearchFilters {
    by_ocl_ids: Option<Vec<String>>,
    by_tags: Option<Vec<String>>,
    by_categories: Option<Vec<String>>,
    by_access_levels: Option<Vec<String>>,
    by_access_level_rules: Option<Vec<MoleculeAccessLevelRuleInput>>,
    by_kinds: Option<Vec<MoleculeSearchEntityKindInput>>,
}

impl From<MoleculeSemanticSearchFilters> for kamu_molecule_domain::MoleculeSearchFilters {
    fn from(value: MoleculeSemanticSearchFilters) -> Self {
        kamu_molecule_domain::MoleculeSearchFilters {
            by_ocl_ids: value.by_ocl_ids,
            by_tags: value.by_tags,
            by_categories: value.by_categories,
            by_access_levels: value.by_access_levels,
            by_access_level_rules: value
                .by_access_level_rules
                .map(|rules| rules.into_iter().map(Into::into).collect::<Vec<_>>()),
            by_kinds: value
                .by_kinds
                .map(|kinds| kinds.into_iter().map(Into::into).collect()),
        }
    }
}

/// Kind of entity to search for
#[derive(Enum, Clone, Copy, Debug, Eq, PartialEq)]
pub enum MoleculeSearchEntityKindInput {
    /// Data room files, in their current state
    File,
    /// Announcements
    Announcement,
}

impl From<MoleculeSearchEntityKindInput> for kamu_molecule_domain::MoleculeSearchEntityKind {
    fn from(value: MoleculeSearchEntityKindInput) -> Self {
        use MoleculeSearchEntityKindInput as Gql;
        use kamu_molecule_domain::MoleculeSearchEntityKind as Domain;

        match value {
            Gql::File => Domain::DataRoomActivity,
            Gql::Announcement => Domain::Announcement,
        }
    }
}

#[derive(Union)]
pub enum MoleculeSemanticSearchHit {
    DataRoomEntry(MoleculeSemanticSearchFoundDataRoomEntry),
    Announcement(MoleculeSemanticSearchFoundAnnouncement),
}

impl MoleculeSemanticSearchHit {
    pub fn announcement(
        announcement: MoleculeAnnouncementEntry,
        score: Option<f64>,
        explanation: Option<serde_json::Value>,
    ) -> Self {
        Self::Announcement(MoleculeSemanticSearchFoundAnnouncement {
            announcement,
            score,
            explanation,
        })
    }

    pub fn data_room_entry(
        entry: MoleculeDataRoomEntry,
        score: Option<f64>,
        explanation: Option<serde_json::Value>,
    ) -> Self {
        Self::DataRoomEntry(MoleculeSemanticSearchFoundDataRoomEntry {
            entry,
            score,
            explanation,
        })
    }
}

#[derive(SimpleObject)]
pub struct MoleculeSemanticSearchFoundDataRoomEntry {
    pub entry: MoleculeDataRoomEntry,
    #[graphql(visible = false)]
    pub score: Option<f64>,
    #[graphql(visible = false)]
    pub explanation: Option<serde_json::Value>,
}

#[derive(SimpleObject)]
pub struct MoleculeSemanticSearchFoundAnnouncement {
    pub announcement: MoleculeAnnouncementEntry,
    #[graphql(visible = false)]
    pub score: Option<f64>,
    #[graphql(visible = false)]
    pub explanation: Option<serde_json::Value>,
}

page_based_connection!(
    MoleculeSemanticSearchHit,
    MoleculeSemanticSearchHitConnection,
    MoleculeSemanticSearchHitEdge
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

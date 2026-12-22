// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use database_common::PaginationOpts;
use file_utils::MediaType;
use kamu_datasets::FileVersion;
use kamu_molecule_domain::{
    MoleculeActivitiesFilters,
    MoleculeConfig,
    MoleculeDataRoomActivity,
    MoleculeFindDataRoomEntryError,
    MoleculeFindDataRoomEntryUseCase,
    MoleculeProjectActivity,
    MoleculeViewDataRoomActivitiesError,
    MoleculeViewDataRoomEntriesError,
    MoleculeViewDataRoomEntriesMode,
    MoleculeViewDataRoomEntriesUseCase,
    MoleculeViewProjectActivitiesUseCase,
};

use crate::molecule::molecule_subject;
use crate::prelude::*;
use crate::queries::Dataset;
use crate::queries::molecule::v3::{
    MoleculeAccessLevel,
    MoleculeAccessLevelRuleInput,
    MoleculeCategory,
    MoleculeChangeBy,
    MoleculeDataRoomEntryActivityEvent,
    MoleculeDataRoomEntryActivityEventConnection,
    MoleculeProject,
    MoleculeTag,
    MoleculeVersionedFile,
    MoleculeVersionedFileActivityEvent,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// MoleculeDataRoom
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct MoleculeDataRoom {
    pub dataset: Dataset,
    pub project: Arc<MoleculeProject>,
}

#[common_macros::method_names_consts(const_value_prefix = "Gql::")]
#[Object]
impl MoleculeDataRoom {
    /// Access the underlying core Dataset
    async fn dataset(&self) -> &Dataset {
        &self.dataset
    }

    #[expect(
        clippy::unused_async,
        reason = "async-graphql resolvers are async by framework contract"
    )]
    async fn latest(&self) -> Result<MoleculeDataRoomProjection<'_>> {
        Ok(MoleculeDataRoomProjection {
            project: &self.project,
            as_of: None,
        })
    }

    #[expect(
        clippy::unused_async,
        reason = "async-graphql resolvers are async by framework contract"
    )]
    async fn as_of(
        &self,
        block_hash: Multihash<'static>,
    ) -> Result<MoleculeDataRoomProjection<'_>> {
        Ok(MoleculeDataRoomProjection {
            project: &self.project,
            as_of: Some(block_hash.into()),
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct MoleculeDataRoomProjection<'a> {
    project: &'a Arc<MoleculeProject>,
    as_of: Option<odf::Multihash>,
}

#[common_macros::method_names_consts(const_value_prefix = "Gql::")]
#[Object]
impl MoleculeDataRoomProjection<'_> {
    const DEFAULT_ENTRIES_PER_PAGE: usize = 100;

    async fn entries(
        &self,
        ctx: &Context<'_>,
        path_prefix: Option<CollectionPathV2<'static>>,
        max_depth: Option<usize>,
        page: Option<usize>,
        per_page: Option<usize>,
        filters: Option<MoleculeDataRoomEntriesFilters>,
    ) -> Result<MoleculeDataRoomEntryConnection> {
        // TODO: enforce max per_page limit
        let per_page = per_page.unwrap_or(Self::DEFAULT_ENTRIES_PER_PAGE);
        let page = page.unwrap_or(0);

        let view_data_room_entries_uc =
            from_catalog_n!(ctx, dyn MoleculeViewDataRoomEntriesUseCase);

        let molecule_config = from_catalog_n!(ctx, MoleculeConfig);
        let molecule_subject = molecule_subject(ctx)?;

        let molecule_entries_listing = view_data_room_entries_uc
            .execute(
                &molecule_subject,
                &self.project.entity,
                match self.as_of {
                    Some(ref hash) => MoleculeViewDataRoomEntriesMode::Historical(hash.clone()),
                    None => molecule_config.view_data_room_entries_mode(),
                },
                path_prefix.map(|p| p.into_v1_scalar().into()),
                max_depth,
                filters.map(Into::into),
                Some(PaginationOpts {
                    limit: per_page,
                    offset: page * per_page,
                }),
            )
            .await
            .map_err(|e| -> GqlError {
                use MoleculeViewDataRoomEntriesError as E;
                match e {
                    E::Access(e) => e.into(),
                    E::Internal(_) => e.int_err().into(),
                }
            })?;

        let api_entry_nodes = molecule_entries_listing
            .list
            .into_iter()
            .map(|e| {
                MoleculeDataRoomEntry::new_from_data_room_entry(
                    self.project,
                    e,
                    self.as_of.is_none(),
                )
            })
            .collect::<Vec<_>>();

        Ok(MoleculeDataRoomEntryConnection::new(
            api_entry_nodes,
            page,
            per_page,
            molecule_entries_listing.total_count,
        ))
    }

    async fn entry(
        &self,
        ctx: &Context<'_>,
        path: CollectionPathV2<'static>,
    ) -> Result<Option<MoleculeDataRoomEntry>> {
        let find_data_room_entry_uc = from_catalog_n!(ctx, dyn MoleculeFindDataRoomEntryUseCase);

        let maybe_entry = find_data_room_entry_uc
            .execute_find_by_path(
                &self.project.entity,
                self.as_of.clone(),
                path.into_v1_scalar().into(),
            )
            .await
            .map_err(|e| match e {
                MoleculeFindDataRoomEntryError::Access(e) => GqlError::Access(e),
                MoleculeFindDataRoomEntryError::Internal(e) => e.int_err().into(),
            })?;

        let maybe_api_entry = maybe_entry.map(|e| {
            MoleculeDataRoomEntry::new_from_data_room_entry(self.project, e, self.as_of.is_none())
        });

        Ok(maybe_api_entry)
    }

    /// Entry that links the file dataset in this data room version; null
    /// once the file is removed. History of removed files is available via
    /// `MoleculeProject.activity(filters: { byRefs })`
    async fn entry_by_ref(
        &self,
        ctx: &Context<'_>,
        #[graphql(name = "ref")] reference: DatasetDid<'static>,
    ) -> Result<Option<MoleculeDataRoomEntry>> {
        let find_data_room_entry_uc = from_catalog_n!(ctx, dyn MoleculeFindDataRoomEntryUseCase);

        let maybe_entry = find_data_room_entry_uc
            .execute_find_by_ref(&self.project.entity, self.as_of.clone(), reference.as_ref())
            .await
            .map_err(|e| match e {
                MoleculeFindDataRoomEntryError::Access(e) => GqlError::Access(e),
                MoleculeFindDataRoomEntryError::Internal(e) => e.int_err().into(),
            })?;

        let maybe_api_entry = maybe_entry.map(|e| {
            MoleculeDataRoomEntry::new_from_data_room_entry(self.project, e, self.as_of.is_none())
        });

        Ok(maybe_api_entry)
    }

    /// Entries that link the file datasets in this data room version, in the
    /// order of `refs`; removed files are left out. History of removed files
    /// is available via `MoleculeProject.activity(filters: { byRefs })`
    async fn entries_by_refs(
        &self,
        ctx: &Context<'_>,
        refs: Vec<DatasetDid<'static>>,
    ) -> Result<Vec<MoleculeDataRoomEntry>> {
        let find_data_room_entry_uc = from_catalog_n!(ctx, dyn MoleculeFindDataRoomEntryUseCase);

        let odf_refs = refs.iter().map(AsRef::as_ref).collect::<Vec<_>>();

        let lookup = find_data_room_entry_uc
            .execute_find_by_refs(&self.project.entity, self.as_of.clone(), &odf_refs, None)
            .await
            .map_err(|e| match e {
                MoleculeFindDataRoomEntryError::Access(e) => GqlError::Access(e),
                MoleculeFindDataRoomEntryError::Internal(e) => e.int_err().into(),
            })?;

        let api_entries = lookup
            .found
            .into_iter()
            .map(|e| {
                MoleculeDataRoomEntry::new_from_data_room_entry(
                    self.project,
                    e,
                    self.as_of.is_none(),
                )
            })
            .collect();

        Ok(api_entries)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(InputObject)]
pub struct MoleculeDataRoomEntriesFilters {
    by_tags: Option<Vec<MoleculeTag>>,
    by_categories: Option<Vec<MoleculeCategory>>,
    by_access_levels: Option<Vec<MoleculeAccessLevel>>,
    by_access_level_rules: Option<Vec<MoleculeAccessLevelRuleInput>>,
}

impl From<MoleculeDataRoomEntriesFilters> for kamu_molecule_domain::MoleculeDataRoomEntriesFilters {
    fn from(value: MoleculeDataRoomEntriesFilters) -> Self {
        Self {
            by_tags: value.by_tags,
            by_categories: value.by_categories,
            by_access_levels: value.by_access_levels,
            by_access_level_rules: value
                .by_access_level_rules
                .map(|rules| rules.into_iter().map(Into::into).collect()),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// MoleculeDataRoomEntry
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct MoleculeDataRoomEntry {
    pub entity: kamu_molecule_domain::MoleculeDataRoomEntry,
    project: Arc<MoleculeProject>,
    is_latest_data_room_entry: bool,
}

impl MoleculeDataRoomEntry {
    pub fn new_from_data_room_entry(
        project: &Arc<MoleculeProject>,
        data_room_entry: kamu_molecule_domain::MoleculeDataRoomEntry,
        is_latest_data_room_entry: bool,
    ) -> Self {
        Self {
            entity: data_room_entry,
            project: project.clone(),
            is_latest_data_room_entry,
        }
    }

    pub fn new_from_data_room_activity_entity(
        project: &Arc<MoleculeProject>,
        activity_entity: MoleculeDataRoomActivity,
    ) -> Self {
        let entity = kamu_molecule_domain::MoleculeDataRoomEntry {
            system_time: activity_entity.system_time,
            event_time: activity_entity.event_time,
            path: activity_entity.path,
            reference: activity_entity.r#ref,
            denormalized_latest_file_info:
                kamu_molecule_domain::MoleculeDenormalizeFileToDataRoom {
                    version: activity_entity.version,
                    content_type: activity_entity
                        .content_type
                        .unwrap_or_else(|| MediaType::OCTET_STREAM.to_owned()),
                    content_length: activity_entity.content_length,
                    content_hash: activity_entity.content_hash,
                    access_level: activity_entity.access_level,
                    change_by: activity_entity.change_by,
                    description: activity_entity.description,
                    categories: activity_entity.categories,
                    tags: activity_entity.tags,
                },
        };

        Self {
            entity,
            project: project.clone(),
            is_latest_data_room_entry: false,
        }
    }
}

#[common_macros::method_names_consts(const_value_prefix = "Gql::")]
#[Object]
impl MoleculeDataRoomEntry {
    const DEFAULT_ACTIVITY_EVENTS_PER_PAGE: usize = 15;

    /// Backlink to the project
    async fn project(&self) -> &MoleculeProject {
        self.project.as_ref()
    }

    /// Access the linked core Dataset
    async fn as_dataset(&self, ctx: &Context<'_>) -> Result<Option<Dataset>> {
        Dataset::try_from_ref(ctx, &self.entity.reference.as_local_ref()).await
    }

    async fn system_time(&self) -> DateTime<Utc> {
        self.entity.system_time
    }

    async fn event_time(&self) -> DateTime<Utc> {
        self.entity.event_time
    }

    async fn path(&self) -> CollectionPathV2<'_> {
        CollectionPathV2::from(&self.entity.path)
    }

    #[graphql(name = "ref")]
    async fn reference(&self) -> DatasetDid<'_> {
        DatasetDid::from(&self.entity.reference)
    }

    // TODO: Do we need these fields here? -->
    async fn change_by(&self) -> &MoleculeChangeBy {
        &self.entity.denormalized_latest_file_info.change_by
    }

    async fn access_level(&self) -> &MoleculeAccessLevel {
        &self.entity.denormalized_latest_file_info.access_level
    }
    // <--

    #[expect(
        clippy::unused_async,
        reason = "async-graphql resolvers are async by framework contract"
    )]
    async fn as_versioned_file(&self) -> Result<MoleculeVersionedFile<'_>> {
        Ok(MoleculeVersionedFile::new(
            Cow::Borrowed(&self.entity),
            self.is_latest_data_room_entry,
        ))
    }

    /// Activity events of this entry in reverse chronological order, including
    /// moves and renames
    #[tracing::instrument(level = "info", name = MoleculeDataRoomEntry_activity, skip_all)]
    async fn activity(
        &self,
        ctx: &Context<'_>,
        page: Option<usize>,
        per_page: Option<usize>,
    ) -> Result<MoleculeDataRoomEntryActivityEventConnection> {
        let page = page.unwrap_or(0);
        let per_page = per_page.unwrap_or(Self::DEFAULT_ACTIVITY_EVENTS_PER_PAGE);

        let view_project_activities_uc =
            from_catalog_n!(ctx, dyn MoleculeViewProjectActivitiesUseCase);

        let molecule_config = from_catalog_n!(ctx, MoleculeConfig);
        let molecule_subject = molecule_subject(ctx)?;

        let listing = view_project_activities_uc
            .execute(
                &molecule_subject,
                &self.project.entity,
                molecule_config.view_project_activities_mode(),
                Some(MoleculeActivitiesFilters {
                    by_tags: None,
                    by_categories: None,
                    by_access_levels: None,
                    by_access_level_rules: None,
                    by_kinds: None,
                    by_refs: Some(vec![self.entity.reference.clone()]),
                }),
                Some(PaginationOpts {
                    limit: per_page,
                    offset: page * per_page,
                }),
            )
            .await
            .map_err(|e| {
                use MoleculeViewDataRoomActivitiesError as E;
                match e {
                    E::Access(e) => GqlError::Access(e),
                    E::Internal(_) => e.int_err().into(),
                }
            })?;

        let nodes = listing
            .list
            .into_iter()
            .map(|activity| match activity {
                MoleculeProjectActivity::DataRoomActivity(data_room_activity) => {
                    Ok(MoleculeDataRoomEntryActivityEvent::VersionedFile(
                        MoleculeVersionedFileActivityEvent::from_data_room_activity(
                            &self.project,
                            data_room_activity,
                        ),
                    ))
                }
                MoleculeProjectActivity::Announcement(_) => Err(InternalError::new(
                    "Announcement in the activity of a data room entry",
                )
                .into()),
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(MoleculeDataRoomEntryActivityEventConnection::new(
            nodes, page, per_page,
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

page_based_connection!(
    MoleculeDataRoomEntry,
    MoleculeDataRoomEntryConnection,
    MoleculeDataRoomEntryEdge
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// These fields are stored as extra columns in data room collection
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct MoleculeDenormalizeFileToDataRoom {
    pub version: FileVersion,
    pub content_type: MediaType,
    pub content_length: usize,
    pub content_hash: odf::Multihash,

    #[serde(rename = "molecule_access_level")]
    pub access_level: MoleculeAccessLevel,
    #[serde(rename = "molecule_change_by")]
    pub change_by: MoleculeChangeBy,
    pub description: Option<String>,
    pub categories: Vec<MoleculeCategory>,
    pub tags: Vec<MoleculeTag>,
}

impl From<kamu_molecule_domain::MoleculeDenormalizeFileToDataRoom>
    for MoleculeDenormalizeFileToDataRoom
{
    fn from(denorm: kamu_molecule_domain::MoleculeDenormalizeFileToDataRoom) -> Self {
        Self {
            version: denorm.version,
            content_type: denorm.content_type,
            content_length: denorm.content_length,
            content_hash: denorm.content_hash,
            access_level: denorm.access_level,
            change_by: denorm.change_by,
            description: denorm.description,
            categories: denorm.categories,
            tags: denorm.tags,
        }
    }
}

impl From<MoleculeDenormalizeFileToDataRoom>
    for kamu_molecule_domain::MoleculeDenormalizeFileToDataRoom
{
    fn from(denorm: MoleculeDenormalizeFileToDataRoom) -> Self {
        Self {
            version: denorm.version,
            content_type: denorm.content_type,
            content_length: denorm.content_length,
            content_hash: denorm.content_hash,
            access_level: denorm.access_level,
            change_by: denorm.change_by,
            description: denorm.description,
            categories: denorm.categories,
            tags: denorm.tags,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

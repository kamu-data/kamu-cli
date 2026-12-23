// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::Arc;

use internal_error::{InternalError, ResultIntoInternal};
use kamu_search::*;

use crate::es_helpers::ElasticsearchHighlightExtractor;
use crate::{ElasticsearchClientConfig, ElasticsearchRepositoryConfig, es_client, es_helpers};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const MULTI_MATCH_BEST_FIELDS_TIE_BREAKER: f32 = 0.2;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct ElasticsearchRepository {
    client_config: Arc<ElasticsearchClientConfig>,
    repo_config: Arc<ElasticsearchRepositoryConfig>,
    client: tokio::sync::OnceCell<Arc<es_client::ElasticsearchClient>>,
    state: std::sync::RwLock<State>,
}

#[derive(Default)]
struct State {
    registered_schemas: HashMap<SearchEntitySchemaName, Arc<SearchEntitySchema>>,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component(pub)]
#[dill::scope(dill::Singleton)]
#[dill::interface(dyn SearchRepository)]
impl ElasticsearchRepository {
    pub fn new(
        client_config: Arc<ElasticsearchClientConfig>,
        repo_config: Arc<ElasticsearchRepositoryConfig>,
    ) -> Self {
        Self {
            client_config,
            repo_config,
            client: tokio::sync::OnceCell::new(),
            state: std::sync::RwLock::new(State::default()),
        }
    }

    pub fn with_predefined_client(
        client_config: Arc<ElasticsearchClientConfig>,
        repo_config: Arc<ElasticsearchRepositoryConfig>,
        client: Arc<es_client::ElasticsearchClient>,
    ) -> Self {
        Self {
            client_config,
            repo_config,
            client: tokio::sync::OnceCell::from(client),
            state: std::sync::RwLock::new(State::default()),
        }
    }

    async fn es_client(&self) -> Result<&es_client::ElasticsearchClient, InternalError> {
        let client = self
            .client
            .get_or_try_init(async || {
                let client =
                    es_client::ElasticsearchClient::init(self.client_config.as_ref()).int_err()?;
                Ok::<_, InternalError>(Arc::new(client))
            })
            .await
            .int_err()?;
        Ok(client)
    }

    fn resolve_read_index_alias(
        &self,
        client: &es_client::ElasticsearchClient,
        schema_name: SearchEntitySchemaName,
    ) -> Result<String, InternalError> {
        let state = self.state.read().unwrap();
        let Some(schema) = state.registered_schemas.get(&schema_name) else {
            return Err(InternalError::new(format!(
                "Entity schema '{schema_name}' is not registered in the search repository",
            )));
        };

        let entity_index = es_helpers::ElasticsearchVersionedEntityIndex::new(
            client,
            &self.repo_config,
            schema.schema_name,
            schema.version,
        );
        Ok(entity_index.alias_name())
    }

    fn resolve_writable_index_name(
        &self,
        client: &es_client::ElasticsearchClient,
        schema_name: SearchEntitySchemaName,
    ) -> Result<String, InternalError> {
        let state = self.state.read().unwrap();
        let Some(schema) = state.registered_schemas.get(&schema_name) else {
            return Err(InternalError::new(format!(
                "Entity schema '{schema_name}' is not registered in the search repository",
            )));
        };

        let entity_index = es_helpers::ElasticsearchVersionedEntityIndex::new(
            client,
            &self.repo_config,
            schema.schema_name,
            schema.version,
        );
        Ok(entity_index.index_name())
    }

    fn resolve_entity_schemas(
        &self,
        schema_names: &[SearchEntitySchemaName],
    ) -> Result<Vec<Arc<SearchEntitySchema>>, InternalError> {
        let state = self.state.read().unwrap();
        let mut schemas = Vec::new();
        if schema_names.is_empty() {
            // If no schema_names specified, use all registered schemas
            for schema in state.registered_schemas.values() {
                schemas.push(Arc::clone(schema));
            }
        } else {
            for schema_name in schema_names {
                let Some(schema) = state.registered_schemas.get(schema_name) else {
                    return Err(InternalError::new(format!(
                        "Entity schema '{schema_name}' is not registered in the search repository",
                    )));
                };
                schemas.push(Arc::clone(schema));
            }
        }
        Ok(schemas)
    }

    fn resolve_read_index_aliases(
        &self,
        client: &es_client::ElasticsearchClient,
        entity_schemas: &[Arc<SearchEntitySchema>],
    ) -> Result<Vec<String>, InternalError> {
        assert!(!entity_schemas.is_empty());

        entity_schemas
            .iter()
            .map(|schema| self.resolve_read_index_alias(client, schema.schema_name))
            .collect()
    }

    fn map_write_index_names(
        &self,
        client: &es_client::ElasticsearchClient,
        entity_schemas: &[Arc<SearchEntitySchema>],
    ) -> Result<HashMap<String, SearchEntitySchemaName>, InternalError> {
        assert!(!entity_schemas.is_empty());

        entity_schemas
            .iter()
            .map(|schema| {
                let index_name = self.resolve_writable_index_name(client, schema.schema_name)?;
                Ok((index_name, schema.schema_name))
            })
            .collect()
    }

    async fn search_common(
        &self,
        entity_schemas: &[Arc<SearchEntitySchema>],
        es_query_body: serde_json::Value,
    ) -> Result<SearchResponse, InternalError> {
        let client = self.es_client().await?;

        // Resolve read aliases
        let read_index_aliases = self.resolve_read_index_aliases(client, entity_schemas)?;
        let read_index_alias_refs = read_index_aliases
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();

        // Resolve write index names to schemas
        let schema_names_by_write_index = self.map_write_index_names(client, entity_schemas)?;

        // Execute request
        let es_response: es_client::SearchResponse = client
            .search(es_query_body, &read_index_alias_refs)
            .await
            .int_err()?;

        // Translate parsed Elasticsearch response to domain model
        Ok(SearchResponse {
            took_ms: es_response.took,
            timeout: es_response.timed_out,
            total_hits: es_response.hits.total.map(|total| total.value),
            hits: es_response
                .hits
                .hits
                .into_iter()
                .map(|hit| SearchHit {
                    id: hit.id.unwrap_or_default(),
                    schema_name: schema_names_by_write_index
                        .get(&hit.index)
                        .copied()
                        .unwrap_or("<unknown>"),
                    score: hit.score,
                    source: hit.source.unwrap_or_default(),
                    highlights: if let Some(highlight_json) = hit.highlight {
                        ElasticsearchHighlightExtractor::extract_highlights(&highlight_json)
                    } else {
                        None
                    },
                    explanation: hit.explanation,
                })
                .collect(),
        })
    }

    fn make_security_filter(
        &self,
        security_ctx: SearchSecurityContext,
    ) -> Option<SearchFilterExpr> {
        tracing::debug!(security_ctx = ?security_ctx, "Building security filter for search request");

        match security_ctx {
            // For unrestricted context, no additional filtering
            SearchSecurityContext::Unrestricted => None,

            // For anonymous users, only allow public guest content
            SearchSecurityContext::Anonymous => Some(field_eq_str(
                kamu_search::fields::VISIBILITY,
                kamu_search::fields::values::VISIBILITY_PUBLIC_GUEST,
            )),

            // For authenticated users, allow public guest, public authenticated content, and
            // private that match principal IDs
            SearchSecurityContext::Restricted {
                current_principal_ids,
            } => {
                let mut clauses = vec![field_in_str(
                    kamu_search::fields::VISIBILITY,
                    vec![
                        kamu_search::fields::values::VISIBILITY_PUBLIC_GUEST,
                        kamu_search::fields::values::VISIBILITY_PUBLIC_AUTHENTICATED,
                    ],
                )];

                if !current_principal_ids.is_empty() {
                    clauses.push(field_in_str(
                        kamu_search::fields::PRINCIPAL_IDS,
                        &current_principal_ids,
                    ));
                }

                Some(SearchFilterExpr::or_clauses(clauses))
            }
        }
    }

    fn delete_registered_schema_state(&self, schema_name: SearchEntitySchemaName) {
        let mut state = self.state.write().unwrap();
        state.registered_schemas.remove(&schema_name);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[common_macros::method_names_consts]
#[async_trait::async_trait]
impl SearchRepository for ElasticsearchRepository {
    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_health, skip_all)]
    async fn health(&self) -> Result<serde_json::Value, InternalError> {
        let client = self.es_client().await?;
        client.cluster_health().await.int_err()
    }

    #[tracing::instrument(
        level = "debug",
        name=ElasticsearchRepository_ensure_entity_index,
        skip_all,
        fields(
            entity_kind = %schema.schema_name,
            version = schema.version
        )
    )]
    async fn ensure_entity_index(
        &self,
        schema: &SearchEntitySchema,
    ) -> Result<(), SearchEnsureEntityIndexError> {
        {
            // Check if schema is already registered
            let state = self.state.read().unwrap();
            if let Some(registered_schema) = state.registered_schemas.get(schema.schema_name) {
                tracing::info!(
                    entity_kind = %schema.schema_name,
                    "Search entity schema is already registered, skipping",
                );
                assert_eq!(registered_schema.version, schema.version);
                return Ok(());
            }
        }

        let index = es_helpers::ElasticsearchVersionedEntityIndex::new(
            self.es_client().await?,
            &self.repo_config,
            schema.schema_name,
            schema.version,
        );

        let mappings = es_helpers::ElasticsearchIndexMappings::from_entity_schema(
            schema,
            self.repo_config.embedding_dimensions,
        );

        let outcome = index.ensure_version_existence(mappings, schema).await?;

        use es_helpers::EntityIndexEnsureOutcome;
        match outcome {
            EntityIndexEnsureOutcome::UpToDate { .. }
            | EntityIndexEnsureOutcome::CreatedNew { .. }
            | EntityIndexEnsureOutcome::UpgradePerformed { .. } => {}
            EntityIndexEnsureOutcome::DriftDetected {
                alias,
                index,
                existing_version,
                expected_hash,
                actual_hash,
            } => {
                return Err(SearchEnsureEntityIndexError::SchemaDriftDetected {
                    schema_name: schema.schema_name,
                    version: existing_version,
                    alias,
                    index,
                    expected_hash,
                    actual_hash,
                });
            }
            EntityIndexEnsureOutcome::DowngradeAttempted {
                alias,
                index,
                existing_version,
                attempted_version,
            } => {
                return Err(SearchEnsureEntityIndexError::DowngradeAttempted {
                    schema_name: schema.schema_name,
                    existing_version,
                    attempted_version,
                    alias,
                    index,
                });
            }
        }

        {
            // Register schema as registered
            let mut state = self.state.write().unwrap();
            state
                .registered_schemas
                .insert(schema.schema_name, Arc::new(schema.clone()));
        }

        Ok(())
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_total_documents, skip_all)]
    async fn total_documents(&self) -> Result<u64, InternalError> {
        let client = self.es_client().await?;
        client.total_documents().await.int_err()
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_documents_of_kind, skip_all, fields(schema_name))]
    async fn documents_of_kind(
        &self,
        schema_name: SearchEntitySchemaName,
    ) -> Result<u64, InternalError> {
        let client = self.es_client().await?;
        let index_name = self.resolve_writable_index_name(client, schema_name)?; // wriatable index, because we need to count bannned too
        client.documents_in_index(&index_name).await.int_err()
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_listing_search, skip_all)]
    async fn listing_search(
        &self,
        security_ctx: SearchSecurityContext,
        req: ListingSearchRequest,
    ) -> Result<SearchResponse, InternalError> {
        // Resolve entity schemas
        let entity_schemas = self.resolve_entity_schemas(&req.entity_schemas)?;

        // Build filter with security context
        let maybe_filter =
            SearchFilterExpr::merge_and(req.filter, self.make_security_filter(security_ctx));

        // Build Elasticsearch full-text search request body
        let es_query_body = es_helpers::ElasticsearchQueryBuilder::build_listing_query(
            maybe_filter.as_ref(),
            &req.source,
            &req.sort,
            &req.page,
        );

        // Run common search procedure
        self.search_common(&entity_schemas, es_query_body).await
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_group_max_search, skip_all)]
    async fn group_max_search(
        &self,
        security_ctx: SearchSecurityContext,
        req: GroupMaxSearchRequest,
    ) -> Result<GroupMaxSearchResponse, InternalError> {
        // Resolve entity schemas
        let entity_schemas = self.resolve_entity_schemas(&req.entity_schemas)?;

        // Build filter with security context
        let maybe_filter =
            SearchFilterExpr::merge_and(req.filter, self.make_security_filter(security_ctx));

        // Build Elasticsearch aggregation request body
        let es_query_body = es_helpers::ElasticsearchQueryBuilder::build_group_max_query(
            maybe_filter.as_ref(),
            req.group_by,
            req.max_of,
            req.tie_breaker,
            req.max_groups,
        );

        let client = self.es_client().await?;

        // Resolve read aliases
        let read_index_aliases = self.resolve_read_index_aliases(client, &entity_schemas)?;
        let read_index_alias_refs = read_index_aliases
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();

        // Execute request
        let es_response: es_client::SearchResponse = client
            .search(es_query_body, &read_index_alias_refs)
            .await
            .int_err()?;

        // Translate aggregation buckets to domain model
        let groups = match es_response.aggregations {
            Some(aggregations) => {
                serde_json::from_value::<es_client::GroupMaxAggregationsResponse>(aggregations)
                    .int_err()?
                    .groups
                    .buckets
                    .into_iter()
                    .map(|bucket| GroupMaxSearchGroup {
                        key: bucket.key,
                        max_value: bucket
                            .max_value
                            .hits
                            .hits
                            .into_iter()
                            .next()
                            .and_then(|hit| hit.source)
                            .map(|source| source[req.max_of].clone())
                            .unwrap_or_default(),
                    })
                    .collect()
            }
            None => Vec::new(),
        };

        Ok(GroupMaxSearchResponse { groups })
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_text_search, skip_all)]
    async fn text_search(
        &self,
        security_ctx: SearchSecurityContext,
        req: TextSearchRequest,
    ) -> Result<SearchResponse, InternalError> {
        // Resolve entity schemas
        let entity_schemas = self.resolve_entity_schemas(&req.entity_schemas)?;

        // Build filter with security context
        let maybe_filter =
            SearchFilterExpr::merge_and(req.filter, self.make_security_filter(security_ctx));

        // Build Elasticsearch full-text search request body, depending on intent
        let es_query_body = match req.intent {
            TextSearchIntent::FullText {
                prompt,
                term_operator,
                field_relation,
            } => {
                tracing::debug!(
                    ?term_operator,
                    ?field_relation,
                    "Performing full-text search"
                );

                let multi_match_policy = es_helpers::MultiMatchPolicy::merge(
                    &entity_schemas
                        .iter()
                        .map(|schema| {
                            es_helpers::MultiMatchPolicyBuilder::build_full_text_policy(
                                schema.as_ref(),
                                req.options.boosting_overrides,
                            )
                        })
                        .collect::<Vec<_>>(),
                );

                let mut sort_spec = vec![SearchSortSpec::Relevance];
                for secondary_sort in req.secondary_sort {
                    sort_spec.push(secondary_sort);
                }

                match field_relation {
                    FullTextSearchFieldRelation::BestFields => {
                        es_helpers::ElasticsearchQueryBuilder::build_best_fields_search_query(
                            &prompt,
                            term_operator,
                            MULTI_MATCH_BEST_FIELDS_TIE_BREAKER,
                            &multi_match_policy,
                            maybe_filter.as_ref(),
                            &req.source,
                            &sort_spec,
                            &req.page,
                            &req.options,
                        )
                    }
                    FullTextSearchFieldRelation::MostFields => {
                        es_helpers::ElasticsearchQueryBuilder::build_most_fields_search_query(
                            &prompt,
                            term_operator,
                            &multi_match_policy,
                            maybe_filter.as_ref(),
                            &req.source,
                            &sort_spec,
                            &req.page,
                            &req.options,
                        )
                    }
                }
            }

            TextSearchIntent::Prefix { prompt } => {
                tracing::debug!("Performing prefix search");

                let multi_match_policy = es_helpers::MultiMatchPolicy::merge(
                    &entity_schemas
                        .iter()
                        .map(|schema| {
                            es_helpers::MultiMatchPolicyBuilder::build_autocomplete_policy(
                                schema.as_ref(),
                                req.options.boosting_overrides,
                            )
                        })
                        .collect::<Vec<_>>(),
                );

                es_helpers::ElasticsearchQueryBuilder::build_most_fields_search_query(
                    &prompt,
                    FullTextSearchTermOperator::Or,
                    &multi_match_policy,
                    maybe_filter.as_ref(),
                    &req.source,
                    &[SearchSortSpec::ByField {
                        field: kamu_search::fields::TITLE,
                        direction: SearchSortDirection::Ascending,
                        nulls_first: false,
                    }],
                    &req.page,
                    &req.options,
                )
            }

            TextSearchIntent::Phrase { prompt, user_slop } => {
                tracing::debug!(user_slop, "Performing phrase search");

                let phrase_search_policy = es_helpers::PhraseSearchPolicy::merge(
                    &entity_schemas
                        .iter()
                        .map(|schema| {
                            es_helpers::PhraseSearchPolicyBuilder::build_policy(
                                schema.as_ref(),
                                user_slop,
                                req.options.boosting_overrides,
                            )
                        })
                        .collect::<Vec<_>>(),
                );

                es_helpers::ElasticsearchQueryBuilder::build_phrase_search_query(
                    &prompt,
                    &phrase_search_policy,
                    maybe_filter.as_ref(),
                    &req.source,
                    &req.page,
                    &req.options,
                )
            }
        };

        // Run common search procedure
        self.search_common(&entity_schemas, es_query_body).await
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_vector_search, skip_all)]
    async fn vector_search(
        &self,
        security_ctx: SearchSecurityContext,
        req: VectorSearchRequest,
    ) -> Result<SearchResponse, InternalError> {
        // Resolve entity schemas
        let entity_schemas = self.resolve_entity_schemas(&req.entity_schemas)?;

        // Build filter with security context
        let maybe_filter =
            SearchFilterExpr::merge_and(req.filter, self.make_security_filter(security_ctx));

        // Build Elasticsearch vector request body
        let es_query_body = es_helpers::ElasticsearchQueryBuilder::build_vector_search_query(
            kamu_search::fields::SEMANTIC_EMBEDDINGS,
            &req.prompt_embedding,
            maybe_filter.as_ref(),
            &req.source,
            req.limit,
            &req.options,
        );

        // Run common search procedure
        self.search_common(&entity_schemas, es_query_body).await
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_hybrid_search, skip_all)]
    async fn hybrid_search(
        &self,
        security_ctx: SearchSecurityContext,
        req: HybridSearchRequest,
    ) -> Result<SearchResponse, InternalError> {
        // Resolve entity schemas
        let entity_schemas = self.resolve_entity_schemas(&req.entity_schemas)?;

        // Build filter with security context
        let maybe_filter =
            SearchFilterExpr::merge_and(req.filter, self.make_security_filter(security_ctx));

        // Build sort spec
        let mut sort_spec = vec![SearchSortSpec::Relevance];
        for secondary_sort in req.secondary_sort {
            sort_spec.push(secondary_sort);
        }

        // Build multi-match policy for textual part
        let multi_match_policy = es_helpers::MultiMatchPolicy::merge(
            &entity_schemas
                .iter()
                .map(|schema| {
                    es_helpers::MultiMatchPolicyBuilder::build_full_text_policy(
                        schema.as_ref(),
                        req.options.text_boosting_overrides,
                    )
                })
                .collect::<Vec<_>>(),
        );

        // Textual query part
        let text_es_query_body =
            es_helpers::ElasticsearchQueryBuilder::build_best_fields_search_query(
                &req.prompt,
                FullTextSearchTermOperator::Or,
                MULTI_MATCH_BEST_FIELDS_TIE_BREAKER,
                &multi_match_policy,
                maybe_filter.as_ref(),
                &req.source,
                &sort_spec,
                &SearchPaginationSpec {
                    limit: req.options.rrf.rank_window_size,
                    offset: 0,
                },
                &TextSearchOptions {
                    enable_explain: req.options.enable_explain,
                    enable_highlighting: false,
                    boosting_overrides: req.options.text_boosting_overrides,
                },
            );

        // Vector query part
        let vector_es_query_body = es_helpers::ElasticsearchQueryBuilder::build_vector_search_query(
            kamu_search::fields::SEMANTIC_EMBEDDINGS,
            &req.prompt_embedding,
            maybe_filter.as_ref(),
            &req.source,
            req.options.rrf.rank_window_size,
            &VectorSearchOptions {
                enable_explain: req.options.enable_explain,
                knn: req.options.knn,
            },
        );

        // Run both vector and text searches in parallel
        let (text_search_response, vector_search_response) = tokio::join!(
            self.search_common(&entity_schemas, text_es_query_body),
            self.search_common(&entity_schemas, vector_es_query_body),
        );
        let text_search_response = text_search_response?;
        let vector_search_response = vector_search_response?;

        tracing::debug!(
            text_hits = text_search_response.hits.len(),
            text_took_ms = text_search_response.took_ms,
            vector_hits = vector_search_response.hits.len(),
            vector_took_ms = vector_search_response.took_ms,
            "Both text and vector searches completed",
        );

        // Combine results using RRF
        let combined_response = es_helpers::ElasticsearchRRFCombiner::combine_search_responses(
            text_search_response,
            vector_search_response,
            req.options.rrf,
            req.limit,
        );

        Ok(combined_response)
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_find_document_by_id, skip_all, fields(schema_name, id))]
    async fn find_document_by_id(
        &self,
        schema_name: SearchEntitySchemaName,
        id: &SearchEntityId,
    ) -> Result<Option<serde_json::Value>, InternalError> {
        let client = self.es_client().await?;
        let index_name = self.resolve_read_index_alias(client, schema_name)?;
        let doc = client
            .find_document_by_id(&index_name, id)
            .await
            .int_err()?;
        Ok(doc)
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_bulk_update, skip_all, fields(schema_name, num_operations = operations.len()))]
    async fn bulk_update(
        &self,
        schema_name: SearchEntitySchemaName,
        operations: Vec<SearchIndexUpdateOperation>,
    ) -> Result<(), InternalError> {
        let client = self.es_client().await?;
        let index_name = self.resolve_writable_index_name(client, schema_name)?;
        client.bulk_update(&index_name, operations).await.int_err()
    }

    async fn drop_schema(&self, schema_name: SearchEntitySchemaName) -> Result<(), InternalError> {
        let client = self.es_client().await?;

        let index_name = self.resolve_writable_index_name(client, schema_name)?;
        let exact_index_exists = client
            .list_indices_by_prefix(&index_name)
            .await
            .int_err()?
            .into_iter()
            .any(|existing_name| existing_name == index_name);

        if exact_index_exists {
            client
                .delete_indices_bulk(&[index_name.as_str()])
                .await
                .int_err()?;
        }
        self.delete_registered_schema_state(schema_name);

        Ok(())
    }

    #[tracing::instrument(level = "debug", name=ElasticsearchRepository_drop_all_schemas, skip_all)]
    async fn drop_all_schemas(&self) -> Result<(), InternalError> {
        let client = self.es_client().await?;

        // List all indices with the configured prefix
        let index_names = client
            .list_indices_by_prefix(&self.repo_config.index_prefix)
            .await
            .int_err()?;
        if index_names.is_empty() {
            tracing::info!("No indices to delete");
            return Ok(());
        }

        // Convert to refs
        let refs: Vec<&str> = index_names.iter().map(String::as_str).collect();

        // Delete them
        client.delete_indices_bulk(&refs).await.int_err()?;

        // Clean registered schemas
        {
            let mut state = self.state.write().unwrap();
            state.registered_schemas.clear();
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

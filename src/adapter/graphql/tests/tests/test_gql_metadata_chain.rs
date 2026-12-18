// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use async_graphql::value;
use chrono::Utc;
use indoc::indoc;
use kamu_accounts::DEFAULT_ACCOUNT_NAME;
use kamu_core::*;
use kamu_datasets::*;
use kamu_datasets_services::*;
use messaging_outbox::OutboxProvider;
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;

use crate::utils::{
    BaseGQLDatasetHarness,
    PredefinedAccountOpts,
    authentication_catalogs,
    expect_anonymous_access_error,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_events() {
    let harness = GraphQLMetadataChainHarness::new(TenancyConfig::SingleTenant).await;

    // Prepare phase
    let dataset_id = {
        let create_dataset = harness
            .catalog_authorized
            .get_one::<dyn CreateDatasetUseCase>()
            .unwrap();

        let create_result = create_dataset
            .execute(
                &"foo".try_into().unwrap(),
                odf::dataset::make_seed_block(
                    harness.did_generator.generate_dataset_id().0,
                    odf::DatasetKind::Root,
                    Utc::now(),
                ),
                Default::default(),
            )
            .await
            .unwrap();

        create_result
            .dataset
            .commit_event(
                MetadataFactory::set_data_schema().build().into(),
                odf::dataset::CommitOpts::default(),
            )
            .await
            .unwrap();

        create_result
            .dataset
            .commit_event(
                MetadataFactory::add_push_source()
                    .read(odf::metadata::ReadStepNdJson {
                        schema: Some(odf::schema::DataSchema::new(vec![
                            odf::schema::DataField::timestamp_millis_utc("date"),
                            odf::schema::DataField::string("city"),
                            odf::schema::DataField::i64("population"),
                        ])),
                        ..Default::default()
                    })
                    .build()
                    .into(),
                odf::dataset::CommitOpts::default(),
            )
            .await
            .unwrap();

        create_result
            .dataset
            .commit_event(
                MetadataFactory::add_data()
                    .some_new_data_with_offset(0, 9)
                    .some_new_checkpoint()
                    .some_new_watermark()
                    .some_new_source_state()
                    .build()
                    .into(),
                odf::dataset::CommitOpts {
                    check_object_refs: false, // Cheating a little
                    ..odf::dataset::CommitOpts::default()
                },
            )
            .await
            .unwrap();

        create_result.dataset_handle.id
    };

    let request_code = indoc!(
        r#"
        {
            datasets {
                byId (datasetId: "<id>") {
                    metadata {
                        chain {
                            blocks (
                                page: 0,
                                perPage: 10,
                            ) {
                                nodes {
                                    event {
                                        __typename
                                        ... on Seed {
                                            datasetId
                                            datasetKind
                                        }
                                        ... on SetDataSchema {
                                            schema {
                                                format
                                                content
                                            }
                                        }
                                        ... on AddPushSource {
                                            sourceName
                                            read {
                                                schema {
                                                    format
                                                    content
                                                }
                                            }
                                        }
                                        ... on AddData {
                                            prevOffset
                                            newData {
                                                offsetInterval {
                                                    start
                                                    end
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        "#
    )
    .replace("<id>", &dataset_id.to_string());

    let res = harness
        .execute_authorized_query(async_graphql::Request::new(request_code.clone()))
        .await;
    assert!(res.is_ok(), "{res:?}");

    let data = res.data.into_json().unwrap();

    let source_schema = &data["datasets"]["byId"]["metadata"]["chain"]["blocks"]["nodes"][1]
        ["event"]["read"]["schema"]["content"];
    let data_schema = &data["datasets"]["byId"]["metadata"]["chain"]["blocks"]["nodes"][2]["event"]
        ["schema"]["content"];

    assert_eq!(
        data,
        serde_json::json!({
            "datasets": {
                "byId": {
                    "metadata": {
                        "chain": {
                            "blocks": {
                                "nodes": [{
                                    "event": {
                                        "__typename": "AddData",
                                        "prevOffset": null,
                                        "newData": {
                                            "offsetInterval": {
                                                "start": "0",
                                                "end": "9",
                                            }
                                        }
                                    }
                                }, {
                                    "event": {
                                        "__typename": "AddPushSource",
                                        "sourceName": "default",
                                        "read": {
                                            "schema": {
                                                "format": "ODF_JSON",
                                                "content": source_schema,
                                            }
                                        }
                                    }
                                }, {
                                    "event": {
                                        "__typename": "SetDataSchema",
                                        "schema": {
                                            "format": "ODF_JSON",
                                            "content": data_schema,
                                        }
                                    }
                                }, {
                                    "event": {
                                        "__typename": "Seed",
                                        "datasetId": dataset_id.to_string(),
                                        "datasetKind": "ROOT",
                                    }
                                }]
                            }
                        }
                    }
                }
            }
        })
    );

    let source_schema: serde_json::Value =
        serde_json::from_str(source_schema.as_str().unwrap()).unwrap();
    let data_schema: serde_json::Value =
        serde_json::from_str(data_schema.as_str().unwrap()).unwrap();

    assert_eq!(
        source_schema,
        serde_json::json!({
            "fields":  [
               {
                   "name": "date",
                   "type": {
                       "kind": "Timestamp",
                   },
               },
               {
                   "name": "city",
                   "type": {
                       "kind": "String",
                   },
               },
               {
                   "name": "population",
                   "type": {
                       "kind": "Int64",
                   },
               },
           ],
        })
    );

    assert_eq!(
        data_schema,
        serde_json::json!({
            "fields":  [
               {
                   "name": "city",
                   "type": {
                       "kind": "String",
                   },
               },
               {
                   "name": "population",
                   "type": {
                       "kind": "Int64",
                   },
               },
           ],
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_legacy_source_schema() {
    let harness = GraphQLMetadataChainHarness::new(TenancyConfig::SingleTenant).await;

    // Prepare phase
    let dataset_id = {
        let create_dataset = harness
            .catalog_authorized
            .get_one::<dyn CreateDatasetUseCase>()
            .unwrap();

        let create_result = create_dataset
            .execute(
                &"foo".try_into().unwrap(),
                odf::dataset::make_seed_block(
                    harness.did_generator.generate_dataset_id().0,
                    odf::DatasetKind::Root,
                    Utc::now(),
                ),
                Default::default(),
            )
            .await
            .unwrap();

        create_result
            .dataset
            .commit_event(
                MetadataFactory::add_push_source()
                    .read(odf::metadata::ReadStepNdJson {
                        ddl_schema: Some(vec![
                            "date TIMESTAMP".to_string(),
                            "city STRING".to_string(),
                            "population BIGINT".to_string(),
                        ]),
                        ..Default::default()
                    })
                    .build()
                    .into(),
                odf::dataset::CommitOpts::default(),
            )
            .await
            .unwrap();

        create_result.dataset_handle.id
    };

    let request_code = indoc!(
        r#"
        {
            datasets {
                byId (datasetId: "<id>") {
                    metadata {
                        chain {
                            blocks (
                                page: 0,
                                perPage: 10,
                            ) {
                                nodes {
                                    event {
                                        __typename
                                        ... on Seed {
                                            datasetId
                                            datasetKind
                                        }
                                        ... on AddPushSource {
                                            sourceName
                                            read {
                                                ... on ReadStepNdJson {
                                                    ddlSchema
                                                }
                                                schema {
                                                    format
                                                    content
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        "#
    )
    .replace("<id>", &dataset_id.to_string());

    let res = harness
        .execute_authorized_query(async_graphql::Request::new(request_code.clone()))
        .await;
    assert!(res.is_ok(), "{res:?}");

    let data = res.data.into_json().unwrap();

    let source_schema_ddl = &data["datasets"]["byId"]["metadata"]["chain"]["blocks"]["nodes"][0]
        ["event"]["read"]["ddlSchema"];
    let source_schema_odf = &data["datasets"]["byId"]["metadata"]["chain"]["blocks"]["nodes"][0]
        ["event"]["read"]["schema"]["content"];

    assert_eq!(
        data,
        serde_json::json!({
            "datasets": {
                "byId": {
                    "metadata": {
                        "chain": {
                            "blocks": {
                                "nodes": [{
                                    "event": {
                                        "__typename": "AddPushSource",
                                        "sourceName": "default",
                                        "read": {
                                            "ddlSchema": source_schema_ddl,
                                            "schema": {
                                                "format": "ODF_JSON",
                                                "content": source_schema_odf,
                                            }
                                        }
                                    }
                                }, {
                                    "event": {
                                        "__typename": "Seed",
                                        "datasetId": dataset_id.to_string(),
                                        "datasetKind": "ROOT",
                                    }
                                }]
                            }
                        }
                    }
                }
            }
        })
    );

    let source_schema_odf: serde_json::Value =
        serde_json::from_str(source_schema_odf.as_str().unwrap()).unwrap();

    assert_eq!(
        *source_schema_ddl,
        serde_json::json!(["date TIMESTAMP", "city STRING", "population BIGINT"]),
    );

    assert_eq!(
        source_schema_odf,
        serde_json::json!({
            "fields":  [
                {
                    "name": "date",
                    "type": {
                        "kind": "Option",
                        "inner": {
                            "kind": "Timestamp",
                        },
                    }
                },
                {
                    "name": "city",
                    "type": {
                        "kind": "Option",
                        "inner": {
                            "kind": "String",
                        },
                    }
                },
                {
                    "name": "population",
                    "type": {
                        "kind": "Option",
                        "inner": {
                            "kind": "Int64",
                        },
                    }
                },
           ],
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn metadata_chain_append_event() {
    let harness = GraphQLMetadataChainHarness::new(TenancyConfig::SingleTenant).await;

    let create_dataset = harness
        .catalog_authorized
        .get_one::<dyn CreateDatasetFromSnapshotUseCase>()
        .unwrap();

    let (dataset_id, original_head) = {
        let create_dataset_result = create_dataset
            .execute(
                MetadataFactory::dataset_snapshot()
                    .name("foo")
                    .kind(odf::DatasetKind::Root)
                    .build(),
                Default::default(),
            )
            .await
            .unwrap();

        (
            create_dataset_result.dataset_handle.id,
            create_dataset_result.head,
        )
    };

    let event = MetadataFactory::set_polling_source().build();

    use odf::metadata::serde::yaml::YamlMetadataEventSerializer;
    let event_yaml = String::from_utf8_lossy(
        &YamlMetadataEventSerializer
            .write_manifest(&odf::MetadataEvent::SetPollingSource(event))
            .unwrap(),
    )
    .to_string();

    let request_code = indoc!(
        r#"
        mutation {
            datasets {
                byId (datasetId: "<id>") {
                    metadata {
                        chain {
                            commitEvent (
                                event: "<content>",
                                eventFormat: YAML,
                            ) {
                                ... on CommitResultSuccess {
                                    oldHead
                                }
                            }
                        }
                    }
                }
            }
        }
        "#
    )
    .replace("<id>", &dataset_id.to_string())
    .replace("<content>", &event_yaml.escape_default().to_string());

    let res = harness
        .execute_anonymous_query(async_graphql::Request::new(request_code.clone()))
        .await;
    expect_anonymous_access_error(res);

    let res = harness
        .execute_authorized_query(async_graphql::Request::new(request_code.clone()))
        .await;
    assert!(res.is_ok(), "{res:?}");
    assert_eq!(
        res.data,
        value!({
            "datasets": {
                "byId": {
                    "metadata": {
                        "chain": {
                            "commitEvent": {
                                "oldHead": original_head.to_string(),
                            }
                        }
                    }
                }
            }
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn metadata_update_readme_new() {
    let harness = GraphQLMetadataChainHarness::new(TenancyConfig::SingleTenant).await;

    let create_dataset = harness
        .catalog_authorized
        .get_one::<dyn CreateDatasetFromSnapshotUseCase>()
        .unwrap();

    let foo_handle = create_dataset
        .execute(
            MetadataFactory::dataset_snapshot()
                .name("foo")
                .kind(odf::DatasetKind::Root)
                .build(),
            Default::default(),
        )
        .await
        .unwrap()
        .dataset_handle;

    /////////////////////////////////////
    // Add new readme
    /////////////////////////////////////

    let new_readme_request_code = indoc!(
        r#"
        mutation {
            datasets {
                byId (datasetId: "<id>") {
                    metadata {
                        updateReadme(content: "new readme") {
                            __typename
                        }
                    }
                }
            }
        }
        "#
    )
    .replace("<id>", &foo_handle.id.to_string());

    let res = harness
        .execute_anonymous_query(async_graphql::Request::new(new_readme_request_code.clone()))
        .await;
    expect_anonymous_access_error(res);

    let res = harness
        .execute_authorized_query(async_graphql::Request::new(new_readme_request_code))
        .await;

    let assert_result = |res: async_graphql::Response, expected: &str| {
        assert!(res.is_ok(), "{res:?}");
        assert_eq!(
            res.data,
            value!({
                "datasets": {
                    "byId": {
                        "metadata": {
                            "updateReadme": {
                                "__typename": expected.to_string(),
                            }
                        }
                    }
                }
            })
        );
    };

    assert_result(res, "CommitResultSuccess");

    assert_attachments_eq(
        harness.get_dataset(&foo_handle).await,
        odf::metadata::SetAttachments {
            attachments: odf::metadata::Attachments::Embedded(odf::metadata::AttachmentsEmbedded {
                items: vec![odf::metadata::AttachmentEmbedded {
                    path: "README.md".to_string(),
                    content: "new readme".to_string(),
                }],
            }),
        },
    )
    .await;

    /////////////////////////////////////
    // Removes readme
    /////////////////////////////////////

    let res = harness
        .execute_authorized_query(async_graphql::Request::new(
            indoc!(
                r#"
                    mutation {
                        datasets {
                            byId (datasetId: "<id>") {
                                metadata {
                                    updateReadme(content: null) {
                                        __typename
                                    }
                                }
                            }
                        }
                    }
                    "#
            )
            .replace("<id>", &foo_handle.id.to_string()),
        ))
        .await;

    assert_result(res, "CommitResultSuccess");

    assert_attachments_eq(
        harness.get_dataset(&foo_handle).await,
        odf::metadata::SetAttachments {
            attachments: odf::metadata::Attachments::Embedded(odf::metadata::AttachmentsEmbedded {
                items: vec![],
            }),
        },
    )
    .await;

    /////////////////////////////////////
    // Detects no-op changes
    /////////////////////////////////////

    let res = harness
        .execute_authorized_query(async_graphql::Request::new(
            indoc!(
                r#"
                    mutation {
                        datasets {
                            byId (datasetId: "<id>") {
                                metadata {
                                    updateReadme(content: null) {
                                        __typename
                                    }
                                }
                            }
                        }
                    }
                    "#
            )
            .replace("<id>", &foo_handle.id.to_string()),
        ))
        .await;

    assert_result(res, "NoChanges");

    /////////////////////////////////////
    // Preserves other attachments
    /////////////////////////////////////

    harness
        .get_dataset(&foo_handle)
        .await
        .commit_event(
            odf::metadata::SetAttachments {
                attachments: odf::metadata::Attachments::Embedded(
                    odf::metadata::AttachmentsEmbedded {
                        items: vec![
                            odf::metadata::AttachmentEmbedded {
                                path: "LICENSE.md".to_string(),
                                content: "my license".to_string(),
                            },
                            odf::metadata::AttachmentEmbedded {
                                path: "README.md".to_string(),
                                content: "my readme".to_string(),
                            },
                        ],
                    },
                ),
            }
            .into(),
            odf::dataset::CommitOpts::default(),
        )
        .await
        .unwrap();

    let res = harness
        .execute_authorized_query(async_graphql::Request::new(
            indoc!(
                r#"
                    mutation {
                        datasets {
                            byId (datasetId: "<id>") {
                                metadata {
                                    updateReadme(content: "new readme") {
                                        __typename
                                    }
                                }
                            }
                        }
                    }
                    "#
            )
            .replace("<id>", &foo_handle.id.to_string()),
        ))
        .await;

    assert_result(res, "CommitResultSuccess");

    assert_attachments_eq(
        harness.get_dataset(&foo_handle).await,
        odf::metadata::SetAttachments {
            attachments: odf::metadata::Attachments::Embedded(odf::metadata::AttachmentsEmbedded {
                items: vec![
                    odf::metadata::AttachmentEmbedded {
                        path: "LICENSE.md".to_string(),
                        content: "my license".to_string(),
                    },
                    odf::metadata::AttachmentEmbedded {
                        path: "README.md".to_string(),
                        content: "new readme".to_string(),
                    },
                ],
            }),
        },
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn assert_attachments_eq(dataset: ResolvedDataset, expected: odf::metadata::SetAttachments) {
    use odf::dataset::{MetadataChainExt as _, TryStreamExtExt as _};
    use odf::metadata::EnumWithVariants;

    let actual = dataset
        .as_metadata_chain()
        .iter_blocks()
        .try_first()
        .await
        .unwrap()
        .unwrap()
        .1
        .event
        .into_variant::<odf::metadata::SetAttachments>()
        .unwrap();

    assert_eq!(actual, expected);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_set_transform_event() {
    let harness = GraphQLMetadataChainHarness::new(TenancyConfig::MultiTenant).await;

    let root_id = harness
        .create_root_dataset(Some(DEFAULT_ACCOUNT_NAME.clone()))
        .await
        .dataset_handle
        .id;

    let derived_id = harness
        .create_derived_dataset(Some(DEFAULT_ACCOUNT_NAME.clone()))
        .await
        .dataset_handle
        .id;

    let request_code = indoc!(
        r#"
        {
            datasets {
                byId (datasetId: "<id>") {
                    metadata {
                        chain {
                            blocks (
                                page: 0,
                                perPage: 10,
                            ) {
                                nodes {
                                    event {
                                        __typename
                                        ... on SetTransform {
                                            inputs {
                                                datasetRef
                                                alias
                                                inputDataset {
                                                    ... on TransformInputDatasetAccessible {
                                                        dataset {
                                                            alias
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        "#
    )
    .replace("<id>", &derived_id.to_string());

    let res = harness
        .execute_authorized_query(async_graphql::Request::new(request_code.clone()))
        .await;
    assert!(res.is_ok(), "{res:?}");
    assert_eq!(
        res.data,
        value!({
            "datasets": {
                "byId": {
                    "metadata": {
                        "chain": {
                            "blocks": {
                                "nodes": [{
                                    "event": {
                                        "__typename": "SetTransform",
                                        "inputs": [{
                                            "datasetRef": root_id.to_string(),
                                            "alias": "foo_input",
                                            "inputDataset": {
                                                "dataset": {
                                                    "alias": "kamu/foo",
                                                }
                                            },
                                        }]
                                    }
                                }, {
                                    "event": {
                                        "__typename": "Seed",
                                    }
                                }]
                            }
                        }
                    }
                }
            }
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_set_transform_encoded_as_stored() {
    let harness = GraphQLMetadataChainHarness::new(TenancyConfig::MultiTenant).await;

    harness
        .create_root_dataset(Some(DEFAULT_ACCOUNT_NAME.clone()))
        .await;
    let derived_id = harness
        .create_derived_dataset(Some(DEFAULT_ACCOUNT_NAME.clone()))
        .await
        .dataset_handle
        .id;

    let content = harness.query_head_block_yaml(&derived_id).await;
    assert!(content.contains("alias: foo_input"), "{content}");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_blocks_filtered_by_event_types() {
    let harness = GraphQLMetadataChainHarness::new_indexed(TenancyConfig::SingleTenant).await;
    let (dataset_id, _) = harness.create_dataset_with_mixed_blocks().await;

    assert_eq!(
        harness
            .query_filtered_blocks(&dataset_id, 1, 2, "{ eventTypes: [ADD_DATA] }")
            .await,
        serde_json::json!({
            "totalCount": 3,
            "pageInfo": { "hasNextPage": false, "currentPage": 1, "totalPages": 2 },
            "nodes": [{ "sequenceNumber": 3, "event": { "__typename": "AddData" } }],
        })
    );

    assert_eq!(
        harness
            .query_filtered_blocks(
                &dataset_id,
                0,
                10,
                "{ eventTypes: [SEED, SET_DATA_SCHEMA, ADD_PUSH_SOURCE, SET_INFO] }"
            )
            .await,
        serde_json::json!({
            "totalCount": 4,
            "pageInfo": { "hasNextPage": false, "currentPage": 0, "totalPages": 1 },
            "nodes": [
                { "sequenceNumber": 4, "event": { "__typename": "SetInfo" } },
                { "sequenceNumber": 2, "event": { "__typename": "AddPushSource" } },
                { "sequenceNumber": 1, "event": { "__typename": "SetDataSchema" } },
                { "sequenceNumber": 0, "event": { "__typename": "Seed" } },
            ],
        })
    );

    assert_eq!(
        harness
            .query_filtered_blocks(&dataset_id, 0, 3, "{ eventTypes: [SET_INFO, ADD_DATA] }")
            .await,
        serde_json::json!({
            "totalCount": 4,
            "pageInfo": { "hasNextPage": true, "currentPage": 0, "totalPages": 2 },
            "nodes": [
                { "sequenceNumber": 6, "event": { "__typename": "AddData" } },
                { "sequenceNumber": 5, "event": { "__typename": "AddData" } },
                { "sequenceNumber": 4, "event": { "__typename": "SetInfo" } },
            ],
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_blocks_filtered_by_hash_prefix() {
    let harness = GraphQLMetadataChainHarness::new_indexed(TenancyConfig::SingleTenant).await;
    let (dataset_id, block_hashes) = harness.create_dataset_with_mixed_blocks().await;

    // Prefixes are matched case-insensitively
    let prefix = block_hashes[5].to_string()[..24].to_ascii_uppercase();

    assert_eq!(
        harness
            .query_filtered_blocks(
                &dataset_id,
                0,
                10,
                &format!("{{ blockHashPrefix: \"{prefix}\" }}")
            )
            .await,
        serde_json::json!({
            "totalCount": 1,
            "pageInfo": { "hasNextPage": false, "currentPage": 0, "totalPages": 1 },
            "nodes": [{ "sequenceNumber": 5, "event": { "__typename": "AddData" } }],
        })
    );

    assert_eq!(
        harness
            .query_filtered_blocks(
                &dataset_id,
                0,
                10,
                &format!("{{ eventTypes: [SEED], blockHashPrefix: \"{prefix}\" }}")
            )
            .await,
        serde_json::json!({
            "totalCount": 0,
            "pageInfo": { "hasNextPage": false, "currentPage": 0, "totalPages": 0 },
            "nodes": [],
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_blocks_empty_filter_lists_all_blocks() {
    let harness = GraphQLMetadataChainHarness::new_indexed(TenancyConfig::SingleTenant).await;
    let (dataset_id, _) = harness.create_dataset_with_mixed_blocks().await;

    let filtered = harness
        .query_filtered_blocks(
            &dataset_id,
            0,
            3,
            "{ eventTypes: [], blockHashPrefix: \"\" }",
        )
        .await;

    assert_eq!(filtered["totalCount"], 7);
    assert_eq!(
        filtered,
        harness
            .query_filtered_blocks(&dataset_id, 0, 3, "null")
            .await
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_blocks_filtered_without_index() {
    let harness = GraphQLMetadataChainHarness::new_indexed(TenancyConfig::SingleTenant).await;
    let (dataset_id, _) = harness.create_dataset_with_mixed_blocks().await;

    let filter = "{ eventTypes: [SET_INFO, ADD_DATA] }";
    let indexed = harness
        .query_filtered_blocks(&dataset_id, 1, 2, filter)
        .await;

    harness.drop_block_index(&dataset_id).await;

    assert_eq!(
        harness
            .query_filtered_blocks(&dataset_id, 1, 2, filter)
            .await,
        indexed
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_metadata_chain_blocks_invalid_hash_prefix() {
    let harness = GraphQLMetadataChainHarness::new_indexed(TenancyConfig::SingleTenant).await;
    let (dataset_id, _) = harness.create_dataset_with_mixed_blocks().await;

    let res = harness
        .execute_authorized_query(GraphQLMetadataChainHarness::filtered_blocks_request(
            &dataset_id,
            0,
            10,
            "{ blockHashPrefix: \"f1620%\" }",
        ))
        .await;

    assert_eq!(
        res.errors
            .into_iter()
            .map(|e| e.message)
            .collect::<Vec<_>>(),
        vec![
            "Invalid block hash prefix 'f1620%': expected base16 multibase form, e.g. 'f1620a3c9'"
                .to_string()
        ]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseGQLDatasetHarness, base_gql_harness)]
struct GraphQLMetadataChainHarness {
    base_gql_harness: BaseGQLDatasetHarness,
    catalog_anonymous: dill::Catalog,
    catalog_authorized: dill::Catalog,
    did_generator: Arc<dyn DidGenerator>,
}

impl GraphQLMetadataChainHarness {
    async fn new(tenancy_config: TenancyConfig) -> Self {
        Self::with_outbox(tenancy_config, OutboxProvider::default()).await
    }

    /// Delivers outbox messages immediately, so metadata blocks get indexed
    async fn new_indexed(tenancy_config: TenancyConfig) -> Self {
        Self::with_outbox(
            tenancy_config,
            OutboxProvider::Immediate {
                force_immediate: true,
            },
        )
        .await
    }

    async fn with_outbox(tenancy_config: TenancyConfig, outbox_provider: OutboxProvider) -> Self {
        let base_gql_harness = BaseGQLDatasetHarness::builder()
            .tenancy_config(tenancy_config)
            .outbox_provider(outbox_provider)
            .build();

        let base_catalog = {
            let mut b = dill::CatalogBuilder::new_chained(base_gql_harness.catalog());

            b.add::<CommitDatasetEventUseCaseImpl>()
                .add::<DatasetOperationGuardImpl>()
                .add::<TransformInputsAccessCheckerImpl>();

            b.build()
        };

        let (catalog_anonymous, catalog_authorized) =
            authentication_catalogs(&base_catalog, PredefinedAccountOpts::default()).await;

        let did_generator = base_catalog.get_one::<dyn DidGenerator>().unwrap();

        Self {
            base_gql_harness,
            catalog_anonymous,
            catalog_authorized,
            did_generator,
        }
    }

    pub async fn execute_authorized_query(
        &self,
        query: impl Into<async_graphql::Request>,
    ) -> async_graphql::Response {
        self.execute_query(query, &self.catalog_authorized).await
    }

    pub async fn execute_anonymous_query(
        &self,
        query: impl Into<async_graphql::Request>,
    ) -> async_graphql::Response {
        self.execute_query(query, &self.catalog_anonymous).await
    }

    async fn create_root_dataset(
        &self,
        account_name: Option<odf::AccountName>,
    ) -> CreateDatasetResult {
        let create_dataset_from_snapshot = self
            .catalog_authorized
            .get_one::<dyn CreateDatasetFromSnapshotUseCase>()
            .unwrap();

        create_dataset_from_snapshot
            .execute(
                MetadataFactory::dataset_snapshot()
                    .kind(odf::DatasetKind::Root)
                    .name(odf::DatasetAlias::new(
                        account_name,
                        odf::DatasetName::new_unchecked("foo"),
                    ))
                    .build(),
                Default::default(),
            )
            .await
            .unwrap()
    }

    async fn create_derived_dataset(
        &self,
        account_name: Option<odf::AccountName>,
    ) -> CreateDatasetResult {
        let create_dataset_from_snapshot = self
            .catalog_authorized
            .get_one::<dyn CreateDatasetFromSnapshotUseCase>()
            .unwrap();

        create_dataset_from_snapshot
            .execute(
                MetadataFactory::dataset_snapshot()
                    .name(odf::DatasetAlias::new(
                        account_name,
                        odf::DatasetName::new_unchecked("bar"),
                    ))
                    .kind(odf::DatasetKind::Derivative)
                    .push_event(
                        MetadataFactory::set_transform()
                            .inputs_from_refs_and_aliases([(
                                odf::DatasetAlias::new(
                                    Some(DEFAULT_ACCOUNT_NAME.clone()),
                                    odf::DatasetName::new_unchecked("foo"),
                                ),
                                "foo_input",
                            )])
                            .build(),
                    )
                    .build(),
                Default::default(),
            )
            .await
            .unwrap()
    }

    /// Root dataset with the chain: `Seed`, `SetDataSchema`, `AddPushSource`,
    /// `AddData`, `SetInfo`, `AddData`, `AddData`. Returns block hashes
    /// indexed by sequence number.
    async fn create_dataset_with_mixed_blocks(&self) -> (odf::DatasetID, Vec<odf::Multihash>) {
        let create_result = self
            .catalog_authorized
            .get_one::<dyn CreateDatasetUseCase>()
            .unwrap()
            .execute(
                &"foo".try_into().unwrap(),
                odf::dataset::make_seed_block(
                    self.did_generator.generate_dataset_id().0,
                    odf::DatasetKind::Root,
                    Utc::now(),
                ),
                Default::default(),
            )
            .await
            .unwrap();

        let events: Vec<odf::MetadataEvent> = vec![
            MetadataFactory::set_data_schema().build().into(),
            MetadataFactory::add_push_source().build().into(),
            MetadataFactory::add_data()
                .some_new_data_with_offset(0, 9)
                .build()
                .into(),
            MetadataFactory::set_info()
                .description("Test")
                .build()
                .into(),
            MetadataFactory::add_data()
                .prev_offset(Some(9))
                .some_new_data_with_offset(10, 19)
                .build()
                .into(),
            MetadataFactory::add_data()
                .prev_offset(Some(19))
                .some_new_data_with_offset(20, 29)
                .build()
                .into(),
        ];

        let mut block_hashes = vec![create_result.head.clone()];
        for event in events {
            let commit_result = create_result
                .dataset
                .commit_event(
                    event,
                    odf::dataset::CommitOpts {
                        check_object_refs: false,
                        ..odf::dataset::CommitOpts::default()
                    },
                )
                .await
                .unwrap();
            block_hashes.push(commit_result.new_head);
        }

        (create_result.dataset_handle.id, block_hashes)
    }

    /// Removes the indexed blocks, as if the dataset was never indexed
    async fn drop_block_index(&self, dataset_id: &odf::DatasetID) {
        self.catalog_authorized
            .get_one::<dyn DatasetKeyBlockRepository>()
            .unwrap()
            .delete_all_key_blocks_for_ref(dataset_id, &odf::BlockRef::Head)
            .await
            .unwrap();
        self.catalog_authorized
            .get_one::<dyn DatasetDataBlockRepository>()
            .unwrap()
            .delete_all_data_blocks_for_ref(dataset_id, &odf::BlockRef::Head)
            .await
            .unwrap();
    }

    fn filtered_blocks_request(
        dataset_id: &odf::DatasetID,
        page: usize,
        per_page: usize,
        filter: &str,
    ) -> String {
        indoc!(
            r#"
            {
                datasets {
                    byId (datasetId: "<id>") {
                        metadata {
                            chain {
                                blocks (page: <page>, perPage: <perPage>, filter: <filter>) {
                                    totalCount
                                    pageInfo { hasNextPage currentPage totalPages }
                                    nodes {
                                        sequenceNumber
                                        event { __typename }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        )
        .replace("<id>", &dataset_id.to_string())
        .replace("<page>", &page.to_string())
        .replace("<perPage>", &per_page.to_string())
        .replace("<filter>", filter)
    }

    /// Returns the `blocks` connection of the response
    async fn query_filtered_blocks(
        &self,
        dataset_id: &odf::DatasetID,
        page: usize,
        per_page: usize,
        filter: &str,
    ) -> serde_json::Value {
        let res = self
            .execute_authorized_query(Self::filtered_blocks_request(
                dataset_id, page, per_page, filter,
            ))
            .await;
        assert!(res.is_ok(), "{res:?}");

        let mut data = res.data.into_json().unwrap();
        data["datasets"]["byId"]["metadata"]["chain"]["blocks"].take()
    }

    /// YAML encoding of the head block, as returned by `encoded`
    async fn query_head_block_yaml(&self, dataset_id: &odf::DatasetID) -> String {
        let request_code = indoc!(
            r#"
            {
                datasets {
                    byId (datasetId: "<id>") {
                        metadata {
                            chain {
                                blocks (page: 0, perPage: 1) {
                                    nodes {
                                        encoded(encoding: YAML) {
                                            content
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        )
        .replace("<id>", &dataset_id.to_string());

        let res = self
            .execute_authorized_query(async_graphql::Request::new(request_code))
            .await;
        assert!(res.is_ok(), "{res:?}");

        let data = res.data.into_json().unwrap();
        data["datasets"]["byId"]["metadata"]["chain"]["blocks"]["nodes"][0]["encoded"]["content"]
            .as_str()
            .unwrap()
            .to_string()
    }

    pub async fn get_dataset(&self, hdl: &odf::DatasetHandle) -> ResolvedDataset {
        let dataset_registry = self
            .catalog_authorized
            .get_one::<dyn DatasetRegistry>()
            .unwrap();
        dataset_registry.get_dataset_by_handle(hdl).await
    }
}

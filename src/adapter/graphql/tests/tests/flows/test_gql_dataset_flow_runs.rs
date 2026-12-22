// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use async_graphql::{Name, Value, Variables, value};
use chrono::{DateTime, Duration, Utc};
use futures::TryStreamExt;
use indoc::indoc;
use kamu_accounts::DEFAULT_ACCOUNT_NAME_STR;
use kamu_adapter_flow_dataset::{
    DATASET_RESOURCE_TYPE,
    DatasetResourceUpdateDetails,
    DatasetUpdateSource,
    FLOW_TYPE_DATASET_INGEST,
    FlowConfigRulePush,
};
use kamu_adapter_graphql::schema_quiet;
use kamu_adapter_task_dataset::*;
use kamu_core::{
    CompactionResult,
    PollingIngestResultUpToDate,
    PullResultUpToDate,
    PushIngestResultUpToDate,
    ResetResult,
    TenancyConfig,
};
use kamu_datasets::{
    CreateDatasetResult,
    DatasetReferenceRepository,
    DatasetRegistry,
    DatasetRegistryExt,
};
use kamu_flow_system::*;
use kamu_task_system::{self as ts, TaskError};
use odf::dataset::MetadataChainIncrementInterval;
use odf::metadata::testing::MetadataFactory;
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::utils::{
    BaseGQLFlowRunsHarness,
    FlowRunsHarnessOverrides,
    GraphQLQueryRequest,
    ResetFlowMode,
    expect_anonymous_access_error,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_trigger_ingest_root_dataset() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerIngestFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "0",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let schedule_time = harness.now();

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetPollingIngest",
                                            "ingestResult": null,
                                            "pollingSource": {
                                                "fetch": {
                                                    "__typename": "FetchStepUrl"
                                                }
                                            }
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": null,
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": null,
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let flow_task_id = harness.mimic_flow_scheduled("0", schedule_time).await;
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, "0")]);

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetPollingIngest",
                                            "ingestResult": null,
                                            "pollingSource": {
                                                "fetch": {
                                                    "__typename": "FetchStepUrl"
                                                }
                                            }
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": {
                                            "__typename": "FlowStartConditionExecutor",
                                            "taskId": "0",
                                        },
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetPollingIngest",
                                            "ingestResult": null,
                                            "pollingSource": {
                                                "fetch": {
                                                    "__typename": "FetchStepUrl"
                                                }
                                            }
                                        },
                                        "status": "RUNNING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [
                                            "0"
                                        ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let complete_time = harness.now();
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time,
            ts::TaskOutcome::Success(
                TaskResultDatasetUpdate::Updated {
                    old_head: Some(odf::Multihash::from_digest_sha3_256(b"old-slice")),
                    new_head: odf::Multihash::from_digest_sha3_256(b"new-slice"),
                    has_more: false,
                    increment: MetadataChainIncrementInterval {
                        num_blocks: 1,
                        num_records: 12,
                        updated_watermark: None,
                    },
                }
                .into_task_result(),
            ),
        )
        .await;

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetPollingIngest",
                                            "ingestResult": {
                                                "__typename": "FlowDescriptionUpdateResultSuccess",
                                                "numBlocks": 1,
                                                "numRecords": 12,
                                            },
                                            "pollingSource": {
                                                "fetch": {
                                                    "__typename": "FetchStepUrl"
                                                }
                                            }
                                        },
                                        "status": "FINISHED",
                                        "outcome": {
                                            "message": "SUCCESS",
                                        },
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": complete_time.to_rfc3339(),
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_trigger_reset_root_dataset_flow() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_root_result = harness.create_root_dataset(foo_alias).await;

    let root_dataset_blocks: Vec<_> = create_root_result
        .dataset
        .as_metadata_chain()
        .iter_blocks_interval((&create_root_result.head).into(), None, false)
        .try_collect()
        .await
        .unwrap();

    let response = harness
        .trigger_reset_flow_mutation(
            &create_root_result.handle.did,
            ResetFlowMode::Custom {
                new_head_hash: &root_dataset_blocks[1].0,
            },
            &root_dataset_blocks[0].0,
        )
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerResetFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "0",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let schedule_time = harness.now();
    let flow_task_id = harness.mimic_flow_scheduled("0", schedule_time).await;
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, "0")]);

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;

    let complete_time = harness.now();
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time,
            ts::TaskOutcome::Success(
                TaskResultDatasetReset {
                    reset_result: ResetResult {
                        old_head: Some(root_dataset_blocks[0].0.clone()),
                        new_head: root_dataset_blocks[1].0.clone(),
                    },
                }
                .into_task_result(),
            ),
        )
        .await;

    let response = harness
        .list_flows_query(&create_root_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_root_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetReset",
                                            "resetResult": {
                                                "newHead": &root_dataset_blocks[1].0,
                                            },
                                        },
                                        "status": "FINISHED",
                                        "outcome": {
                                            "message": "SUCCESS"
                                        },
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": complete_time.to_rfc3339(),
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": {
                                            "mode": {
                                                "newHeadHash": &root_dataset_blocks[1].0,
                                            },
                                            "oldHeadHash": &root_dataset_blocks[0].0,
                                        },
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_trigger_reset_root_dataset_flow_with_invalid_head() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_root_result = harness.create_root_dataset(foo_alias).await;

    let new_invalid_head = odf::Multihash::from_digest_sha3_256(b"new_invalid_head");
    let old_invalid_head = odf::Multihash::from_digest_sha3_256(b"old_invalid_head");

    let response = harness
        .trigger_reset_flow_mutation(
            &create_root_result.handle.did,
            ResetFlowMode::Custom {
                new_head_hash: &new_invalid_head,
            },
            &old_invalid_head,
        )
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerResetFlow": {
                                "__typename": "FlowPreconditionsNotMet",
                                "message": "Flow didn't meet preconditions: 'New head hash not found'"
                            }
                        }
                    }
                }
            }
        })
    );

    let root_dataset_blocks: Vec<_> = create_root_result
        .dataset
        .as_metadata_chain()
        .iter_blocks_interval((&create_root_result.head).into(), None, false)
        .try_collect()
        .await
        .unwrap();

    let response = harness
        .trigger_reset_flow_mutation(
            &create_root_result.handle.did,
            ResetFlowMode::Custom {
                new_head_hash: &root_dataset_blocks[0].0,
            },
            &root_dataset_blocks[1].0,
        )
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerResetFlow": {
                                "__typename": "FlowPreconditionsNotMet",
                                "message": "Flow didn't meet preconditions: 'Provided head hash is already a head block'"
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
async fn test_trigger_execute_transform_derived_dataset() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    harness.create_root_dataset(foo_alias.clone()).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let create_derived_result = harness
        .create_derived_dataset(bar_alias, &[foo_alias])
        .await;

    let response = harness
        .trigger_transform_flow_mutation(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerTransformFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "0",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let schedule_time = harness.now();

    let response = harness
        .list_flows_query(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_derived_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetExecuteTransform",
                                            "transformResult": null,
                                            "transform": {
                                                "inputs": [
                                                    {
                                                        "alias": "foo"
                                                    }
                                                ],
                                                "transform": {
                                                    "__typename": "TransformSql",
                                                    "engine": "some_engine"
                                                }
                                            }
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": null,
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": null,
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let flow_task_id = harness.mimic_flow_scheduled("0", schedule_time).await;
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, "0")]);

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;

    let complete_time = harness.now();
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time,
            ts::TaskOutcome::Success(
                TaskResultDatasetUpdate::Updated {
                    old_head: Some(odf::Multihash::from_digest_sha3_256(b"old-slice")),
                    new_head: odf::Multihash::from_digest_sha3_256(b"new-slice"),
                    has_more: false,
                    increment: MetadataChainIncrementInterval {
                        num_blocks: 1,
                        num_records: 5,
                        updated_watermark: None,
                    },
                }
                .into_task_result(),
            ),
        )
        .await;

    let response = harness
        .list_flows_query(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_derived_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetExecuteTransform",
                                            "transformResult": {
                                                "__typename": "FlowDescriptionUpdateResultSuccess",
                                                "numBlocks": 1,
                                                "numRecords": 5,
                                            },
                                            "transform": {
                                                "inputs": [
                                                    {
                                                        "alias": "foo"
                                                    }
                                                ],
                                                "transform": {
                                                    "__typename": "TransformSql",
                                                    "engine": "some_engine"
                                                }
                                            }
                                        },
                                        "status": "FINISHED",
                                        "outcome": {
                                            "message": "SUCCESS"
                                        },
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": complete_time.to_rfc3339(),
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_trigger_compaction_root_dataset() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_compaction_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerCompactionFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "0",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let schedule_time = harness.now();

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetHardCompaction",
                                            "compactionResult": null,
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": null,
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": null,
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let flow_task_id = harness.mimic_flow_scheduled("0", schedule_time).await;
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, "0")]);

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetHardCompaction",
                                            "compactionResult": null,
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": {
                                            "__typename": "FlowStartConditionExecutor",
                                            "taskId": "0",
                                        },
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetHardCompaction",
                                            "compactionResult": null,
                                        },
                                        "status": "RUNNING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let complete_time = harness.now();

    let new_head = odf::Multihash::from_digest_sha3_256(b"new-slice");
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time,
            ts::TaskOutcome::Success(
                TaskResultDatasetHardCompact {
                    compaction_result: CompactionResult::Success {
                        old_head: odf::Multihash::from_digest_sha3_256(b"old-slice"),
                        new_head: new_head.clone(),
                        old_num_blocks: 5,
                        new_num_blocks: 4,
                    },
                }
                .into_task_result(),
            ),
        )
        .await;

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetHardCompaction",
                                            "compactionResult": {
                                                "originalBlocksCount": 5,
                                                "resultingBlocksCount": 4,
                                                "newHead": new_head
                                            },
                                        },
                                        "status": "FINISHED",
                                        "outcome": {
                                            "message": "SUCCESS"
                                        },
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": complete_time.to_rfc3339(),
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_trigger_reset_to_metadata_root_dataset() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_reset_to_metadata_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerResetToMetadataFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "0",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let schedule_time = harness.now();

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetResetToMetadata",
                                            "resetToMetadataResult": null,
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": null,
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": null,
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let flow_task_id = harness.mimic_flow_scheduled("0", schedule_time).await;
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, "0")]);

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetResetToMetadata",
                                            "resetToMetadataResult": null,
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": {
                                            "__typename": "FlowStartConditionExecutor",
                                            "taskId": "0",
                                        },
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetResetToMetadata",
                                            "resetToMetadataResult": null,
                                        },
                                        "status": "RUNNING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let complete_time = harness.now();

    let new_head = odf::Multihash::from_digest_sha3_256(b"new-slice");
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time,
            ts::TaskOutcome::Success(
                TaskResultDatasetResetToMetadata {
                    compaction_metadata_only_result: CompactionResult::Success {
                        old_head: odf::Multihash::from_digest_sha3_256(b"old-slice"),
                        new_head: new_head.clone(),
                        old_num_blocks: 5,
                        new_num_blocks: 4,
                    },
                }
                .into_task_result(),
            ),
        )
        .await;

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetResetToMetadata",
                                            "resetToMetadataResult": {
                                                "originalBlocksCount": 5,
                                                "resultingBlocksCount": 4,
                                                "newHead": new_head
                                            },
                                        },
                                        "status": "FINISHED",
                                        "outcome": {
                                            "message": "SUCCESS"
                                        },
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": complete_time.to_rfc3339(),
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_list_flows_with_filters_and_pagination() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    harness
        .trigger_compaction_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    // Pure listing

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlows {
                                        nodes {
                                            flowId
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string()
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "1",
                                    },
                                    {
                                        "flowId": "0",
                                    }
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Split on 2 pages by 1 element

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlows(perPage: 1, page: 1) {
                                        nodes {
                                            flowId
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string()
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                    }
                                ],
                                "pageInfo": {
                                    "currentPage": 1,
                                    "totalPages": 2,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Filter by flow type

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlows(
                                        filters: {
                                            byProcessType: {
                                                primary: {
                                                    byFlowTypes: ["HARD_COMPACTION"]
                                                }
                                            }
                                        }
                                    ) {
                                        nodes {
                                            flowId
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string()
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "1",
                                    }
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Filter by flow status

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlows(
                                        filters: {
                                            byStatus: ["WAITING"]
                                        }
                                    ) {
                                        nodes {
                                            flowId
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string()
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "1",
                                    },
                                    {
                                        "flowId": "0",
                                    }
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Filter by initiator

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!, $accountIds: [AccountID!]) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlows(
                                        filters: {
                                            byInitiator: { accounts: $accountIds }
                                        }
                                    ) {
                                        nodes {
                                            flowId
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string(),
                "accountIds": [harness.logged_account_id().to_string()],
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "1",
                                    },
                                    {
                                        "flowId": "0",
                                    }
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlows(
                                        filters: {
                                            byInitiator: { system: true }
                                        }
                                    ) {
                                        nodes {
                                            flowId
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string()
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 0,
                                }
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
async fn test_list_flows_with_ordering() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;
    let response_json = response.data.into_json().unwrap();
    let flow_id_0 = harness
        .extract_flow_id_from_trigger_response(&response_json, "triggerIngestFlow")
        .to_owned();

    let response = harness
        .trigger_compaction_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;
    let response_json = response.data.into_json().unwrap();
    let flow_id_1 = harness
        .extract_flow_id_from_trigger_response(&response_json, "triggerCompactionFlow")
        .to_owned();

    let response = harness
        .trigger_reset_to_metadata_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;
    let response_json = response.data.into_json().unwrap();
    let flow_id_2 = harness
        .extract_flow_id_from_trigger_response(&response_json, "triggerResetToMetadataFlow")
        .to_owned();

    let now = harness.now();
    let earliest_scheduled_at = now + Duration::minutes(10);
    let middle_scheduled_at = now + Duration::minutes(20);
    let latest_scheduled_at = now + Duration::minutes(30);

    harness
        .reschedule_waiting_flow(&flow_id_1, now + Duration::seconds(1), latest_scheduled_at)
        .await;
    harness
        .reschedule_waiting_flow(
            &flow_id_0,
            now + Duration::seconds(2),
            earliest_scheduled_at,
        )
        .await;
    harness
        .reschedule_waiting_flow(&flow_id_2, now + Duration::seconds(3), middle_scheduled_at)
        .await;

    let response = harness
        .list_flows_ordered_query(
            &create_result.handle.did,
            Some(value!("SCHEDULED_FOR_ACTIVATION")),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": flow_id_0,
                                        "timing": {
                                            "scheduledAt": earliest_scheduled_at.to_rfc3339(),
                                        },
                                    },
                                    {
                                        "flowId": flow_id_2,
                                        "timing": {
                                            "scheduledAt": middle_scheduled_at.to_rfc3339(),
                                        },
                                    },
                                    {
                                        "flowId": flow_id_1,
                                        "timing": {
                                            "scheduledAt": latest_scheduled_at.to_rfc3339(),
                                        },
                                    },
                                ],
                            }
                        }
                    }
                }
            }
        })
    );

    let response = harness
        .list_flows_ordered_query(&create_result.handle.did, Some(value!("QUEUE")))
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": flow_id_2,
                                        "timing": {
                                            "scheduledAt": middle_scheduled_at.to_rfc3339(),
                                        },
                                    },
                                    {
                                        "flowId": flow_id_0,
                                        "timing": {
                                            "scheduledAt": earliest_scheduled_at.to_rfc3339(),
                                        },
                                    },
                                    {
                                        "flowId": flow_id_1,
                                        "timing": {
                                            "scheduledAt": latest_scheduled_at.to_rfc3339(),
                                        },
                                    },
                                ],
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
async fn test_list_flows_with_webhooks() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let subscription_alpha_id = harness
        .create_webhook_for_dataset_updates(&create_result.handle.did, "alpha")
        .await;

    let subscription_beta_id = harness
        .create_webhook_for_dataset_updates(&create_result.handle.did, "beta")
        .await;

    harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    harness
        .trigger_webhook_flow(&create_result.handle.did, subscription_alpha_id)
        .await;
    harness
        .trigger_webhook_flow(&create_result.handle.did, subscription_beta_id)
        .await;

    // Pure listing

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlows {
                                        nodes {
                                            flowId
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string()
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "2",
                                    },
                                    {
                                        "flowId": "1",
                                    },
                                    {
                                        "flowId": "0",
                                    }
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Filter by all webhooks

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlows(
                                        filters: {
                                            byProcessType: {
                                                webhooks: {
                                                    subscriptionIds: []
                                                }
                                            }
                                        }
                                    ) {
                                        nodes {
                                            flowId
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string()
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "2",
                                    },
                                    {
                                        "flowId": "1",
                                    },
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Filter by particular webhook

    let request_code = indoc!(
        r#"
        query($datasetId: DatasetID!, $subscriptionId: WebhookSubscriptionID!) {
            datasets {
                byId (datasetId: $datasetId) {
                    flows {
                        runs {
                            listFlows(
                                filters: {
                                    byProcessType: {
                                        webhooks: {
                                            subscriptionIds: [ $subscriptionId ]
                                        }
                                    }
                                }
                            ) {
                                nodes {
                                    flowId
                                }
                                pageInfo {
                                    currentPage
                                    totalPages
                                }
                            }
                        }
                    }
                }
            }
        }
        "#
    );

    // Alpha first
    let response = GraphQLQueryRequest::new(
        request_code,
        Variables::from_json(json!({
            "datasetId": create_result.handle.did.to_string(),
            "subscriptionId": subscription_alpha_id.to_string(),
        })),
    )
    .execute(&schema, &harness.catalog_authorized)
    .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "1",
                                    },
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Beta second - same query, different variable
    let response = GraphQLQueryRequest::new(
        request_code,
        Variables::from_json(json!({
            "datasetId": create_result.handle.did.to_string(),
            "subscriptionId": subscription_beta_id.to_string(),
        })),
    )
    .execute(&schema, &harness.catalog_authorized)
    .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "2",
                                    },
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_list_flow_initiators() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    harness
        .trigger_compaction_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    // Pure initiator listing

    assert_eq!(
        GraphQLQueryRequest::new(
            indoc!(
                r#"
                query($datasetId: DatasetID!) {
                    datasets {
                        byId (datasetId: $datasetId) {
                            flows {
                                runs {
                                    listFlowInitiators {
                                        nodes {
                                            accountName
                                        }
                                        pageInfo {
                                            currentPage
                                            totalPages
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "#
            ),
            Variables::from_json(json!({
                "datasetId": create_result.handle.did.to_string()
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await
        .data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlowInitiators": {
                                "nodes": [
                                    {
                                        "accountName": "kamu",
                                    },
                                ],
                                "pageInfo": {
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_conditions_not_met_for_flows() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_root_result = harness.create_root_dataset_no_source(foo_alias).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let create_derived_result = harness.create_derived_dataset_no_transform(bar_alias).await;

    ////

    let response = harness
        .trigger_ingest_flow_mutation(&create_root_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerIngestFlow": {
                                "__typename": "FlowPreconditionsNotMet",
                                "message": "Flow didn't meet preconditions: 'No SetPollingSource event defined'",
                            }
                        }
                    }
                }
            }
        })
    );

    ////

    let response = harness
        .trigger_transform_flow_mutation(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerTransformFlow": {
                                "__typename": "FlowPreconditionsNotMet",
                                "message": "Flow didn't meet preconditions: 'No SetTransform event defined'",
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
async fn test_incorrect_dataset_kinds_for_flow_type() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_root_result = harness.create_root_dataset(foo_alias.clone()).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let create_derived_result = harness
        .create_derived_dataset(bar_alias, &[foo_alias])
        .await;

    ////

    let response = harness
        .trigger_transform_flow_mutation(&create_root_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerTransformFlow": {
                                "__typename": "FlowIncompatibleDatasetKind",
                                "message": "Expected a Derivative dataset, but a Root dataset was provided",
                            }
                        }
                    }
                }
            }
        })
    );

    ////

    let response = harness
        .trigger_ingest_flow_mutation(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerIngestFlow": {
                                "__typename": "FlowIncompatibleDatasetKind",
                                "message": "Expected a Root dataset, but a Derivative dataset was provided",
                            }
                        }
                    }
                }
            }
        })
    );

    ////

    let response = harness
        .trigger_compaction_flow_mutation(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerCompactionFlow": {
                                "__typename": "FlowIncompatibleDatasetKind",
                                "message": "Expected a Root dataset, but a Derivative dataset was provided",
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
async fn test_cancel_ingest_root_dataset() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let response_json = response.data.into_json().unwrap();
    let flow_id =
        harness.extract_flow_id_from_trigger_response(&response_json, "triggerIngestFlow");
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id)]);

    let task_id = harness.mimic_flow_scheduled(flow_id, Utc::now()).await;
    harness
        .mimic_task_running(task_id, flow_task_metadata, Utc::now())
        .await;

    // Cancellation
    let response = harness
        .cancel_scheduled_tasks_mutation(&create_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "cancelFlowRun": {
                                "__typename": "CancelFlowRunSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": flow_id,
                                    "status": "FINISHED",
                                    "outcome": {
                                        "message": "ABORTED"
                                    },
                                }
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
async fn test_cancel_running_transform_derived_dataset() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    harness.create_root_dataset(foo_alias.clone()).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let create_derived_result = harness
        .create_derived_dataset(bar_alias, &[foo_alias])
        .await;

    let response = harness
        .trigger_transform_flow_mutation(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let response_json = response.data.into_json().unwrap();
    let flow_id =
        harness.extract_flow_id_from_trigger_response(&response_json, "triggerTransformFlow");
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id)]);

    let task_id = harness.mimic_flow_scheduled(flow_id, Utc::now()).await;
    harness
        .mimic_task_running(task_id, flow_task_metadata, Utc::now())
        .await;

    // Cancellation

    let response = harness
        .cancel_scheduled_tasks_mutation(&create_derived_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "cancelFlowRun": {
                                "__typename": "CancelFlowRunSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": flow_id,
                                    "status": "FINISHED",
                                    "outcome": {
                                        "message": "ABORTED"
                                    },
                                }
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
async fn test_cancel_hard_compaction_root_dataset() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_compaction_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let response_json = response.data.into_json().unwrap();
    let flow_id =
        harness.extract_flow_id_from_trigger_response(&response_json, "triggerCompactionFlow");
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id)]);

    let task_id = harness.mimic_flow_scheduled(flow_id, Utc::now()).await;
    harness
        .mimic_task_running(task_id, flow_task_metadata, Utc::now())
        .await;

    // Cancellation

    let response = harness
        .cancel_scheduled_tasks_mutation(&create_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "cancelFlowRun": {
                                "__typename": "CancelFlowRunSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": flow_id,
                                    "status": "FINISHED",
                                    "outcome": {
                                        "message": "ABORTED"
                                    },
                                }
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
async fn test_cancel_wrong_flow_id_fails() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .cancel_scheduled_tasks_mutation(&create_result.handle.did, "5")
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "cancelFlowRun": {
                                "__typename": "FlowNotFound",
                                "message": "Flow '5' was not found",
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
async fn test_cancel_foreign_flow_fails() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_root_result = harness.create_root_dataset(foo_alias.clone()).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let create_derived_result = harness
        .create_derived_dataset(bar_alias, &[foo_alias])
        .await;

    let response = harness
        .trigger_ingest_flow_mutation(&create_root_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let response_json = response.data.into_json().unwrap();
    let flow_id =
        harness.extract_flow_id_from_trigger_response(&response_json, "triggerIngestFlow");

    // Cancellation of foreign flow

    let response = harness
        .cancel_scheduled_tasks_mutation(&create_derived_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "cancelFlowRun": {
                                "__typename": "FlowNotFound",
                                "message": "Flow '0' was not found",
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
async fn test_cancel_waiting_flow() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let res_json = response.data.into_json().unwrap();
    let flow_id = res_json["datasets"]["byId"]["flows"]["runs"]["triggerIngestFlow"]["flow"]
        ["flowId"]
        .as_str()
        .unwrap();

    // Note: no scheduling of tasks, waiting!

    // Cancellation

    let response = harness
        .cancel_scheduled_tasks_mutation(&create_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "cancelFlowRun": {
                                "__typename": "CancelFlowRunSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": flow_id,
                                    "status": "FINISHED",
                                    "outcome": {
                                        "message": "ABORTED"
                                    },
                                }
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
async fn test_cancel_already_aborted_flow() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let res_json = response.data.into_json().unwrap();
    let flow_id = res_json["datasets"]["byId"]["flows"]["runs"]["triggerIngestFlow"]["flow"]
        ["flowId"]
        .as_str()
        .unwrap();
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id)]);

    let task_id = harness.mimic_flow_scheduled(flow_id, Utc::now()).await;
    harness
        .mimic_task_running(task_id, flow_task_metadata, Utc::now())
        .await;

    // First Cancellation

    harness
        .cancel_scheduled_tasks_mutation(&create_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    // Apply 2nd time
    let response = harness
        .cancel_scheduled_tasks_mutation(&create_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "cancelFlowRun": {
                                "__typename": "CancelFlowRunSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": flow_id,
                                    "status": "FINISHED",
                                    "outcome": {
                                        "message": "ABORTED"
                                    },
                                }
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
async fn test_cancel_already_succeeded_flow() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let response_json = response.data.into_json().unwrap();
    let flow_id =
        harness.extract_flow_id_from_trigger_response(&response_json, "triggerIngestFlow");
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id)]);

    let flow_task_id = harness.mimic_flow_scheduled(flow_id, Utc::now()).await;
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), Utc::now())
        .await;
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            Utc::now(),
            ts::TaskOutcome::Success(ts::TaskResult::empty()),
        )
        .await;

    // Cancellation

    let response = harness
        .cancel_scheduled_tasks_mutation(&create_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "cancelFlowRun": {
                                "__typename": "CancelFlowRunSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": flow_id,
                                    "status": "FINISHED",
                                    "outcome": {
                                        "message": "SUCCESS"
                                    },
                                }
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
async fn test_history_of_completed_ingest_flow() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;
    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let response_json = response.data.into_json().unwrap();
    let flow_id =
        harness.extract_flow_id_from_trigger_response(&response_json, "triggerIngestFlow");
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id)]);

    harness
        .mimic_flow_secondary_activation_cause(
            flow_id,
            FlowActivationCause::AutoPolling(FlowActivationCauseAutoPolling {
                activation_time: Utc::now(),
            }),
        )
        .await;

    let flow_task_id = harness.mimic_flow_scheduled(flow_id, Utc::now()).await;
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), Utc::now())
        .await;
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            Utc::now(),
            ts::TaskOutcome::Success(ts::TaskResult::empty()),
        )
        .await;

    let response = harness
        .flow_history_query(&create_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "getFlow": {
                                "__typename": "GetFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "history": [
                                        {
                                            "__typename": "FlowEventInitiated",
                                            "eventId": "1",
                                            "activationCause": {
                                                "__typename": "FlowActivationCauseManual"
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventScheduledForActivation",
                                            "eventId": "2",
                                        },
                                        {
                                            "__typename": "FlowEventActivationCauseAdded",
                                            "eventId": "3",
                                            "activationCause": {
                                                "__typename": "FlowActivationCauseAutoPolling",
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventStartConditionUpdated",
                                            "eventId": "4",
                                            "startCondition": {
                                                "__typename" : "FlowStartConditionExecutor"
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "5",
                                            "taskId": "0",
                                            "taskStatus": "QUEUED",
                                            "task": {
                                                "taskId": "0",
                                            },
                                            "nextAttemptAt": null,
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "6",
                                            "taskId": "0",
                                            "taskStatus": "RUNNING",
                                            "task": {
                                                "taskId": "0",
                                            },
                                            "nextAttemptAt": null,
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "7",
                                            "taskId": "0",
                                            "taskStatus": "FINISHED",
                                            "task": {
                                                "taskId": "0",
                                            },
                                            "nextAttemptAt": null,
                                        },
                                        {
                                            "__typename": "FlowEventCompleted",
                                            "eventId": "8",
                                        }
                                    ]
                                }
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
async fn test_history_shows_details_of_a_finished_legacy_task() {
    let (harness, foo_id, flow_id) = FlowRunsHarness::with_ingest_flow().await;
    let times = TaskTimes::starting_at(harness.now());

    let task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id.to_string())]);
    let task_id = harness
        .mimic_flow_scheduled(&flow_id.to_string(), times.created_at)
        .await;
    harness
        .mimic_task_running(task_id, task_metadata.clone(), times.ran_at)
        .await;
    harness
        .mimic_task_completed(
            task_id,
            task_metadata,
            times.finished_at,
            ts::TaskOutcome::Success(ts::TaskResult::empty()),
        )
        .await;

    assert_eq!(
        harness.last_task_in_history(&foo_id, flow_id).await,
        times.succeeded_task(task_id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_history_shows_details_of_a_finished_task_resource() {
    let (harness, foo_id, flow_id) = FlowRunsHarness::with_ingest_flow().await;
    let times = TaskTimes::starting_at(harness.now());

    let task_id = harness
        .mimic_task_resource(flow_id, &times, |flow, task_id| {
            let outcome = ts::TaskOutcome::Success(ts::TaskResult::empty());
            flow.on_task_finished(times.finished_at, task_id, outcome)
                .unwrap();
        })
        .await;

    assert_eq!(
        harness.last_task_in_history(&foo_id, flow_id).await,
        times.succeeded_task(task_id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_history_shows_the_message_of_a_failed_task_resource() {
    let (harness, foo_id, flow_id) = FlowRunsHarness::with_ingest_flow().await;
    let times = TaskTimes::starting_at(harness.now());

    let task_id = harness
        .mimic_task_resource(flow_id, &times, |flow, task_id| {
            let error = ts::TaskError::general("Connection refused", false);
            flow.on_task_finished(times.finished_at, task_id, ts::TaskOutcome::Failed(error))
                .unwrap();
        })
        .await;

    assert_eq!(
        harness.last_task_in_history(&foo_id, flow_id).await,
        times.failed_task(task_id, "Connection refused", false)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_history_shows_details_of_a_cancelled_task_resource() {
    let (harness, foo_id, flow_id) = FlowRunsHarness::with_ingest_flow().await;
    let times = TaskTimes::starting_at(harness.now());

    let task_id = harness
        .mimic_task_resource(flow_id, &times, |flow, task_id| {
            flow.on_task_finished(times.finished_at, task_id, ts::TaskOutcome::Cancelled)
                .unwrap();
        })
        .await;

    assert_eq!(
        harness.last_task_in_history(&foo_id, flow_id).await,
        times.cancelled_task(task_id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_history_shows_the_task_resource_of_an_aborted_flow_as_cancelled() {
    let (harness, foo_id, flow_id) = FlowRunsHarness::with_ingest_flow().await;
    let times = TaskTimes::starting_at(harness.now());

    let task_id = harness
        .mimic_task_resource(flow_id, &times, |flow, _| {
            flow.abort(times.finished_at).unwrap();
        })
        .await;

    assert_eq!(
        harness.last_task_in_history(&foo_id, flow_id).await,
        times.cancelled_task(task_id)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_history_of_completed_transform_flow() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let foo_result = harness.create_root_dataset(foo_alias.clone()).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let bar_result = harness
        .create_derived_dataset(bar_alias, &[foo_alias])
        .await;

    let response = harness
        .trigger_transform_flow_mutation(&bar_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let response_json = response.data.into_json().unwrap();
    let flow_id =
        harness.extract_flow_id_from_trigger_response(&response_json, "triggerTransformFlow");
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, flow_id)]);

    harness
        .mimic_flow_secondary_activation_cause(
            flow_id,
            FlowActivationCause::ResourceUpdate(FlowActivationCauseResourceUpdate {
                activation_time: Utc::now(),
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                changes: ResourceChanges::NewData(ResourceDataChanges {
                    blocks_added: 1,
                    records_added: 5,
                    new_watermark: None,
                }),
                details: serde_json::to_value(DatasetResourceUpdateDetails {
                    dataset_id: foo_result.handle.did.clone(),
                    source: DatasetUpdateSource::ExternallyDetectedChange,
                    new_head: odf::Multihash::from_digest_sha3_256(b"new-slice"),
                    old_head_maybe: Some(odf::Multihash::from_digest_sha3_256(b"old-slice")),
                })
                .unwrap(),
            }),
        )
        .await;

    harness
        .mimic_flow_secondary_activation_cause(
            flow_id,
            FlowActivationCause::ResourceUpdate(FlowActivationCauseResourceUpdate {
                activation_time: Utc::now(),
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                changes: ResourceChanges::NewData(ResourceDataChanges {
                    blocks_added: 1,
                    records_added: 5,
                    new_watermark: None,
                }),
                details: serde_json::to_value(DatasetResourceUpdateDetails {
                    dataset_id: foo_result.handle.did.clone(),
                    source: DatasetUpdateSource::UpstreamFlow {
                        flow_type: FLOW_TYPE_DATASET_INGEST.to_string(),
                        flow_id: FlowID::new(5),
                        maybe_flow_config_snapshot: None,
                    },
                    new_head: odf::Multihash::from_digest_sha3_256(b"new-slice"),
                    old_head_maybe: Some(odf::Multihash::from_digest_sha3_256(b"old-slice")),
                })
                .unwrap(),
            }),
        )
        .await;

    let flow_task_id = harness.mimic_flow_scheduled(flow_id, Utc::now()).await;
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), Utc::now())
        .await;
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            Utc::now(),
            ts::TaskOutcome::Success(ts::TaskResult::empty()),
        )
        .await;

    let response = harness
        .flow_history_query(&bar_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "getFlow": {
                                "__typename": "GetFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "history": [
                                        {
                                            "__typename": "FlowEventInitiated",
                                            "eventId": "1",
                                            "activationCause": {
                                                "__typename": "FlowActivationCauseManual"
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventScheduledForActivation",
                                            "eventId": "2",
                                        },
                                        {
                                            "__typename": "FlowEventActivationCauseAdded",
                                            "eventId": "3",
                                            "activationCause": {
                                                "__typename": "FlowActivationCauseDatasetUpdate",
                                                "datasetId": foo_result.handle.did.to_string(),
                                                "dataset": {
                                                    "id": foo_result.handle.did.to_string(),
                                                    "name": "foo"
                                                },
                                                "source": {
                                                    "__typename": "FlowActivationCauseDatasetUpdateSourceExternallyDetectedChange"
                                                }
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventActivationCauseAdded",
                                            "eventId": "4",
                                            "activationCause": {
                                                "__typename": "FlowActivationCauseDatasetUpdate",
                                                "datasetId": foo_result.handle.did.to_string(),
                                                "dataset": {
                                                    "id": foo_result.handle.did.to_string(),
                                                    "name": "foo"
                                                },
                                                "source": {
                                                    "__typename": "FlowActivationCauseDatasetUpdateSourceUpstreamFlow",
                                                    "flowId": "5"
                                                }
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventStartConditionUpdated",
                                            "eventId": "5",
                                            "startCondition": {
                                                "__typename" : "FlowStartConditionExecutor"
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "6",
                                            "taskId": "0",
                                            "taskStatus": "QUEUED",
                                            "task": {
                                                "taskId": "0",
                                            },
                                            "nextAttemptAt": null,
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "7",
                                            "taskId": "0",
                                            "taskStatus": "RUNNING",
                                            "task": {
                                                "taskId": "0",
                                            },
                                            "nextAttemptAt": null,
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "8",
                                            "taskId": "0",
                                            "taskStatus": "FINISHED",
                                            "task": {
                                                "taskId": "0",
                                            },
                                            "nextAttemptAt": null,
                                        },
                                        {
                                            "__typename": "FlowEventCompleted",
                                            "eventId": "9",
                                        }
                                    ]
                                }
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
async fn test_history_with_activation_cause_of_missing_dataset() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    harness.create_root_dataset(foo_alias.clone()).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let bar_result = harness
        .create_derived_dataset(bar_alias, &[foo_alias])
        .await;

    let response = harness
        .trigger_transform_flow_mutation(&bar_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let response_json = response.data.into_json().unwrap();
    let flow_id =
        harness.extract_flow_id_from_trigger_response(&response_json, "triggerTransformFlow");

    // Same as a deleted upstream: the cause outlives the dataset it names
    let missing_dataset_id = odf::DatasetID::new_seeded_ed25519(b"missing");
    harness
        .mimic_flow_secondary_activation_cause(
            flow_id,
            FlowActivationCause::ResourceUpdate(FlowActivationCauseResourceUpdate {
                activation_time: Utc::now(),
                resource_type: DATASET_RESOURCE_TYPE.to_string(),
                changes: ResourceChanges::NewData(ResourceDataChanges {
                    blocks_added: 1,
                    records_added: 5,
                    new_watermark: None,
                }),
                details: serde_json::to_value(DatasetResourceUpdateDetails {
                    dataset_id: missing_dataset_id.clone(),
                    source: DatasetUpdateSource::UpstreamFlow {
                        flow_type: FLOW_TYPE_DATASET_INGEST.to_string(),
                        flow_id: FlowID::new(5),
                        maybe_flow_config_snapshot: None,
                    },
                    new_head: odf::Multihash::from_digest_sha3_256(b"new-slice"),
                    old_head_maybe: Some(odf::Multihash::from_digest_sha3_256(b"old-slice")),
                })
                .unwrap(),
            }),
        )
        .await;

    let response = harness
        .flow_history_query(&bar_result.handle.did, flow_id)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert!(response.is_ok(), "{:?}", response.errors);
    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "getFlow": {
                                "__typename": "GetFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "history": [
                                        {
                                            "__typename": "FlowEventInitiated",
                                            "eventId": "1",
                                            "activationCause": {
                                                "__typename": "FlowActivationCauseManual"
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventScheduledForActivation",
                                            "eventId": "2",
                                        },
                                        {
                                            "__typename": "FlowEventActivationCauseAdded",
                                            "eventId": "3",
                                            "activationCause": {
                                                "__typename": "FlowActivationCauseDatasetUpdate",
                                                "datasetId": missing_dataset_id.to_string(),
                                                "dataset": null,
                                                "source": {
                                                    "__typename": "FlowActivationCauseDatasetUpdateSourceUpstreamFlow",
                                                    "flowId": "5"
                                                }
                                            }
                                        },
                                    ]
                                }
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
async fn test_execute_transform_flow_error_after_compaction() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_root_result = harness.create_root_dataset(foo_alias.clone()).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let create_derived_result = harness
        .create_derived_dataset(bar_alias, &[foo_alias])
        .await;

    let response = harness
        .trigger_compaction_flow_mutation_with_config(
            &create_root_result.handle.did,
            10000,
            1_000_000,
        )
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerCompactionFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "0",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let schedule_time = harness.now();
    let flow_task_id = harness.mimic_flow_scheduled("0", schedule_time).await;
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, "0")]);

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;
    let complete_time = harness.now();

    let new_head = odf::Multihash::from_digest_sha3_256(b"new-slice");
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time,
            ts::TaskOutcome::Success(
                TaskResultDatasetHardCompact {
                    compaction_result: CompactionResult::Success {
                        old_head: odf::Multihash::from_digest_sha3_256(b"old-slice"),
                        new_head: new_head.clone(),
                        old_num_blocks: 5,
                        new_num_blocks: 4,
                    },
                }
                .into_task_result(),
            ),
        )
        .await;

    let response = harness
        .list_flows_query(&create_root_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_root_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetHardCompaction",
                                            "compactionResult": {
                                                "originalBlocksCount": 5,
                                                "resultingBlocksCount": 4,
                                                "newHead": new_head
                                            },
                                        },
                                        "status": "FINISHED",
                                        "outcome": {
                                            "message": "SUCCESS"
                                        },
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": complete_time.to_rfc3339(),
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": {
                                            "__typename": "FlowConfigRuleCompaction",
                                            "maxSliceRecords": 10000,
                                            "maxSliceSize": 1_000_000,
                                        },
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let response = harness
        .trigger_transform_flow_mutation(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerTransformFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "1",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let schedule_time = harness.now();
    let flow_task_id = harness.mimic_flow_scheduled("1", schedule_time).await;
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, "1")]);

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;
    let complete_time = harness.now();
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time,
            ts::TaskOutcome::Failed(
                TaskErrorDatasetUpdate::InputDatasetCompacted(InputDatasetCompactedError {
                    dataset_id: create_root_result.handle.did.clone(),
                })
                .into_task_error(),
            ),
        )
        .await;

    let response = harness
        .list_flows_query(&create_derived_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "1",
                                        "datasetId": create_derived_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetExecuteTransform",
                                            "transform": {
                                                "inputs": [
                                                    {
                                                        "alias": "foo"
                                                    }
                                                ],
                                                "transform": {
                                                    "__typename": "TransformSql",
                                                    "engine": "some_engine",
                                                }
                                            },
                                            "transformResult": null,
                                        },
                                        "status": "FINISHED",
                                        "outcome": {
                                            "reason": {
                                                "message": "Input dataset was compacted",
                                                "inputDataset": {
                                                    "__typename": "DatasetAccessResultAccessible",
                                                    "dataset": {
                                                        "id": create_root_result.handle.did.to_string()
                                                    }
                                                }
                                            }
                                        },
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": schedule_time.to_rfc3339(),
                                            "runningSince": running_time.to_rfc3339(),
                                            "lastAttemptFinishedAt": complete_time.to_rfc3339(),
                                        },
                                        "taskIds": [ "1" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_anonymous_operation_fails() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_root_result = harness.create_root_dataset(foo_alias.clone()).await;

    let bar_alias: odf::DatasetAlias = "bar".parse().unwrap();
    let create_derived_result = harness
        .create_derived_dataset(bar_alias, &[foo_alias])
        .await;

    let mutation_requests = [
        harness.trigger_ingest_flow_mutation(&create_root_result.handle.did),
        harness.trigger_transform_flow_mutation(&create_derived_result.handle.did),
        harness.cancel_scheduled_tasks_mutation(&create_root_result.handle.did, "0"),
    ];

    for mutation_request in mutation_requests {
        let response = mutation_request
            .expect_error()
            .execute(&schema, &harness.catalog_anonymous)
            .await;

        expect_anonymous_access_error(response);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_config_snapshot_returned_correctly() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let response = harness
        .trigger_compaction_flow_mutation_with_config(&create_result.handle.did, 10000, 1_000_000)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerCompactionFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "0",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let schedule_time = harness.now();

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetHardCompaction",
                                            "compactionResult": null,
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": null,
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": null,
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": {
                                            "__typename": "FlowConfigRuleCompaction",
                                            "maxSliceRecords": 10000,
                                            "maxSliceSize": 1_000_000,
                                        },
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_trigger_ingest_root_dataset_with_retry_policy() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let schema = schema_quiet();

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    // Set ingest retry policy for the flow
    let response = harness
        .set_ingest_config(
            &create_result.handle.did,
            false,
            false,
            Some(value!({
                "maxAttempts": 2,
                "minDelay": {
                    "every": 1,
                    "unit": "MINUTES"
                },
                "backoffType": "FIXED"
            })),
        )
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "configs": {
                            "setIngestConfig": {
                                "__typename": "SetFlowConfigSuccess",
                                "message": "Success",
                                "config": {
                                    "__typename": "FlowConfiguration",
                                    "rule": {
                                        "__typename": "FlowConfigRuleIngest",
                                        "fetchUncacheable": false,
                                        "fetchNextIteration": false,
                                    },
                                    "retryPolicy": {
                                        "__typename": "FlowRetryPolicy",
                                        "maxAttempts": 2,
                                        "minDelay": {
                                            "every": 1,
                                            "unit": "MINUTES"
                                        },
                                        "backoffType": "FIXED"
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Trigger the flow manually

    let response = harness
        .trigger_ingest_flow_mutation(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "triggerIngestFlow": {
                                "__typename": "TriggerFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "__typename": "Flow",
                                    "flowId": "0",
                                    "status": "WAITING",
                                    "outcome": null
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Main run attempt: failure

    let schedule_time = harness.now();
    let flow_task_id = harness.mimic_flow_scheduled("0", schedule_time).await;
    let flow_task_metadata = ts::TaskMetadata::from(vec![(METADATA_TASK_FLOW_ID, "0")]);

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;

    let complete_time_0 = harness.now();
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata.clone(),
            complete_time_0,
            ts::TaskOutcome::Failed(TaskError::empty_recoverable()),
        )
        .await;

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    let next_scheduled_at_0 = complete_time_0 + Duration::minutes(1);

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetPollingIngest",
                                            "ingestResult": null,
                                            "pollingSource": {
                                                "fetch": {
                                                    "__typename": "FetchStepUrl"
                                                }
                                            }
                                        },
                                        "status": "RETRYING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": next_scheduled_at_0.to_rfc3339(),
                                            "awaitingExecutorSince": null,
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": complete_time_0.to_rfc3339(),
                                        },
                                        "taskIds": [ "0" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": {
                                            "fetchUncacheable": false,
                                            "__typename": "FlowConfigRuleIngest",
                                        },
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Retry attempt 1 - failure again

    let flow_task_id = harness.mimic_flow_scheduled("0", next_scheduled_at_0).await;

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;

    let complete_time_1 = harness.now();
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata.clone(),
            complete_time_1,
            ts::TaskOutcome::Failed(TaskError::empty_recoverable()),
        )
        .await;

    let next_scheduled_at_1 = complete_time_1 + Duration::minutes(1);

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetPollingIngest",
                                            "ingestResult": null,
                                            "pollingSource": {
                                                "fetch": {
                                                    "__typename": "FetchStepUrl"
                                                }
                                            }
                                        },
                                        "status": "RETRYING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": schedule_time.to_rfc3339(),
                                            "scheduledAt": next_scheduled_at_1.to_rfc3339(),
                                            "awaitingExecutorSince": null,
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": complete_time_1.to_rfc3339(),
                                        },
                                        "taskIds": [ "0", "1" ],
                                        "initiator": {
                                            "id": harness.logged_account_id().to_string(),
                                            "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                        },
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseManual",
                                            "initiator": {
                                                "id": harness.logged_account_id().to_string(),
                                                "accountName": DEFAULT_ACCOUNT_NAME_STR,
                                            }
                                        },
                                        "startCondition": null,
                                        "configSnapshot": {
                                            "fetchUncacheable": false,
                                            "__typename": "FlowConfigRuleIngest",
                                        },
                                        "relatedTrigger": null,
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    // Retry attempt 2 - success

    let flow_task_id = harness.mimic_flow_scheduled("0", next_scheduled_at_1).await;

    let running_time = harness.now();
    harness
        .mimic_task_running(flow_task_id, flow_task_metadata.clone(), running_time)
        .await;

    let complete_time_2 = harness.now();
    harness
        .mimic_task_completed(
            flow_task_id,
            flow_task_metadata,
            complete_time_2,
            ts::TaskOutcome::Success(
                TaskResultDatasetUpdate::Updated {
                    old_head: Some(odf::Multihash::from_digest_sha3_256(b"old-slice")),
                    new_head: odf::Multihash::from_digest_sha3_256(b"new-slice"),
                    has_more: false,
                    increment: MetadataChainIncrementInterval {
                        num_blocks: 1,
                        num_records: 12,
                        updated_watermark: None,
                    },
                }
                .into_task_result(),
            ),
        )
        .await;

    // Now, let's see flow history with these retries
    let response = harness
        .flow_history_query(&create_result.handle.did, "0" /* flowId */)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "getFlow": {
                                "__typename": "GetFlowSuccess",
                                "message": "Success",
                                "flow": {
                                    "history": [
                                        {
                                            "__typename": "FlowEventInitiated",
                                            "eventId": "1",
                                            "activationCause": {
                                                "__typename": "FlowActivationCauseManual",
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventScheduledForActivation",
                                            "eventId": "2",
                                        },
                                        {
                                            "__typename": "FlowEventStartConditionUpdated",
                                            "eventId": "3",
                                            "startCondition": {
                                                "__typename": "FlowStartConditionExecutor",
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "4",
                                            "taskId": "0",
                                            "taskStatus": "QUEUED",
                                            "task": {
                                                "taskId": "0"
                                            },
                                            "nextAttemptAt": null
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "5",
                                            "taskId": "0",
                                            "taskStatus": "RUNNING",
                                            "task": {
                                                "taskId": "0"
                                            },
                                            "nextAttemptAt": null
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "6",
                                            "taskId": "0",
                                            "taskStatus": "FINISHED",
                                            "task": {
                                                "taskId": "0"
                                            },
                                            "nextAttemptAt": next_scheduled_at_0.to_rfc3339()
                                        },
                                        {
                                            "__typename": "FlowEventStartConditionUpdated",
                                            "eventId": "7",
                                            "startCondition": {
                                                "__typename": "FlowStartConditionExecutor",
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "8",
                                            "taskId": "1",
                                            "taskStatus": "QUEUED",
                                            "task": {
                                                "taskId": "1"
                                            },
                                            "nextAttemptAt": null
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "9",
                                            "taskId": "1",
                                            "taskStatus": "RUNNING",
                                            "task": {
                                                "taskId": "1"
                                            },
                                            "nextAttemptAt": null
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "10",
                                            "taskId": "1",
                                            "taskStatus": "FINISHED",
                                            "task": {
                                                "taskId": "1"
                                            },
                                            "nextAttemptAt": next_scheduled_at_1.to_rfc3339()
                                        },
                                        {
                                            "__typename": "FlowEventStartConditionUpdated",
                                            "eventId": "11",
                                            "startCondition": {
                                                "__typename": "FlowStartConditionExecutor",
                                            }
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "12",
                                            "taskId": "2",
                                            "taskStatus": "QUEUED",
                                            "task": {
                                                "taskId": "2"
                                            },
                                            "nextAttemptAt": null
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "13",
                                            "taskId": "2",
                                            "taskStatus": "RUNNING",
                                            "task": {
                                                "taskId": "2"
                                            },
                                            "nextAttemptAt": null
                                        },
                                        {
                                            "__typename": "FlowEventTaskChanged",
                                            "eventId": "14",
                                            "taskId": "2",
                                            "taskStatus": "FINISHED",
                                            "task": {
                                                "taskId": "2"
                                            },
                                            "nextAttemptAt": null
                                        },
                                        {
                                            "__typename": "FlowEventCompleted",
                                            "eventId": "15",
                                        }
                                    ]
                                }
                            }
                        }
                    }
                }
            }
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(flaky)]
#[test_log::test(tokio::test)]
async fn test_trigger_flow_automatically_via_schedule() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides {
        dataset_changes_mock: None,
    })
    .await;

    let foo_alias: odf::DatasetAlias = "foo".parse().unwrap();
    let create_result = harness.create_root_dataset(foo_alias).await;

    let schedule_time = harness.now();

    let schema = schema_quiet();

    let response = harness
        .set_time_delta_trigger(&create_result.handle.did, "INGEST", (1, "DAYS"), None)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    pretty_assertions::assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "triggers": {
                            "setTrigger": {
                                "__typename": "SetFlowTriggerSuccess",
                                "message": "Success",
                                "trigger": {
                                    "__typename": "FlowTrigger",
                                    "paused": false,
                                    "schedule": {
                                        "__typename": "TimeDelta",
                                        "every": 1,
                                        "unit": "DAYS"
                                    },
                                    "reactive": null,
                                    "stopPolicy": {
                                        "__typename": "FlowTriggerStopPolicyAfterConsecutiveFailures",
                                        "maxFailures": 1
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })
    );

    let response = harness
        .list_flows_query(&create_result.handle.did)
        .execute(&schema, &harness.catalog_authorized)
        .await;

    pretty_assertions::assert_eq!(
        response.data,
        value!({
            "datasets": {
                "byId": {
                    "flows": {
                        "runs": {
                            "listFlows": {
                                "nodes": [
                                    {
                                        "flowId": "0",
                                        "datasetId": create_result.handle.did.to_string(),
                                        "description": {
                                            "__typename": "FlowDescriptionDatasetPollingIngest",
                                            "ingestResult": null,
                                            "pollingSource": {
                                                "fetch": {
                                                    "__typename": "FetchStepUrl"
                                                }
                                            }
                                        },
                                        "status": "WAITING",
                                        "outcome": null,
                                        "timing": {
                                            "firstAttemptScheduledAt": null,
                                            "scheduledAt": schedule_time.to_rfc3339(),
                                            "awaitingExecutorSince": null,
                                            "runningSince": null,
                                            "lastAttemptFinishedAt": null,
                                        },
                                        "taskIds": [],
                                        "initiator": null,
                                        "primaryActivationCause": {
                                            "__typename": "FlowActivationCauseAutoPolling",
                                        },
                                        "startCondition": null,
                                        "configSnapshot": null,
                                        "relatedTrigger": {
                                            "paused": false,
                                            "schedule": {
                                                "__typename": "TimeDelta"
                                            }
                                        },
                                    }
                                ],
                                "pageInfo": {
                                    "hasPreviousPage": false,
                                    "hasNextPage": false,
                                    "currentPage": 0,
                                    "totalPages": 1,
                                }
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
async fn test_flows_failed_with_ref_moved_are_recoverable() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo = harness.create_foo_dataset().await;
    let foo_id = &foo.handle.did;

    let flow_id = harness
        .run_triggered_flow(
            harness.trigger_ingest_flow_mutation(foo_id),
            "triggerIngestFlow",
            ts::TaskOutcome::Failed(harness.ref_moved_error(foo_id)),
        )
        .await;

    assert_eq!(
        harness.get_flow(foo_id, &flow_id).await["outcome"],
        json!({
            "reason": {
                "message": "Dataset reference was moved by a concurrent update",
                "recoverable": true,
            }
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_reset_flows_failed_with_reset_errors_are_not_recoverable() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo = harness.create_foo_dataset().await;
    let foo_id = &foo.handle.did;
    let blocks = harness.chain_hashes(&foo).await;

    let cases = [
        (
            TaskErrorDatasetReset::ResetHeadNotFound,
            "New head hash to reset not found",
        ),
        (
            TaskErrorDatasetReset::OldHeadMismatch(DatasetResetOldHeadMismatch {
                expected_head: blocks[0].clone(),
                actual_head: blocks[1].clone(),
            }),
            "Dataset head is not the expected old head",
        ),
    ];

    for (reset_error, expected_message) in cases {
        let trigger = harness.trigger_reset_flow_mutation(
            foo_id,
            ResetFlowMode::Custom {
                new_head_hash: &blocks[1],
            },
            &blocks[0],
        );
        let flow_id = harness
            .run_triggered_flow(
                trigger,
                "triggerResetFlow",
                ts::TaskOutcome::Failed(reset_error.into_task_error()),
            )
            .await;

        assert_eq!(
            harness.get_flow(foo_id, &flow_id).await["outcome"],
            json!({
                "reason": {
                    "message": expected_message,
                    "recoverable": false,
                }
            }),
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_ingest_up_to_date_uncacheable_per_pull_result() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo = harness.create_foo_dataset().await;
    let foo_id = &foo.handle.did;

    let cases = [
        (
            PullResultUpToDate::PollingIngest(PollingIngestResultUpToDate { uncacheable: true }),
            true,
        ),
        (
            PullResultUpToDate::PollingIngest(PollingIngestResultUpToDate { uncacheable: false }),
            false,
        ),
        (
            PullResultUpToDate::PushIngest(PushIngestResultUpToDate { uncacheable: true }),
            true,
        ),
        (
            PullResultUpToDate::PushIngest(PushIngestResultUpToDate { uncacheable: false }),
            false,
        ),
        (PullResultUpToDate::Sync, false),
        (PullResultUpToDate::Transform, false),
    ];

    for (up_to_date, expected_uncacheable) in cases {
        let flow_id = harness
            .run_triggered_flow(
                harness.trigger_ingest_flow_mutation(foo_id),
                "triggerIngestFlow",
                ts::TaskOutcome::Success(
                    TaskResultDatasetUpdate::UpToDate(up_to_date.clone()).into_task_result(),
                ),
            )
            .await;

        assert_eq!(
            harness.get_flow(foo_id, &flow_id).await["description"],
            json!({
                "__typename": "FlowDescriptionDatasetPollingIngest",
                "ingestResult": {
                    "__typename": "FlowDescriptionUpdateResultUpToDate",
                    "uncacheable": expected_uncacheable,
                }
            }),
            "{up_to_date:?}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_trigger_reset_to_seed_flow_checks_old_head() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo = harness.create_foo_dataset().await;
    let foo_id = &foo.handle.did;
    let stale_head = odf::Multihash::from_digest_sha3_256(b"stale_head");

    let response = harness
        .trigger_reset_to_seed_flow(foo_id, &stale_head)
        .await;
    assert_eq!(
        response,
        json!({
            "__typename": "FlowPreconditionsNotMet",
            "message": "Flow didn't meet preconditions: 'Expected old head hash is not the current head'",
        })
    );

    let response = harness.trigger_reset_to_seed_flow(foo_id, &foo.head).await;
    assert_eq!(
        response,
        json!({
            "__typename": "TriggerFlowSuccess",
            "message": "Success",
            "flow": {
                "__typename": "Flow",
                "flowId": "0",
                "status": "WAITING",
                "outcome": null,
            }
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_trigger_reset_flow_of_dataset_without_head() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo = harness.create_foo_dataset().await;
    let foo_id = &foo.handle.did;

    harness.remove_head_reference(foo_id).await;

    for response in [
        harness.trigger_reset_to_seed_flow(foo_id, &foo.head).await,
        harness.trigger_reset_flow_without_input(foo_id).await,
    ] {
        assert_eq!(
            response,
            json!({
                "__typename": "FlowPreconditionsNotMet",
                "message": "Flow didn't meet preconditions: 'Dataset does not contain any blocks'",
            })
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_history_shows_what_a_verify_flow_was_asked_for_and_found() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let bar_id = harness.create_transform_of_foo().await;
    let verified_head = odf::Multihash::from_digest_sha3_256(b"head");

    for (input, replay_transform) in [
        (value!(null), false),
        (value!({ "replayTransform": false }), false),
        (value!({ "replayTransform": true }), true),
    ] {
        let flow_id = harness
            .run_triggered_flow(
                harness.trigger_verify_flow_mutation(&bar_id, &input),
                "triggerVerifyFlow",
                ts::TaskOutcome::Success(
                    TaskResultDatasetVerify {
                        verify_result: VerifyResultPayload {
                            verified_head: verified_head.clone(),
                            replayed_transform: replay_transform,
                        },
                    }
                    .into_task_result(),
                ),
            )
            .await;

        let flow = harness.get_flow(&bar_id, &flow_id).await;
        assert_eq!(
            flow["configSnapshot"],
            json!({ "replayTransform": replay_transform })
        );
        assert_eq!(
            flow["description"],
            json!({
                "__typename": "FlowDescriptionDatasetVerify",
                "verifyResult": {
                    "verifiedHead": verified_head.to_string(),
                    "replayedTransform": replay_transform,
                }
            })
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_verify_flow_of_inconsistent_dataset_shows_the_problem() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
    let block_hash = odf::Multihash::from_digest_sha3_256(b"block");

    let flow_id = harness
        .run_triggered_flow(
            harness.trigger_verify_flow_mutation(&foo_id, &value!(null)),
            "triggerVerifyFlow",
            ts::TaskOutcome::Failed(
                TaskErrorDatasetVerify::Inconsistent(DatasetInconsistency {
                    message: "A data file is missing".to_string(),
                    details: VerificationFailed {
                        problem: VerificationProblem::DataDoesNotMatchMetadata,
                        block_hash: block_hash.clone(),
                    },
                })
                .into_task_error(),
            ),
        )
        .await;

    let flow = harness.get_flow(&foo_id, &flow_id).await;
    assert_eq!(
        flow["outcome"],
        json!({
            "reason": {
                "problem": "DATA_DOES_NOT_MATCH_METADATA",
                "blockHash": block_hash.to_string(),
                "message": "A data file is missing",
            }
        })
    );
    assert_eq!(
        flow["description"],
        json!({
            "__typename": "FlowDescriptionDatasetVerify",
            "verifyResult": null,
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_verify_flow_needs_readable_inputs_of_the_replayed_transforms() {
    let harness = FlowRunsHarness::with_tenancy(TenancyConfig::MultiTenant).await;
    let bar_id = harness.create_transform_of_foo().await;
    let foo = harness.dataset_handle("foo").await;

    // A maintainer of the transform who may not read its input
    let maintainer_catalog = harness.maintainer_catalog(&bar_id).await;
    let replay = value!({ "replayTransform": true });

    // The transform never ran, so a replay reads nothing
    let response = harness
        .execute_flow_trigger(
            harness.trigger_verify_flow_mutation(&bar_id, &replay),
            "triggerVerifyFlow",
            &maintainer_catalog,
        )
        .await;
    assert_eq!(response["__typename"], "TriggerFlowSuccess");

    harness
        .append_event(
            &bar_id,
            MetadataFactory::execute_transform()
                .empty_query_inputs_from_particular_ids([foo.id.clone()])
                .build(),
        )
        .await;
    // A replay still reads the input after another transform replaced the one that ran
    harness
        .append_event(
            &bar_id,
            MetadataFactory::set_transform()
                .inputs_from_refs([bar_id.as_local_ref()])
                .build(),
        )
        .await;

    let response = harness
        .execute_flow_trigger(
            harness.trigger_verify_flow_mutation(&bar_id, &replay),
            "triggerVerifyFlow",
            &maintainer_catalog,
        )
        .await;
    let unreadable = json!({
        "__typename": "FlowPreconditionsNotMet",
        "message": format!(
            "Flow didn't meet preconditions: 'Some input dataset(s) are inaccessible: '{}''",
            foo.id
        ),
    });
    assert_eq!(response, unreadable);

    let response = harness
        .execute_flow_trigger(
            harness.trigger_verify_flow_mutation(&bar_id, &value!(null)),
            "triggerVerifyFlow",
            &maintainer_catalog,
        )
        .await;
    assert_eq!(response["__typename"], "TriggerFlowSuccess");

    // A missing input is not told apart from an unreadable one
    harness.delete_dataset(&foo).await;
    let response = harness
        .execute_flow_trigger(
            harness.trigger_verify_flow_mutation(&bar_id, &replay),
            "triggerVerifyFlow",
            &maintainer_catalog,
        )
        .await;
    assert_eq!(response, unreadable);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_verify_flow_of_a_root_accepts_a_replay() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;

    let response = harness
        .execute_flow_trigger(
            harness.trigger_verify_flow_mutation(&foo_id, &value!({ "replayTransform": true })),
            "triggerVerifyFlow",
            &harness.catalog_authorized,
        )
        .await;

    assert_eq!(response["__typename"], "TriggerFlowSuccess");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_history_shows_where_a_push_flow_pushed_and_what() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
    let new_head = odf::Multihash::from_digest_sha3_256(b"head");
    let input = value!({
        "destination": { "url": FlowRunsHarness::PUSH_URL },
        "force": true,
    });

    for (sync_result, push_result) in [
        (
            Some(SyncResultPayload {
                old_block_hash: None,
                new_block_hash: new_head.clone(),
                num_blocks: 2,
                num_records: 5,
                new_watermark: None,
            }),
            json!({
                "__typename": "FlowDescriptionPushResultSuccess",
                "oldHead": null,
                "newHead": new_head.to_string(),
                "numBlocks": 2,
                "numRecords": 5,
            }),
        ),
        (
            None,
            json!({ "__typename": "FlowDescriptionPushResultUpToDate" }),
        ),
    ] {
        let flow_id = harness
            .run_triggered_flow(
                harness.trigger_push_flow_mutation(&foo_id, &input),
                "triggerPushFlow",
                ts::TaskOutcome::Success(TaskResultDatasetPush { sync_result }.into_task_result()),
            )
            .await;

        let flow = harness.get_flow(&foo_id, &flow_id).await;
        assert_eq!(
            flow["configSnapshot"],
            json!({
                "destinationUrl": FlowRunsHarness::PUSH_URL,
                "force": true,
                "createIfNotExists": true,
            })
        );
        assert_eq!(
            flow["description"],
            json!({
                "__typename": "FlowDescriptionDatasetPush",
                "pushResult": push_result,
            })
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The flow runs for the dataset's owner, so whoever starts it may push to
/// network addresses only, and only to public ones unless an administrator
#[test_log::test(tokio::test)]
async fn test_push_flow_to_a_destination_its_task_may_not_have_is_refused() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
    let too_long_url = format!("odf+https://example.com/{}/", "a".repeat(1024));

    for (url, expected_message) in [
        (
            "file:///var/lib/kamu/foo/",
            "a 'file' URL may reach what only the node may use",
        ),
        (
            too_long_url.as_str(),
            "the destination URL of a push must be at most 1024 bytes",
        ),
        (
            "odf+http://10.0.0.5/foo",
            "10.0.0.5 is not a public address",
        ),
    ] {
        let response = harness
            .execute_flow_trigger(
                harness.trigger_push_flow_mutation(
                    &foo_id,
                    &value!({ "destination": { "url": url } }),
                ),
                "triggerPushFlow",
                &harness.catalog_authorized,
            )
            .await;

        assert_eq!(response["__typename"], "FlowPreconditionsNotMet");
        assert!(
            response["message"]
                .as_str()
                .unwrap()
                .contains(expected_message),
            "{response:#}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An administrator may push to any network address, and the flow records
/// who started it so that its task may too
#[test_log::test(tokio::test)]
async fn test_push_flow_started_by_administrator_may_reach_a_private_address() {
    let harness = FlowRunsHarness::with_tenancy(TenancyConfig::MultiTenant).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
    let admin_catalog = harness.admin_catalog().await;

    let response = harness
        .execute_flow_trigger(
            harness.trigger_push_flow_mutation(
                &foo_id,
                &value!({ "destination": { "url": "odf+http://10.0.0.5/foo" } }),
            ),
            "triggerPushFlow",
            &admin_catalog,
        )
        .await;

    assert_eq!(response["__typename"], "TriggerFlowSuccess", "{response:#}");
    let push_rule = harness
        .push_rule_of_flow(response["flow"]["flowId"].as_str().unwrap())
        .await;
    assert!(push_rule.started_by_administrator);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The pending flow would take the second trigger in without its destination
#[test_log::test(tokio::test)]
async fn test_push_flow_is_refused_while_another_push_is_pending() {
    let harness = FlowRunsHarness::with_overrides(FlowRunsHarnessOverrides::default()).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
    let input = value!({ "destination": { "url": FlowRunsHarness::PUSH_URL } });

    let first = harness
        .execute_flow_trigger(
            harness.trigger_push_flow_mutation(&foo_id, &input),
            "triggerPushFlow",
            &harness.catalog_authorized,
        )
        .await;
    let second = harness
        .execute_flow_trigger(
            harness.trigger_push_flow_mutation(&foo_id, &input),
            "triggerPushFlow",
            &harness.catalog_authorized,
        )
        .await;

    assert_eq!(first["__typename"], "TriggerFlowSuccess");
    assert_eq!(
        second,
        json!({
            "__typename": "FlowPreconditionsNotMet",
            "message": "Flow didn't meet preconditions: 'a push of this dataset is already pending or running'",
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A push flow shows where the dataset is pushed, which only maintainers see
#[test_log::test(tokio::test)]
async fn test_push_flows_are_hidden_from_readers() {
    let harness = FlowRunsHarness::with_tenancy(TenancyConfig::MultiTenant).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
    let flow_id = harness
        .run_triggered_flow(
            harness.trigger_push_flow_mutation(
                &foo_id,
                &value!({ "destination": { "url": FlowRunsHarness::PUSH_URL } }),
            ),
            "triggerPushFlow",
            ts::TaskOutcome::Success(
                TaskResultDatasetPush { sync_result: None }.into_task_result(),
            ),
        )
        .await;
    let reader_catalog = harness.reader_catalog(&foo_id).await;
    let maintainer_catalog = harness.maintainer_catalog(&foo_id).await;

    assert_eq!(
        harness
            .flows_seen_by(&foo_id, &flow_id, &reader_catalog)
            .await,
        json!({ "flowIds": [], "totalCount": 0, "getFlow": "FlowNotFound" })
    );
    assert_eq!(
        harness
            .flows_seen_by(&foo_id, &flow_id, &maintainer_catalog)
            .await,
        json!({ "flowIds": [flow_id], "totalCount": 1, "getFlow": "GetFlowSuccess" })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A webhook delivery shows its target URL, which only maintainers see
#[test_log::test(tokio::test)]
async fn test_webhook_flows_are_hidden_from_readers() {
    let harness = FlowRunsHarness::with_tenancy(TenancyConfig::MultiTenant).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
    let subscription_id = harness
        .create_webhook_for_dataset_updates(&foo_id, "alpha")
        .await;
    let flow_id = harness
        .trigger_webhook_flow(&foo_id, subscription_id)
        .await
        .to_string();
    let reader_catalog = harness.reader_catalog(&foo_id).await;
    let maintainer_catalog = harness.maintainer_catalog(&foo_id).await;

    assert_eq!(
        harness
            .flows_seen_by(&foo_id, &flow_id, &reader_catalog)
            .await,
        json!({ "flowIds": [], "totalCount": 0, "getFlow": "FlowNotFound" })
    );
    assert_eq!(
        harness
            .flows_seen_by(&foo_id, &flow_id, &maintainer_catalog)
            .await,
        json!({ "flowIds": [flow_id], "totalCount": 1, "getFlow": "GetFlowSuccess" })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A reader of the transform who cannot read its compacted input sees the
/// input by ID only
#[test_log::test(tokio::test)]
async fn test_input_dataset_compacted_follows_caller_access() {
    let harness = FlowRunsHarness::with_tenancy(TenancyConfig::MultiTenant).await;
    let (foo_id, bar_id) = harness.create_foo_and_derived_bar().await;
    let flow_id = harness
        .run_transform_failed_on_compacted_input(&bar_id, &foo_id)
        .await;
    let reader_catalog = harness.reader_catalog(&bar_id).await;

    assert_eq!(
        harness
            .compacted_input_seen_by(&bar_id, &flow_id, &harness.catalog_authorized)
            .await,
        json!({
            "__typename": "DatasetAccessResultAccessible",
            "dataset": { "id": foo_id.to_string(), "name": "foo" },
        })
    );
    assert_eq!(
        harness
            .compacted_input_seen_by(&bar_id, &flow_id, &reader_catalog)
            .await,
        json!({
            "__typename": "DatasetAccessResultNotAccessible",
            "id": foo_id.to_string(),
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_input_dataset_compacted_names_a_missing_input_by_id() {
    let harness = FlowRunsHarness::with_tenancy(TenancyConfig::MultiTenant).await;
    let (_, bar_id) = harness.create_foo_and_derived_bar().await;
    let missing_dataset_id = odf::DatasetID::new_seeded_ed25519(b"missing");
    let flow_id = harness
        .run_transform_failed_on_compacted_input(&bar_id, &missing_dataset_id)
        .await;

    assert_eq!(
        harness
            .compacted_input_seen_by(&bar_id, &flow_id, &harness.catalog_authorized)
            .await,
        json!({
            "__typename": "DatasetAccessResultNotAccessible",
            "id": missing_dataset_id.to_string(),
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A set is looked up in the account of the dataset's owner, and only who may
/// use it may name it: a maintainer may not send the owner's token anywhere
#[test_log::test(tokio::test)]
async fn test_push_flow_names_a_set_of_the_owner_that_the_caller_may_use() {
    let harness = FlowRunsHarness::with_tenancy(TenancyConfig::MultiTenant).await;
    let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
    let maintainer_catalog = harness.maintainer_catalog(&foo_id).await;
    let input = value!({
        "destination": {
            "url": FlowRunsHarness::PUSH_URL,
            "auth": {
                "bearer": {
                    "token": { "type": "SECRET_SET", "name": "remotes", "path": "TOKEN" }
                }
            },
        },
    });

    // The maintainer first, as the owner's flow would stay pending
    let by_maintainer = harness
        .execute_flow_trigger(
            harness.trigger_push_flow_mutation(&foo_id, &input),
            "triggerPushFlow",
            &maintainer_catalog,
        )
        .await;
    let by_owner = harness
        .execute_flow_trigger(
            harness.trigger_push_flow_mutation(&foo_id, &input),
            "triggerPushFlow",
            &harness.catalog_authorized,
        )
        .await;

    assert_eq!(by_owner["__typename"], "TriggerFlowSuccess", "{by_owner:#}");
    assert_eq!(
        by_maintainer,
        json!({
            "__typename": "FlowPreconditionsNotMet",
            "message": "Flow didn't meet preconditions: 'SecretSet 'remotes' not found'",
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseGQLFlowRunsHarness, base_gql_flow_runs_harness)]
struct FlowRunsHarness {
    base_gql_flow_runs_harness: BaseGQLFlowRunsHarness,
}

impl FlowRunsHarness {
    async fn with_overrides(overrides: FlowRunsHarnessOverrides) -> Self {
        let base_gql_flow_runs_harness = BaseGQLFlowRunsHarness::with_overrides(overrides).await;
        Self {
            base_gql_flow_runs_harness,
        }
    }

    async fn with_tenancy(tenancy_config: TenancyConfig) -> Self {
        let base_gql_flow_runs_harness = BaseGQLFlowRunsHarness::with_tenancy(
            tenancy_config,
            FlowRunsHarnessOverrides::default(),
        )
        .await;
        Self {
            base_gql_flow_runs_harness,
        }
    }

    async fn create_foo_dataset(&self) -> CreateDatasetResult {
        self.create_root_dataset(odf::DatasetAlias::new(
            None,
            odf::DatasetName::new_unchecked("foo"),
        ))
        .await
    }

    /// Hashes of the dataset's blocks, newest first
    async fn chain_hashes(&self, created: &CreateDatasetResult) -> Vec<odf::Multihash> {
        created
            .dataset
            .as_metadata_chain()
            .iter_blocks_interval((&created.head).into(), None, false)
            .map_ok(|(hash, _)| hash)
            .try_collect()
            .await
            .unwrap()
    }

    fn ref_moved_error(&self, dataset_id: &odf::DatasetID) -> TaskError {
        TaskErrorDatasetCommit::RefMoved(DatasetRefMovedError {
            dataset_id: dataset_id.clone(),
            block_ref: odf::BlockRef::Head,
            expected_block_hash: Some(odf::Multihash::from_digest_sha3_256(b"expected")),
            actual_block_hash: Some(odf::Multihash::from_digest_sha3_256(b"actual")),
        })
        .into_task_error()
    }

    async fn remove_head_reference(&self, dataset_id: &odf::DatasetID) {
        self.catalog_authorized
            .get_one::<dyn DatasetReferenceRepository>()
            .unwrap()
            .remove_dataset_reference(dataset_id, &odf::BlockRef::Head)
            .await
            .unwrap();
    }

    /// Triggers a flow, finishes its task with `task_outcome` and returns the
    /// flow ID
    async fn run_triggered_flow(
        &self,
        trigger: GraphQLQueryRequest,
        trigger_method: &'static str,
        task_outcome: ts::TaskOutcome,
    ) -> String {
        let schema = schema_quiet();
        let response_json = trigger
            .execute(&schema, &self.catalog_authorized)
            .await
            .data
            .into_json()
            .unwrap();
        let flow_id = self
            .extract_flow_id_from_trigger_response(&response_json, trigger_method)
            .to_string();

        self.mimic_flow_run_with_outcome(&flow_id, task_outcome)
            .await;

        flow_id
    }

    /// Returns the `triggerResetFlow` result of a reset to the seed block
    async fn trigger_reset_to_seed_flow(
        &self,
        dataset_id: &odf::DatasetID,
        old_head_hash: &odf::Multihash,
    ) -> serde_json::Value {
        self.execute_flow_trigger(
            self.trigger_reset_flow_mutation(dataset_id, ResetFlowMode::ToSeed, old_head_hash),
            "triggerResetFlow",
            &self.catalog_authorized,
        )
        .await
    }

    /// Returns the `triggerResetFlow` result of a reset with no settings
    async fn trigger_reset_flow_without_input(
        &self,
        dataset_id: &odf::DatasetID,
    ) -> serde_json::Value {
        self.execute_flow_trigger(
            self.trigger_reset_flow_mutation_with_input(dataset_id, &Value::Null),
            "triggerResetFlow",
            &self.catalog_authorized,
        )
        .await
    }

    async fn dataset_handle(&self, name: &str) -> odf::DatasetHandle {
        let alias = odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked(name));
        self.dataset_registry()
            .resolve_dataset_handle_by_ref(&alias.as_local_ref())
            .await
            .unwrap()
    }

    /// Appends a block that is not validated, as if the operation it records
    /// had run
    async fn append_event(
        &self,
        dataset_id: &odf::DatasetID,
        event: impl Into<odf::MetadataEvent>,
    ) {
        let dataset = self
            .dataset_registry()
            .get_dataset_by_id(dataset_id)
            .await
            .unwrap();
        let chain = dataset.as_metadata_chain();
        let head = chain.resolve_ref(&odf::BlockRef::Head).await.unwrap();
        let head_block = chain.get_block(&head).await.unwrap();
        chain
            .append(
                MetadataFactory::metadata_block(event)
                    .prev(&head, head_block.sequence_number)
                    .build(),
                odf::dataset::AppendOpts {
                    validation: odf::dataset::AppendValidation::None,
                    ..odf::dataset::AppendOpts::default()
                },
            )
            .await
            .unwrap();
    }

    fn dataset_registry(&self) -> Arc<dyn DatasetRegistry> {
        self.catalog_authorized.get_one().unwrap()
    }

    const PUSH_URL: &str = "odf+https://remote.example/foo";

    /// Returns the result of the trigger, run with `catalog`
    async fn execute_flow_trigger(
        &self,
        trigger: GraphQLQueryRequest,
        trigger_method: &'static str,
        catalog: &dill::Catalog,
    ) -> serde_json::Value {
        let schema = schema_quiet();
        let response_json = trigger
            .execute(&schema, catalog)
            .await
            .data
            .into_json()
            .unwrap();

        response_json["datasets"]["byId"]["flows"]["runs"][trigger_method].clone()
    }

    /// Creates root `foo` and `bar` derived from it, and returns their IDs
    async fn create_foo_and_derived_bar(&self) -> (odf::DatasetID, odf::DatasetID) {
        let foo_alias = odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("foo"));
        let foo_id = self
            .create_root_dataset(foo_alias.clone())
            .await
            .dataset_handle
            .id;
        let bar_id = self
            .create_derived_dataset(
                odf::DatasetAlias::new(None, odf::DatasetName::new_unchecked("bar")),
                &[foo_alias],
            )
            .await
            .dataset_handle
            .id;
        (foo_id, bar_id)
    }

    /// Runs a transform of `dataset_id` that fails because `input_dataset_id`
    /// was compacted, and returns the flow ID
    async fn run_transform_failed_on_compacted_input(
        &self,
        dataset_id: &odf::DatasetID,
        input_dataset_id: &odf::DatasetID,
    ) -> String {
        self.run_triggered_flow(
            self.trigger_transform_flow_mutation(dataset_id),
            "triggerTransformFlow",
            ts::TaskOutcome::Failed(
                TaskErrorDatasetUpdate::InputDatasetCompacted(InputDatasetCompactedError {
                    dataset_id: input_dataset_id.clone(),
                })
                .into_task_error(),
            ),
        )
        .await
    }

    /// The compacted input of the failed flow, as `catalog` sees it
    async fn compacted_input_seen_by(
        &self,
        dataset_id: &odf::DatasetID,
        flow_id: &str,
        catalog: &dill::Catalog,
    ) -> serde_json::Value {
        let query_code = indoc!(
            r#"
            query($datasetId: DatasetID!, $flowId: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                getFlow(flowId: $flowId) {
                                    ... on GetFlowSuccess {
                                        flow {
                                            outcome {
                                                ... on FlowFailedError {
                                                    reason {
                                                        ... on TaskFailureReasonInputDatasetCompacted {
                                                            inputDataset {
                                                                __typename
                                                                ... on DatasetAccessResultAccessible {
                                                                    dataset { id name }
                                                                }
                                                                ... on DatasetAccessResultNotAccessible {
                                                                    id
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
            }
            "#
        );
        let response = GraphQLQueryRequest::new(
            query_code,
            Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
                "flowId": flow_id,
            })),
        )
        .execute(&schema_quiet(), catalog)
        .await;
        assert!(response.is_ok(), "{:?}", response.errors);
        response.data.into_json().unwrap()["datasets"]["byId"]["flows"]["runs"]["getFlow"]["flow"]
            ["outcome"]["reason"]["inputDataset"]
            .clone()
    }

    /// The flows of the dataset that `catalog` lists, and how it gets `flow_id`
    async fn flows_seen_by(
        &self,
        dataset_id: &odf::DatasetID,
        flow_id: &str,
        catalog: &dill::Catalog,
    ) -> serde_json::Value {
        let query_code = indoc!(
            r#"
            query($datasetId: DatasetID!, $flowId: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                listFlows {
                                    nodes { flowId }
                                    totalCount
                                }
                                getFlow(flowId: $flowId) { __typename }
                            }
                        }
                    }
                }
            }
            "#
        );
        let response = GraphQLQueryRequest::new(
            query_code,
            Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
                "flowId": flow_id,
            })),
        )
        .execute(&schema_quiet(), catalog)
        .await;
        assert!(response.is_ok(), "{:?}", response.errors);
        let runs = &response.data.into_json().unwrap()["datasets"]["byId"]["flows"]["runs"];
        let flow_ids: Vec<_> = runs["listFlows"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|node| node["flowId"].clone())
            .collect();
        json!({
            "flowIds": flow_ids,
            "totalCount": runs["listFlows"]["totalCount"],
            "getFlow": runs["getFlow"]["__typename"],
        })
    }

    /// Returns the flow's `description`, `configSnapshot` and `outcome`
    async fn get_flow(&self, dataset_id: &odf::DatasetID, flow_id: &str) -> serde_json::Value {
        let query_code = indoc!(
            r#"
            query($datasetId: DatasetID!, $flowId: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                getFlow(flowId: $flowId) {
                                    ... on GetFlowSuccess {
                                        flow {
                                            description {
                                                __typename
                                                ... on FlowDescriptionDatasetPollingIngest {
                                                    ingestResult {
                                                        __typename
                                                        ... on FlowDescriptionUpdateResultUpToDate {
                                                            uncacheable
                                                        }
                                                    }
                                                }
                                                ... on FlowDescriptionDatasetVerify {
                                                    verifyResult {
                                                        verifiedHead
                                                        replayedTransform
                                                    }
                                                }
                                                ... on FlowDescriptionDatasetPush {
                                                    pushResult {
                                                        __typename
                                                        ... on FlowDescriptionPushResultSuccess {
                                                            oldHead
                                                            newHead
                                                            numBlocks
                                                            numRecords
                                                        }
                                                    }
                                                }
                                            }
                                            configSnapshot {
                                                ... on FlowConfigRuleVerify {
                                                    replayTransform
                                                }
                                                ... on FlowConfigRulePush {
                                                    destinationUrl
                                                    force
                                                    createIfNotExists
                                                }
                                            }
                                            outcome {
                                                ... on FlowFailedError {
                                                    reason {
                                                        ... on TaskFailureReasonGeneral {
                                                            message
                                                            recoverable
                                                        }
                                                        ... on TaskFailureReasonVerificationFailed {
                                                            problem
                                                            blockHash
                                                            message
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
        );

        let schema = schema_quiet();
        let response_json = GraphQLQueryRequest::new(
            query_code,
            Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
                "flowId": flow_id,
            })),
        )
        .execute(&schema, &self.catalog_authorized)
        .await
        .data
        .into_json()
        .unwrap();

        response_json["datasets"]["byId"]["flows"]["runs"]["getFlow"]["flow"].clone()
    }

    /// The push rule in the snapshot of the flow
    async fn push_rule_of_flow(&self, flow_id: &str) -> FlowConfigRulePush {
        let flow_state = self
            .catalog_authorized
            .get_one::<dyn FlowQueryService>()
            .unwrap()
            .get_flow(FlowID::new(flow_id.parse::<u64>().unwrap()))
            .await
            .unwrap();
        FlowConfigRulePush::of_flow(&flow_state).unwrap().unwrap()
    }

    fn extract_flow_id_from_trigger_response<'a>(
        &self,
        response_json: &'a serde_json::Value,
        trigger_method: &'static str,
    ) -> &'a str {
        response_json["datasets"]["byId"]["flows"]["runs"][trigger_method]["flow"]["flowId"]
            .as_str()
            .unwrap()
    }

    async fn reschedule_waiting_flow(
        &self,
        flow_id: &str,
        event_time: DateTime<Utc>,
        scheduled_for_activation_at: DateTime<Utc>,
    ) {
        let flow_event_store = self
            .catalog_authorized
            .get_one::<dyn FlowEventStore>()
            .unwrap();

        let mut flow = Flow::load(
            FlowID::new(flow_id.parse::<u64>().unwrap()),
            flow_event_store.as_ref(),
        )
        .await
        .unwrap();

        flow.set_relevant_start_condition(
            event_time,
            FlowStartCondition::Schedule(FlowStartConditionSchedule {
                wake_up_at: scheduled_for_activation_at,
            }),
        )
        .unwrap();
        flow.schedule_for_activation(event_time, scheduled_for_activation_at)
            .unwrap();

        flow.save(flow_event_store.as_ref()).await.unwrap();
    }

    fn list_flows_query(&self, id: &odf::DatasetID) -> GraphQLQueryRequest {
        let query_code = indoc!(
            r#"
            query($datasetId: DatasetID!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                listFlows {
                                    nodes {
                                        flowId
                                        datasetId
                                        description {
                                            __typename
                                            ... on FlowDescriptionDatasetHardCompaction {
                                                compactionResult {
                                                    ... on FlowDescriptionReorganizationSuccess {
                                                        originalBlocksCount
                                                        resultingBlocksCount
                                                        newHead
                                                    }
                                                    ... on FlowDescriptionReorganizationNothingToDo {
                                                        message
                                                    }
                                                }
                                            }
                                            ... on FlowDescriptionDatasetResetToMetadata {
                                                resetToMetadataResult {
                                                    ... on FlowDescriptionReorganizationSuccess {
                                                        originalBlocksCount
                                                        resultingBlocksCount
                                                        newHead
                                                    }
                                                    ... on FlowDescriptionReorganizationNothingToDo {
                                                        message
                                                    }
                                                }
                                            }
                                            ... on FlowDescriptionDatasetExecuteTransform {
                                                transform {
                                                    inputs {
                                                        alias
                                                    }
                                                    transform {
                                                        __typename
                                                        ... on TransformSql {
                                                            engine
                                                        }
                                                    }
                                                }
                                                transformResult {
                                                    __typename
                                                    ... on FlowDescriptionUpdateResultUpToDate {
                                                        uncacheable
                                                    }
                                                    ... on FlowDescriptionUpdateResultSuccess {
                                                        numBlocks
                                                        numRecords
                                                    }
                                                }
                                            }
                                            ... on FlowDescriptionDatasetReset {
                                                resetResult {
                                                    newHead
                                                }
                                            }
                                            ... on FlowDescriptionDatasetPollingIngest {
                                                ingestResult {
                                                    __typename
                                                    ... on FlowDescriptionUpdateResultUpToDate {
                                                        uncacheable
                                                    }
                                                    ... on FlowDescriptionUpdateResultSuccess {
                                                        numBlocks
                                                        numRecords
                                                    }
                                                }
                                                pollingSource {
                                                    fetch {
                                                        __typename
                                                    }
                                                }
                                            }
                                            ... on FlowDescriptionDatasetPushIngest {
                                                sourceName
                                                ingestResult {
                                                    __typename
                                                    ... on FlowDescriptionUpdateResultUpToDate {
                                                        uncacheable
                                                    }
                                                    ... on FlowDescriptionUpdateResultSuccess {
                                                        numBlocks
                                                        numRecords
                                                    }
                                                }
                                            }
                                        }
                                        status
                                        outcome {
                                            ...on FlowSuccessResult {
                                                message
                                            }
                                            ...on FlowAbortedResult {
                                                message
                                            }
                                            ...on FlowFailedError {
                                                reason {
                                                    ...on TaskFailureReasonGeneral {
                                                        message
                                                        recoverable
                                                    }
                                                    ...on TaskFailureReasonInputDatasetCompacted {
                                                        message
                                                        inputDataset {
                                                            __typename
                                                            ...on DatasetAccessResultAccessible { dataset { id } }
                                                            ...on DatasetAccessResultNotAccessible { id }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        timing {
                                            firstAttemptScheduledAt
                                            scheduledAt
                                            awaitingExecutorSince
                                            runningSince
                                            lastAttemptFinishedAt
                                        }
                                        taskIds
                                        initiator {
                                            id
                                            accountName
                                        }
                                        primaryActivationCause {
                                            __typename
                                            ... on FlowActivationCauseDatasetUpdate {
                                                dataset {
                                                    id
                                                    name
                                                }
                                            }
                                            ... on FlowActivationCauseManual {
                                                initiator {
                                                    id
                                                    accountName
                                                }
                                            }
                                        }
                                        startCondition {
                                            __typename
                                            ... on FlowStartConditionReactive {
                                                accumulatedRecordsCount
                                                activeBatchingRule {
                                                    __typename
                                                    ... on FlowTriggerBatchingRuleBuffering {
                                                        minRecordsToAwait
                                                        maxBatchingInterval {
                                                            every
                                                            unit
                                                        }
                                                    }
                                                }
                                                watermarkModified
                                                forBreakingChange
                                            }
                                            ... on FlowStartConditionThrottling {
                                                intervalSec
                                                wakeUpAt
                                                shiftedFrom
                                            }
                                            ... on FlowStartConditionExecutor {
                                                taskId
                                            }
                                        }
                                        configSnapshot {
                                            ... on FlowConfigRuleIngest {
                                                fetchUncacheable
                                                __typename
                                            }
                                            ... on FlowConfigRuleReset {
                                                mode {
                                                    ... on FlowConfigResetPropagationModeCustom {
                                                        newHeadHash
                                                    }
                                                    ... on FlowConfigResetPropagationModeToSeed {
                                                        dummy
                                                    }
                                                }
                                                oldHeadHash
                                            }
                                            ... on FlowConfigRuleCompaction {
                                                __typename
                                                maxSliceRecords
                                                maxSliceSize
                                            }
                                        }
                                        relatedTrigger {
                                            paused
                                            schedule {
                                                __typename
                                            }
                                        }
                                    }
                                    pageInfo {
                                        hasPreviousPage
                                        hasNextPage
                                        currentPage
                                        totalPages
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        GraphQLQueryRequest::new(
            query_code,
            Variables::from_value(value!({
                "datasetId": id.to_string()
            })),
        )
    }

    fn list_flows_ordered_query(
        &self,
        id: &odf::DatasetID,
        order: Option<Value>,
    ) -> GraphQLQueryRequest {
        let query_code = indoc!(
            r#"
            query($datasetId: DatasetID!, $order: FlowRunOrder) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                listFlows(order: $order) {
                                    nodes {
                                        flowId
                                        timing {
                                            scheduledAt
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            "#
        );

        let mut vars = Variables::from_value(value!({
            "datasetId": id.to_string()
        }));

        if let Some(order) = order {
            vars.insert(Name::new("order"), order);
        }

        GraphQLQueryRequest::new(query_code, vars)
    }

    /// With an ingest flow of dataset `foo` waiting to run
    async fn with_ingest_flow() -> (Self, odf::DatasetID, FlowID) {
        let harness = Self::with_overrides(FlowRunsHarnessOverrides::default()).await;
        let foo_id = harness.create_foo_dataset().await.dataset_handle.id;
        let flow_id = harness.trigger_ingest_flow(&foo_id).await;
        (harness, foo_id, flow_id)
    }

    async fn trigger_ingest_flow(&self, dataset_id: &odf::DatasetID) -> FlowID {
        let response = self
            .trigger_ingest_flow_mutation(dataset_id)
            .execute(&schema_quiet(), &self.catalog_authorized)
            .await;
        let response_json = response.data.into_json().unwrap();
        let flow_id =
            self.extract_flow_id_from_trigger_response(&response_json, "triggerIngestFlow");
        FlowID::new(flow_id.parse().unwrap())
    }

    /// The flow runs a task the legacy task system does not know, until `end`
    async fn mimic_task_resource(
        &self,
        flow_id: FlowID,
        times: &TaskTimes,
        end: impl FnOnce(&mut Flow, ts::TaskID),
    ) -> ts::TaskID {
        let flow_event_store = self
            .catalog_authorized
            .get_one::<dyn FlowEventStore>()
            .unwrap();
        let mut flow = Flow::load(flow_id, flow_event_store.as_ref())
            .await
            .unwrap();

        let task_id = ts::TaskID::new(100);
        let task_resource_id = odf::ResourceID::new(uuid::Uuid::new_v4());
        let waiting = FlowStartCondition::Executor(FlowStartConditionExecutor { task_id });
        flow.set_relevant_start_condition(times.created_at, waiting)
            .unwrap();
        flow.on_task_scheduled(times.created_at, task_id, Some(task_resource_id))
            .unwrap();
        flow.on_task_running(times.ran_at, task_id).unwrap();
        end(&mut flow, task_id);

        flow.save(flow_event_store.as_ref()).await.unwrap();
        task_id
    }

    /// The task named by the latest task event of the flow, with all its fields
    async fn last_task_in_history(
        &self,
        dataset_id: &odf::DatasetID,
        flow_id: FlowID,
    ) -> serde_json::Value {
        let query_code = indoc!(
            r#"
            query($datasetId: DatasetID!, $flowId: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                getFlow(flowId: $flowId) {
                                    ... on GetFlowSuccess {
                                        flow {
                                            history {
                                                ... on FlowEventTaskChanged {
                                                    task {
                                                        taskId
                                                        status
                                                        cancellationRequested
                                                        outcome {
                                                            __typename
                                                            ... on TaskOutcomeFailed {
                                                                reason {
                                                                    ... on TaskFailureReasonGeneral {
                                                                        message
                                                                        recoverable
                                                                    }
                                                                }
                                                            }
                                                        }
                                                        createdAt
                                                        ranAt
                                                        cancellationRequestedAt
                                                        finishedAt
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
        );
        let response = GraphQLQueryRequest::new(
            query_code,
            Variables::from_value(value!({
                "datasetId": dataset_id.to_string(),
                "flowId": flow_id.to_string(),
            })),
        )
        .execute(&schema_quiet(), &self.catalog_authorized)
        .await;
        assert!(response.is_ok(), "{response:?}");

        let response_json = response.data.into_json().unwrap();
        response_json["datasets"]["byId"]["flows"]["runs"]["getFlow"]["flow"]["history"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find_map(|event| event.get("task"))
            .cloned()
            .unwrap()
    }

    fn flow_history_query(&self, id: &odf::DatasetID, flow_id: &str) -> GraphQLQueryRequest {
        // Note: avoid extracting time-based properties in test
        let query_code = indoc!(
            r#"
            query($datasetId: DatasetID!, $flowId: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                getFlow(flowId: $flowId) {
                                    __typename
                                    ... on GetFlowSuccess {
                                        message
                                        flow {
                                            history {
                                                __typename
                                                eventId
                                                ... on FlowEventInitiated {
                                                    activationCause {
                                                        __typename
                                                    }
                                                }
                                                ... on FlowEventStartConditionUpdated {
                                                    startCondition {
                                                        __typename
                                                    }
                                                }
                                                ... on FlowEventActivationCauseAdded {
                                                    activationCause {
                                                        __typename
                                                        ... on FlowActivationCauseDatasetUpdate {
                                                            datasetId
                                                            dataset {
                                                                id
                                                                name
                                                            }
                                                            source {
                                                                __typename
                                                                ... on FlowActivationCauseDatasetUpdateSourceUpstreamFlow {
                                                                    flowId
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                                ... on FlowEventTaskChanged {
                                                    taskId
                                                    taskStatus
                                                    task {
                                                        taskId
                                                    }
                                                    nextAttemptAt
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
        );

        GraphQLQueryRequest::new(
            query_code,
            Variables::from_value(value!({
                "datasetId": id.to_string(),
                "flowId": flow_id
            })),
        )
    }

    fn cancel_scheduled_tasks_mutation(
        &self,
        id: &odf::DatasetID,
        flow_id: &str,
    ) -> GraphQLQueryRequest {
        let mutation_code = indoc!(
            r#"
            mutation($datasetId: DatasetID!, $flowId: String!) {
                datasets {
                    byId (datasetId: $datasetId) {
                        flows {
                            runs {
                                cancelFlowRun (
                                    flowId: $flowId,
                                ) {
                                    __typename,
                                    message
                                    ... on CancelFlowRunSuccess {
                                        flow {
                                            __typename
                                            flowId
                                            status
                                            outcome {
                                                ...on FlowSuccessResult {
                                                    message
                                                }
                                                ...on FlowAbortedResult {
                                                    message
                                                }
                                                ...on FlowFailedError {
                                                    reason {
                                                        ...on TaskFailureReasonGeneral {
                                                            message
                                                            recoverable
                                                        }
                                                        ...on TaskFailureReasonInputDatasetCompacted {
                                                            message
                                                            inputDataset {
                                                                __typename
                                                                ...on DatasetAccessResultAccessible { dataset { id } }
                                                                ...on DatasetAccessResultNotAccessible { id }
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
        );

        GraphQLQueryRequest::new(
            mutation_code,
            Variables::from_value(value!({
                "datasetId": id.to_string(),
                "flowId": flow_id
            })),
        )
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// When a task of a test went through its states
struct TaskTimes {
    created_at: DateTime<Utc>,
    ran_at: DateTime<Utc>,
    finished_at: DateTime<Utc>,
}

impl TaskTimes {
    fn starting_at(created_at: DateTime<Utc>) -> Self {
        Self {
            created_at,
            ran_at: created_at + Duration::seconds(1),
            finished_at: created_at + Duration::seconds(2),
        }
    }

    fn succeeded_task(&self, task_id: ts::TaskID) -> serde_json::Value {
        self.finished_task(task_id, "TaskOutcomeSuccess", None)
    }

    /// Its cancellation was requested at the moment it finished
    fn cancelled_task(&self, task_id: ts::TaskID) -> serde_json::Value {
        self.finished_task(task_id, "TaskOutcomeCancelled", Some(self.finished_at))
    }

    fn failed_task(
        &self,
        task_id: ts::TaskID,
        message: &str,
        recoverable: bool,
    ) -> serde_json::Value {
        let mut task = self.finished_task(task_id, "TaskOutcomeFailed", None);
        task["outcome"]["reason"] = json!({ "message": message, "recoverable": recoverable });
        task
    }

    /// The fields [`FlowRunsHarness::last_task_in_history`] reads
    fn finished_task(
        &self,
        task_id: ts::TaskID,
        outcome: &str,
        cancellation_requested_at: Option<DateTime<Utc>>,
    ) -> serde_json::Value {
        json!({
            "taskId": task_id.to_string(),
            "status": "FINISHED",
            "cancellationRequested": cancellation_requested_at.is_some(),
            "outcome": { "__typename": outcome },
            "createdAt": self.created_at.to_rfc3339(),
            "ranAt": self.ran_at.to_rfc3339(),
            "cancellationRequestedAt": cancellation_requested_at.map(|at| at.to_rfc3339()),
            "finishedAt": self.finished_at.to_rfc3339(),
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

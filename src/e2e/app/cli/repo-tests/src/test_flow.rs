// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::collections::HashSet;

use chrono::{TimeZone, Utc};
use kamu_cli_e2e_common::{
    CreateDatasetResponse,
    DATASET_DERIVATIVE_CITY_POPULATION_SNAPSHOT,
    DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT_STR,
    DATASET_ROOT_CITY_POPULATION_SNAPSHOT,
    DATASET_ROOT_PLAYER_NAME,
    DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_1,
    DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2,
    DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_3,
    FlowDownstreamSummary,
    FlowTriggerResponse,
    KamuApiServerClient,
    KamuApiServerClientExt,
    RequestBody,
    city_population_root_snapshot,
};
use kamu_cli_puppet::KamuCliPuppet;
use serde_json::json;

use crate::mock_csv_source::MockCsvSource;
use crate::resources::ResourceCtx;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_gql_get_dataset_list_flows(mut kamu_api_server_client: KamuApiServerClient) {
    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;

    // The query is almost identical to kamu-web-ui, for ease of later edits.
    // Except for commented dynamic dataset ID fields:
    // - search FlowDescriptionDatasetHardCompaction (datasetId)
    // - search DatasetBasics (id)

    kamu_api_server_client
        .graphql_api_call_assert(
            &get_dataset_list_flows_query(&dataset_id),
            Ok(indoc::indoc!(
                r#"
                {
                  "datasets": {
                    "__typename": "Datasets",
                    "byId": {
                      "__typename": "Dataset",
                      "alias": "kamu/player-scores",
                      "flows": {
                        "__typename": "DatasetFlows",
                        "runs": {
                          "__typename": "DatasetFlowRuns",
                          "table": {
                            "__typename": "FlowConnection",
                            "edges": [],
                            "nodes": [],
                            "pageInfo": {
                              "__typename": "PageBasedInfo",
                              "currentPage": 0,
                              "hasNextPage": false,
                              "hasPreviousPage": false,
                              "totalPages": 0
                            },
                            "totalCount": 0
                          },
                          "tiles": {
                            "__typename": "FlowConnection",
                            "nodes": [],
                            "totalCount": 0
                          }
                        }
                      },
                      "kind": "ROOT",
                      "metadata": {
                        "__typename": "DatasetMetadata",
                        "currentPollingSource": null,
                        "currentTransform": null
                      },
                      "name": "player-scores",
                      "owner": {
                        "__typename": "Account",
                        "accountName": "kamu"
                      }
                    }
                  }
                }
                "#
            )),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_gql_dataset_flow_processes(mut kamu_api_server_client: KamuApiServerClient) {
    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;

    // The query is almost identical to kamu-web-ui, for ease of later edits.

    kamu_api_server_client
        .graphql_api_call_assert(
            indoc::indoc!(
                r#"
                query datasetFlowProcesses() {
                  datasets {
                    byId(datasetId: $datasetId) {
                      flows {
                        processes {
                          primary {
                            __typename
                            	flowType
	                            dataset {
                                alias
                              }
                              summary {
                                effectiveState
                                consecutiveFailures
                              }
                          }
                          webhooks {
                            __typename
                            rollup {
                              __typename
                              total
                            }
                          }
                          __typename
                        }
                        __typename
                      }

                      __typename
                    }
                    __typename
                  }
                }
                "#
            )
            .replace("$datasetId", &format!("\"{dataset_id}\""))
            .as_str(),
            Ok(indoc::indoc!(
                r#"
                {
                  "datasets": {
                    "__typename": "Datasets",
                    "byId": {
                      "__typename": "Dataset",
                      "flows": {
                        "__typename": "DatasetFlows",
                        "processes": {
                          "__typename": "DatasetFlowProcesses",
                          "primary": {
                            "__typename": "DatasetFlowProcess",
                            "dataset": {
                              "alias": "kamu/player-scores"
                            },
                            "flowType": "INGEST",
                            "summary": {
                              "consecutiveFailures": 0,
                              "effectiveState": "UNCONFIGURED"
                            }
                          },
                          "webhooks": {
                            "__typename": "WebhookFlowSubProcessGroup",
                            "rollup": {
                              "__typename": "FlowProcessGroupRollup",
                              "total": 0
                            }
                          }
                        }
                      }
                    }
                  }
                }
                "#
            )),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_gql_dataset_flows_initiators(mut kamu_api_server_client: KamuApiServerClient) {
    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;

    // The query is almost identical to kamu-web-ui, for ease of later edits.

    kamu_api_server_client
        .graphql_api_call_assert(
            indoc::indoc!(
                r#"
                query datasetFlowsInitiators() {
                  datasets {
                    byId(datasetId: $datasetId) {
                      flows {
                        runs {
                          listFlowInitiators {
                            totalCount
                            nodes {
                              ...Account
                              __typename
                            }
                            __typename
                          }
                          __typename
                        }
                        __typename
                      }

                      __typename
                    }
                    __typename
                  }
                }

                fragment Account on Account {
                  id
                  accountName
                  displayName
                  accountType
                  avatarUrl
                  isAdmin
                  __typename
                }
                "#
            )
            .replace("$datasetId", &format!("\"{dataset_id}\""))
            .as_str(),
            Ok(indoc::indoc!(
                r#"
                {
                  "datasets": {
                    "__typename": "Datasets",
                    "byId": {
                      "__typename": "Dataset",
                      "flows": {
                        "__typename": "DatasetFlows",
                        "runs": {
                          "__typename": "DatasetFlowRuns",
                          "listFlowInitiators": {
                            "__typename": "AccountConnection",
                            "nodes": [],
                            "totalCount": 0
                          }
                        }
                      }
                    }
                  }
                }
                "#
            )),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_gql_dataset_trigger_flow(mut kamu_api_server_client: KamuApiServerClient) {
    kamu_api_server_client.auth().login_as_kamu().await;

    kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;

    let CreateDatasetResponse {
        dataset_id: derivative_dataset_id,
        ..
    } = kamu_api_server_client.dataset().create_leaderboard().await;

    // The query is almost identical to kamu-web-ui, for ease of later edits.
    // Except for commented dynamic dataset ID fields:
    // - search FlowDescriptionDatasetPollingIngest (datasetId)
    // - search FlowDescriptionDatasetPushIngest (datasetId)
    // - search FlowDescriptionDatasetExecuteTransform (datasetId)
    // - search FlowDescriptionDatasetHardCompaction (datasetId)
    // - search FlowSummaryData (datasetId, flowId)

    kamu_api_server_client
        .graphql_api_call_assert(
            indoc::indoc!(
                r#"
                mutation datasetTriggerFlow() {
                  datasets {
                    byId(datasetId: $datasetId) {
                      flows {
                        runs {
                          triggerTransformFlow {
                            ... on TriggerFlowSuccess {
                              flow {
                                ...FlowSummaryData
                                __typename
                              }
                              message
                              __typename
                            }
                            ... on FlowIncompatibleDatasetKind {
                              expectedDatasetKind
                              actualDatasetKind
                              message
                              __typename
                            }
                            ... on FlowPreconditionsNotMet {
                              message
                              __typename
                            }
                            ... on FlowInvalidRunConfigurations {
                              error
                              message
                              __typename
                            }
                            __typename
                          }
                          __typename
                        }
                        __typename
                      }
                      __typename
                    }
                    __typename
                  }
                }

                fragment FlowSummaryData on Flow {
                  description {
                    ... on FlowDescriptionDatasetPollingIngest {
                      ingestResult {
                        ... on FlowDescriptionUpdateResultUpToDate {
                          uncacheable
                        }
                        ... on FlowDescriptionUpdateResultSuccess {
                          numBlocks
                          numRecords
                          updatedWatermark
                        }
                        __typename
                      }
                    }
                    ... on FlowDescriptionDatasetPushIngest {
                      sourceName
                      ingestResult {
                        ... on FlowDescriptionUpdateResultUpToDate {
                          uncacheable
                        }
                        ... on FlowDescriptionUpdateResultSuccess {
                          numBlocks
                          numRecords
                          updatedWatermark
                        }
                        __typename
                      }
                    }
                    ... on FlowDescriptionDatasetExecuteTransform {
                      transformResult {
                        ... on FlowDescriptionUpdateResultUpToDate {
                          uncacheable
                        }
                        ... on FlowDescriptionUpdateResultSuccess {
                          numBlocks
                          numRecords
                          updatedWatermark
                        }
                        __typename
                      }
                    }
                    ... on FlowDescriptionDatasetHardCompaction {
                      compactionResult {
                        ... on FlowDescriptionReorganizationSuccess {
                          originalBlocksCount
                          resultingBlocksCount
                          newHead
                        }
                        ... on FlowDescriptionReorganizationNothingToDo {
                          message
                          dummy
                        }
                        __typename
                      }
                    }
                    ... on FlowDescriptionSystemGC {
                      dummy
                    }
                    ... on FlowDescriptionDatasetReset {
                      resetResult {
                        newHead
                        __typename
                      }
                      __typename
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
                          dummy
                        }
                        __typename
                      }
                    }
                    __typename
                  }
                  # flowId
                  status
                  initiator {
                    ...Account
                    __typename
                  }
                  outcome {
                    ...FlowOutcomeData
                    __typename
                  }
                  timing {
                    awaitingExecutorSince
                    runningSince
                    lastAttemptFinishedAt
                    __typename
                  }
                  startCondition {
                    __typename
                    ... on FlowStartConditionThrottling {
                      intervalSec
                      wakeUpAt
                      shiftedFrom
                      __typename
                    }
                    ... on FlowStartConditionReactive {
                      activeBatchingRule {
                        ... on FlowTriggerBatchingRuleBuffering {
                          minRecordsToAwait
                          maxBatchingInterval {
                            ...TimeDeltaData
                            __typename
                          }
                        }
                        __typename
                      }
                      batchingDeadline
                      accumulatedRecordsCount
                      watermarkModified
                      forBreakingChange
                      __typename
                    }
                    ... on FlowStartConditionSchedule {
                      wakeUpAt
                      __typename
                    }
                    ... on FlowStartConditionExecutor {
                      taskId
                      __typename
                    }
                  }
                  configSnapshot {
                    ... on FlowConfigRuleIngest {
                      fetchUncacheable
                    }
                    ... on FlowConfigRuleCompaction {
                      maxSliceSize
                      maxSliceRecords
                    }
                    __typename
                  }
                  __typename
                }

                fragment Account on Account {
                  accountName
                  displayName
                  accountType
                  avatarUrl
                  isAdmin
                  __typename
                }

                fragment FlowOutcomeData on FlowOutcome {
                  ... on FlowSuccessResult {
                    message
                    __typename
                  }
                  ... on FlowFailedError {
                    reason {
                      ... on TaskFailureReasonGeneral {
                        message
                        recoverable
                        __typename
                      }
                      ... on TaskFailureReasonInputDatasetCompacted {
                        message
                        inputDataset {
                          ... on DatasetAccessResultAccessible {
                            dataset {
                              ...DatasetBasics
                              __typename
                            }
                          }
                          ... on DatasetAccessResultNotAccessible {
                            id
                          }
                          __typename
                        }
                        __typename
                      }
                      __typename
                    }
                    __typename
                  }
                  ... on FlowAbortedResult {
                    message
                    __typename
                  }
                  __typename
                }

                fragment DatasetBasics on Dataset {
                  id
                  kind
                  name
                  owner {
                    ...AccountBasics
                    __typename
                  }
                  alias
                  __typename
                }

                fragment AccountBasics on Account {
                  accountName
                  __typename
                }

                fragment TimeDeltaData on TimeDelta {
                  every
                  unit
                  __typename
                }
                "#
            )
                .replace(
                    "$datasetId",
                    &format!("\"{derivative_dataset_id}\""),
                )
                .as_str(),
            Ok(indoc::indoc!(
                r#"
                {
                  "datasets": {
                    "__typename": "DatasetsMut",
                    "byId": {
                      "__typename": "DatasetMut",
                      "flows": {
                        "__typename": "DatasetFlowsMut",
                        "runs": {
                          "__typename": "DatasetFlowRunsMut",
                          "triggerTransformFlow": {
                            "__typename": "TriggerFlowSuccess",
                            "flow": {
                              "__typename": "Flow",
                              "configSnapshot": null,
                              "description": {
                                "__typename": "FlowDescriptionDatasetExecuteTransform",
                                "transformResult": null
                              },
                              "initiator": {
                                "__typename": "Account",
                                "accountName": "kamu",
                                "accountType": "USER",
                                "avatarUrl": "https://avatars.githubusercontent.com/u/50896974?s=200&v=4",
                                "displayName": "kamu",
                                "isAdmin": true
                              },
                              "outcome": null,
                              "startCondition": null,
                              "status": "WAITING",
                              "timing": {
                                "__typename": "FlowTimingRecords",
                                "awaitingExecutorSince": null,
                                "lastAttemptFinishedAt": null,
                                "runningSince": null
                              }
                            },
                            "message": "Success"
                          }
                        }
                      }
                    }
                  }
                }
                "#
            )),
        )
        .await;

    kamu_api_server_client
        .flow()
        .wait(&derivative_dataset_id, 1)
        .await;

    kamu_api_server_client
        .graphql_api_call_assert(
            &get_dataset_list_flows_query(&derivative_dataset_id),
            Ok(
                indoc::indoc!(
                    r#"
                    {
                      "datasets": {
                        "__typename": "Datasets",
                        "byId": {
                          "__typename": "Dataset",
                          "alias": "kamu/leaderboard",
                          "flows": {
                            "__typename": "DatasetFlows",
                            "runs": {
                              "__typename": "DatasetFlowRuns",
                              "table": {
                                "__typename": "FlowConnection",
                                "edges": [
                                  {
                                    "__typename": "FlowEdge",
                                    "node": {
                                      "__typename": "Flow",
                                      "configSnapshot": null,
                                      "datasetId": $datasetId,
                                      "description": {
                                        "__typename": "FlowDescriptionDatasetExecuteTransform",
                                        "transformResult": {
                                          "__typename": "FlowDescriptionUpdateResultSuccess",
                                          "numBlocks": 2,
                                          "numRecords": 2,
                                          "updatedWatermark": "2000-01-01T00:00:00+00:00"
                                        }
                                      },
                                      "initiator": {
                                        "__typename": "Account",
                                        "accountName": "kamu",
                                        "accountType": "USER",
                                        "avatarUrl": "https://avatars.githubusercontent.com/u/50896974?s=200&v=4",
                                        "displayName": "kamu",
                                        "isAdmin": true
                                      },
                                      "outcome": {
                                        "__typename": "FlowSuccessResult",
                                        "message": "SUCCESS"
                                      },
                                      "startCondition": null,
                                      "status": "FINISHED",
                                      "timing": {
                                        "__typename": "FlowTimingRecords"
                                      }
                                    }
                                  }
                                ],
                                "nodes": [
                                  {
                                    "__typename": "Flow",
                                    "configSnapshot": null,
                                    "datasetId": $datasetId,
                                    "description": {
                                      "__typename": "FlowDescriptionDatasetExecuteTransform",
                                      "transformResult": {
                                        "__typename": "FlowDescriptionUpdateResultSuccess",
                                        "numBlocks": 2,
                                        "numRecords": 2,
                                        "updatedWatermark": "2000-01-01T00:00:00+00:00"
                                      }
                                    },
                                    "initiator": {
                                      "__typename": "Account",
                                      "accountName": "kamu",
                                      "accountType": "USER",
                                      "avatarUrl": "https://avatars.githubusercontent.com/u/50896974?s=200&v=4",
                                      "displayName": "kamu",
                                      "isAdmin": true
                                    },
                                    "outcome": {
                                      "__typename": "FlowSuccessResult",
                                      "message": "SUCCESS"
                                    },
                                    "startCondition": null,
                                    "status": "FINISHED",
                                    "timing": {
                                      "__typename": "FlowTimingRecords"
                                    }
                                  }
                                ],
                                "pageInfo": {
                                  "__typename": "PageBasedInfo",
                                  "currentPage": 0,
                                  "hasNextPage": false,
                                  "hasPreviousPage": false,
                                  "totalPages": 1
                                },
                                "totalCount": 1
                              },
                              "tiles": {
                                "__typename": "FlowConnection",
                                "nodes": [
                                  {
                                    "__typename": "Flow",
                                    "initiator": {
                                      "__typename": "Account",
                                      "accountName": "kamu"
                                    },
                                    "outcome": {
                                      "__typename": "FlowSuccessResult",
                                      "message": "SUCCESS"
                                    },
                                    "status": "FINISHED",
                                    "timing": {
                                      "__typename": "FlowTimingRecords"
                                    }
                                  }
                                ],
                                "totalCount": 1
                              }
                            }
                          },
                          "kind": "DERIVATIVE",
                          "metadata": {
                            "__typename": "DatasetMetadata",
                            "currentPollingSource": null,
                            "currentTransform": {
                              "__typename": "SetTransform",
                              "inputs": [
                                {
                                  "__typename": "TransformInput"
                                }
                              ],
                              "transform": {
                                "__typename": "TransformSql",
                                "engine": "datafusion"
                              }
                            }
                          },
                          "name": "leaderboard",
                          "owner": {
                            "__typename": "Account",
                            "accountName": "kamu"
                          }
                        }
                      }
                    }
                    "#
                )
                .replace("$datasetId", &format!("\"{derivative_dataset_id}\""))
                .as_str(),
            ),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_ingest(mut kamu_api_server_client: KamuApiServerClient) {
    const QUERY: &str = indoc::indoc!(
        r#"
        SELECT op,
               system_time,
               event_time,
               city,
               population
        FROM 'root-dataset'
        ORDER BY event_time, city, population
        "#
    );

    let temp_dir = tempfile::tempdir().unwrap();

    let root_dataset_snapshot = indoc::formatdoc!(
        r#"
        kind: DatasetSnapshot
        version: 1
        content:
          name: root-dataset
          kind: Root
          metadata:
            - kind: SetPollingSource
              fetch:
                kind: FilesGlob
                path: {}
              read:
                kind: Csv
                header: true
                schema:
                  fields:
                    - name: event_time
                      type: Timestamp
                    - name: city
                      type: String
                    - name: population
                      type: Int64
              merge:
                kind: Ledger
                primaryKey:
                  - event_time
                  - city
        "#,
        temp_dir.path().join("chunk-*.csv").display()
    )
    .escape_default()
    .to_string();

    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_dataset(&root_dataset_snapshot)
        .await;

    // No data before update

    pretty_assertions::assert_eq!(
        "",
        kamu_api_server_client
            .dataset()
            .tail_data(&root_dataset_id)
            .await
    );

    // Update iteration 1

    std::fs::write(
        temp_dir.path().join("chunk-1.csv"),
        indoc::indoc!(
            r#"
            event_time,city,population
            2020-01-01,A,1000
            2020-01-01,B,2000
            2020-01-01,C,3000
            "#
        ),
    )
    .unwrap();

    kamu_api_server_client
        .flow()
        .run_ingest(&root_dataset_id)
        .await;

    assert_matches!(
        kamu_api_server_client.odf_query().query(QUERY).await,
        Ok(result)
            if result == indoc::indoc!(
                r#"
                op,system_time,event_time,city,population
                0,2050-01-02T03:04:05Z,2020-01-01T00:00:00Z,A,1000
                0,2050-01-02T03:04:05Z,2020-01-01T00:00:00Z,B,2000
                0,2050-01-02T03:04:05Z,2020-01-01T00:00:00Z,C,3000"#
            )
    );

    // Update iteration 2

    let t = Utc.with_ymd_and_hms(2051, 1, 2, 3, 4, 5).unwrap();

    kamu_api_server_client.e2e().set_system_time(t).await;

    std::fs::write(
        temp_dir.path().join("chunk-2.csv"),
        indoc::indoc!(
            r#"
            event_time,city,population
            2020-01-02,A,1500
            2020-01-02,B,2500
            2020-01-02,C,3500
            "#
        ),
    )
    .unwrap();

    kamu_api_server_client
        .flow()
        .run_ingest(&root_dataset_id)
        .await;

    assert_matches!(
        kamu_api_server_client.odf_query().query(QUERY).await,
        Ok(result)
            if result == indoc::indoc!(
                r#"
                op,system_time,event_time,city,population
                0,2050-01-02T03:04:05Z,2020-01-01T00:00:00Z,A,1000
                0,2050-01-02T03:04:05Z,2020-01-01T00:00:00Z,B,2000
                0,2050-01-02T03:04:05Z,2020-01-01T00:00:00Z,C,3000
                0,2051-01-02T03:04:05Z,2020-01-02T00:00:00Z,A,1500
                0,2051-01-02T03:04:05Z,2020-01-02T00:00:00Z,B,2500
                0,2051-01-02T03:04:05Z,2020-01-02T00:00:00Z,C,3500"#
            )
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_many_ingest_flows_at_once(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    // More flows than the activation page size set for this test
    const NUM_DATASETS: usize = 10;

    let temp_dir = tempfile::tempdir().unwrap();

    kamu_api_server_client.auth().login_as_kamu().await;

    let mut dataset_ids = Vec::with_capacity(NUM_DATASETS);
    for i in 0..NUM_DATASETS {
        let source_dir = temp_dir.path().join(format!("source-{i}"));
        std::fs::create_dir(&source_dir).unwrap();
        std::fs::write(
            source_dir.join("chunk-1.csv"),
            indoc::formatdoc!(
                r#"
                event_time,city,population
                2020-01-01,A,{i}
                "#
            ),
        )
        .unwrap();

        let dataset_snapshot = indoc::formatdoc!(
            r#"
            kind: DatasetSnapshot
            version: 1
            content:
              name: root-dataset-{i}
              kind: Root
              metadata:
                - kind: SetPollingSource
                  fetch:
                    kind: FilesGlob
                    path: {}
                  read:
                    kind: Csv
                    header: true
                    schema:
                      fields:
                        - name: event_time
                          type: Timestamp
                        - name: city
                          type: String
                        - name: population
                          type: Int64
                  merge:
                    kind: Ledger
                    primaryKey:
                      - event_time
                      - city
            "#,
            source_dir.join("chunk-*.csv").display()
        )
        .escape_default()
        .to_string();

        let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
            .dataset()
            .create_dataset(&dataset_snapshot)
            .await;
        dataset_ids.push(dataset_id);
    }

    // Trigger all at once: with frozen time, the flows are due at the same moment
    let flow_api = kamu_api_server_client.flow();
    let trigger_responses = futures::future::join_all(
        dataset_ids
            .iter()
            .map(|dataset_id| flow_api.trigger_ingest(dataset_id)),
    )
    .await;
    for trigger_response in trigger_responses {
        assert_matches!(trigger_response, FlowTriggerResponse::Success(_));
    }

    for dataset_id in &dataset_ids {
        flow_api.wait(dataset_id, 1).await;
    }

    // Every flow succeeded with a single task of its own
    let mut all_task_ids = HashSet::new();
    for dataset_id in &dataset_ids {
        let flows = flow_api.list_flows(dataset_id).await;
        assert_eq!(flows.len(), 1, "{flows:?}");

        let flow = &flows[0];
        assert_eq!(
            flow.outcome.as_deref(),
            Some("FlowSuccessResult"),
            "{flow:?}"
        );
        assert_eq!(flow.task_ids.len(), 1, "{flow:?}");
        assert!(all_task_ids.insert(flow.task_ids[0].clone()), "{flow:?}");
    }

    // Every dataset got its own data
    for (i, dataset_id) in dataset_ids.iter().enumerate() {
        let data = kamu_api_server_client.dataset().tail_data(dataset_id).await;
        assert!(data.contains(&format!(",A,{i}")), "{data}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_ingest_no_polling_source(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let root_dataset_snapshot = indoc::indoc!(
        r#"
        kind: DatasetSnapshot
        version: 1
        content:
          name: root-dataset
          kind: Root
          metadata: []
        "#
    )
    .escape_default()
    .to_string();

    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_dataset(&root_dataset_snapshot)
        .await;

    assert_matches!(
        kamu_api_server_client
            .flow()
            .trigger_ingest(&root_dataset_id)
            .await,
        FlowTriggerResponse::Error(message)
            if message == "Flow didn't meet preconditions: 'No SetPollingSource event defined'"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_ingest_with_env_var_from_variable_set(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let temp_dir = tempfile::tempdir().unwrap();
    std::fs::write(temp_dir.path().join("data.csv"), CITY_POPULATION_CSV).unwrap();

    // Logs the client in as the e2e user, who then owns both the dataset and the
    // variable set
    let ctx = ResourceCtx::remote_from_server(
        &mut kamu_api_server_client,
        ResourceCtx::DEFAULT_REMOTE_CONTEXT,
    )
    .await;

    // No default in the template: the flow fails unless the server resolves it
    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_dataset(&city_population_snapshot(
            "Url",
            "url",
            "file://${{ env.data_dir }}/data.csv",
        ))
        .await;

    let variable_set = indoc::formatdoc!(
        r#"
        $schema: https://opendatafabric.org/schemas/config/v1alpha1/VariableSet
        headers:
          name: ingest-vars
          labels:
            legacy-config-target-dataset: {dataset_id}
        spec:
          variables:
            data_dir: {data_dir}
        "#,
        data_dir = temp_dir.path().display(),
    );
    ctx.assert_success_with_stdin(["apply", "--stdin"], &variable_set, None)
        .await;
    ctx.wait_until_variable_set_ready("ingest-vars").await;

    assert_city_population_ingest_succeeds(&kamu_api_server_client, &dataset_id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_ingest_of_invalid_fetch_step_or_data_fails_without_retries(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let temp_dir = tempfile::tempdir().unwrap();
    let unparsable_path = temp_dir.path().join("unparsable.csv");
    std::fs::write(&unparsable_path, "city,population\nA,not-a-number\n").unwrap();

    kamu_api_server_client.auth().login_as_kamu().await;

    for (dataset_name, fetch) in [
        (
            "unsupported-url-scheme",
            r#"{ kind: Url, url: "s3://bucket/data.csv" }"#.to_string(),
        ),
        (
            "invalid-header-name",
            r#"{ kind: Url, url: "http://127.0.0.1:1/data.csv", headers: [{ name: "bad header", value: "x" }] }"#.to_string(),
        ),
        (
            "unparsable-data",
            format!(r#"{{ kind: Url, url: "file://{}" }}"#, unparsable_path.display()),
        ),
    ] {
        let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
            .dataset()
            .create_dataset(&city_population_snapshot_with_fetch(dataset_name, &fetch))
            .await;
        kamu_api_server_client
            .flow()
            .set_ingest_config(&dataset_id, false, false, 3)
            .await;

        kamu_api_server_client.flow().run_ingest(&dataset_id).await;

        let flows = kamu_api_server_client.flow().list_flows(&dataset_id).await;
        pretty_assertions::assert_eq!(1, flows.len(), "{dataset_name}");
        pretty_assertions::assert_eq!(
            (Some("FlowFailedError"), Some(false), 1),
            (
                flows[0].outcome.as_deref(),
                flows[0].failure_recoverable,
                flows[0].task_ids.len()
            ),
            "{dataset_name}"
        );
    }

    // The node survives the failed ingests and still runs valid ones
    let src_path = temp_dir.path().join("data.csv");
    std::fs::write(&src_path, CITY_POPULATION_CSV).unwrap();
    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_dataset(&city_population_snapshot(
            "Url",
            "url",
            &format!("file://{}", src_path.display()),
        ))
        .await;

    assert_city_population_ingest_succeeds(&kamu_api_server_client, &dataset_id).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_ingest_from_unreachable_source_retries(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    kamu_api_server_client.auth().login_as_kamu().await;
    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_dataset(&city_population_snapshot(
            "Url",
            "url",
            "http://127.0.0.1:1/data.csv",
        ))
        .await;
    kamu_api_server_client
        .flow()
        .set_ingest_config(&dataset_id, false, false, 3)
        .await;

    assert_matches!(
        kamu_api_server_client
            .flow()
            .trigger_ingest(&dataset_id)
            .await,
        FlowTriggerResponse::Success(_)
    );

    let flow = kamu_api_server_client
        .flow()
        .wait_for_flow(&dataset_id, |flow| flow.status == "RETRYING")
        .await;
    pretty_assertions::assert_eq!(1, flow.task_ids.len());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_ingest_fetches_next_iterations(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let temp_dir = tempfile::tempdir().unwrap();
    for (i, city) in ["A", "B", "C"].iter().enumerate() {
        std::fs::write(
            temp_dir.path().join(format!("chunk-{}.csv", i + 1)),
            format!("city,population\n{city},1000\n"),
        )
        .unwrap();
    }

    kamu_api_server_client.auth().login_as_kamu().await;
    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_dataset(&city_population_snapshot(
            "FilesGlob",
            "path",
            &temp_dir.path().join("chunk-*.csv").display().to_string(),
        ))
        .await;
    kamu_api_server_client
        .flow()
        .set_ingest_config(&dataset_id, false, true, 3)
        .await;

    // One trigger: each iteration that reports more data schedules the next
    assert_matches!(
        kamu_api_server_client
            .flow()
            .trigger_ingest(&dataset_id)
            .await,
        FlowTriggerResponse::Success(_)
    );
    let flows = kamu_api_server_client
        .flow()
        .wait_finished_advancing_time(&dataset_id, 3)
        .await;

    pretty_assertions::assert_eq!(
        vec![Some("FlowSuccessResult"); 3],
        flows
            .iter()
            .map(|f| f.outcome.as_deref())
            .collect::<Vec<_>>()
    );
    pretty_assertions::assert_eq!(
        vec!["A", "B", "C"],
        kamu_api_server_client
            .odf_query()
            .query_rows(QUERY_CITIES)
            .await
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_ingest_fetching_uncacheable(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    // A source without `ETag` or `Last-Modified` records no source state, so
    // once it has data it is uncacheable
    let source = MockCsvSource::start("city,population\nA,1000\n").await;

    kamu_api_server_client.auth().login_as_kamu().await;
    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_dataset(&city_population_snapshot("Url", "url", &source.url()))
        .await;

    kamu_api_server_client.flow().run_ingest(&dataset_id).await;

    source.replace("city,population\nB,2000\n").await;

    // Past the throttling period of the previous flow
    kamu_api_server_client
        .e2e()
        .advance_frozen_system_time(1)
        .await;
    kamu_api_server_client.flow().run_ingest(&dataset_id).await;
    pretty_assertions::assert_eq!(
        vec!["A"],
        kamu_api_server_client
            .odf_query()
            .query_rows(QUERY_CITIES)
            .await
    );

    kamu_api_server_client
        .e2e()
        .advance_frozen_system_time(2)
        .await;
    kamu_api_server_client
        .flow()
        .run_ingest_fetching_uncacheable(&dataset_id)
        .await;

    let flows = kamu_api_server_client.flow().list_flows(&dataset_id).await;
    // Newest first; only the forced trigger carries an ingest configuration
    pretty_assertions::assert_eq!(
        vec![Some(true), None, None],
        flows
            .iter()
            .map(|f| f.fetch_uncacheable)
            .collect::<Vec<_>>()
    );
    pretty_assertions::assert_eq!(
        vec!["A", "B"],
        kamu_api_server_client
            .odf_query()
            .query_rows(QUERY_CITIES)
            .await
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: the flow retries the same, and its task is
/// a `Task` resource
pub async fn test_trigger_flow_ingest_from_unreachable_source_retries_as_task_resources(
    client: KamuApiServerClient,
) {
    test_trigger_flow_ingest_from_unreachable_source_retries(client.clone()).await;
    ResourceCtx::assert_admin_sees_dataset_tasks(
        &client,
        "city-population",
        "PollingIngest",
        &["Failed"],
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: each iteration is a `Task` resource
pub async fn test_trigger_flow_ingest_fetches_next_iterations_as_task_resources(
    client: KamuApiServerClient,
) {
    test_trigger_flow_ingest_fetches_next_iterations(client.clone()).await;
    ResourceCtx::assert_admin_sees_dataset_tasks(
        &client,
        "city-population",
        "PollingIngest",
        &["Success"; 3],
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: the flow's configuration reaches the
/// `Task` resource, as only the forced one fetches the changed source
pub async fn test_trigger_flow_ingest_fetching_uncacheable_as_task_resources(
    client: KamuApiServerClient,
) {
    test_trigger_flow_ingest_fetching_uncacheable(client.clone()).await;
    ResourceCtx::assert_admin_sees_dataset_tasks(
        &client,
        "city-population",
        "PollingIngest",
        &["Success", "NoOp", "Success"],
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const CITY_POPULATION_CSV: &str = "city,population\nA,1000\nB,2000\n";

const QUERY_CITIES: &str = "SELECT city FROM 'city-population' ORDER BY city";

/// A root dataset `city-population` reading CSV with `city` and `population`
/// from a polling source of `fetch_kind`, whose `fetch_key` is `fetch_value`
fn city_population_snapshot(fetch_kind: &str, fetch_key: &str, fetch_value: &str) -> String {
    city_population_snapshot_with_fetch(
        "city-population",
        &format!(r#"{{ kind: {fetch_kind}, {fetch_key}: "{fetch_value}" }}"#),
    )
}

/// `city_population_root_snapshot` escaped for a GraphQL string
fn city_population_snapshot_with_fetch(dataset_name: &str, fetch: &str) -> String {
    city_population_root_snapshot(dataset_name, fetch)
        .escape_default()
        .to_string()
}

/// Ingests `CITY_POPULATION_CSV` into `city-population` as its only flow, which
/// succeeds
async fn assert_city_population_ingest_succeeds(
    kamu_api_server_client: &KamuApiServerClient,
    dataset_id: &odf::DatasetID,
) {
    kamu_api_server_client.flow().run_ingest(dataset_id).await;

    let flows = kamu_api_server_client.flow().list_flows(dataset_id).await;
    pretty_assertions::assert_eq!(
        vec![Some("FlowSuccessResult")],
        flows
            .iter()
            .map(|f| f.outcome.as_deref())
            .collect::<Vec<_>>()
    );
    pretty_assertions::assert_eq!(
        vec!["A", "B"],
        kamu_api_server_client
            .odf_query()
            .query_rows(QUERY_CITIES)
            .await
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_execute_transform(mut kamu_api_server_client: KamuApiServerClient) {
    kamu_api_server_client.auth().login_as_kamu().await;

    kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let CreateDatasetResponse {
        dataset_id: derivative_dataset_id,
        ..
    } = kamu_api_server_client.dataset().create_leaderboard().await;

    pretty_assertions::assert_eq!(
        "",
        kamu_api_server_client
            .dataset()
            .tail_data(&derivative_dataset_id)
            .await
    );

    let flow = kamu_api_server_client
        .flow()
        .run_transform(&derivative_dataset_id)
        .await;

    pretty_assertions::assert_eq!(
        Some("FlowDescriptionUpdateResultSuccess"),
        flow.transform_result.as_deref()
    );
    pretty_assertions::assert_eq!(Some(2), flow.transformed_records);
    pretty_assertions::assert_eq!(
        indoc::indoc!(
            r#"
            offset,op,system_time,match_time,place,match_id,player_id,score
            0,0,2050-01-02T03:04:05Z,2000-01-01T00:00:00Z,1,1,Alice,100
            1,0,2050-01-02T03:04:05Z,2000-01-01T00:00:00Z,2,1,Bob,80"#
        ),
        kamu_api_server_client
            .dataset()
            .tail_data(&derivative_dataset_id)
            .await
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: the flow reports the same, and its work
/// was a `Task` resource
pub async fn test_trigger_flow_execute_transform_as_task_resource(client: KamuApiServerClient) {
    test_trigger_flow_execute_transform(client.clone()).await;

    ResourceCtx::assert_admin_sees_dataset_tasks(&client, "leaderboard", "Transform", &["Success"])
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_execute_transform_no_set_transform(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let derivative_dataset_snapshot = indoc::indoc!(
        r#"
        kind: DatasetSnapshot
        version: 1
        content:
          name: derivative-dataset
          kind: Derivative
          metadata: []
        "#
    )
    .escape_default()
    .to_string();

    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: derivative_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_dataset(&derivative_dataset_snapshot)
        .await;

    assert_matches!(
        kamu_api_server_client
            .flow()
            .trigger_transform(&derivative_dataset_id)
            .await,
        FlowTriggerResponse::Error(message)
            if message == "Flow didn't meet preconditions: 'No SetTransform event defined'"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_execute_transform_after_input_watermark_advanced(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let CreateDatasetResponse {
        dataset_id: derivative_dataset_id,
        ..
    } = kamu_api_server_client.dataset().create_leaderboard().await;
    kamu_api_server_client
        .flow()
        .run_transform(&derivative_dataset_id)
        .await;
    kamu_api_server_client
        .e2e()
        .advance_frozen_system_time(1)
        .await;

    let watermark = Utc.with_ymd_and_hms(2000, 1, 5, 0, 0, 0).unwrap();
    kamu_api_server_client
        .dataset()
        .set_watermark(&root_dataset_id, watermark)
        .await;

    let flow = kamu_api_server_client
        .flow()
        .run_transform(&derivative_dataset_id)
        .await;

    pretty_assertions::assert_eq!(
        Some("FlowDescriptionUpdateResultSuccess"),
        flow.transform_result.as_deref()
    );
    pretty_assertions::assert_eq!(Some(0), flow.transformed_records);
    pretty_assertions::assert_eq!(Some(watermark), flow.updated_watermark);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_execute_transform_with_unknown_engine_fails(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    kamu_api_server_client.auth().login_as_kamu().await;

    kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let CreateDatasetResponse {
        dataset_id: derivative_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_dataset(
            &DATASET_DERIVATIVE_LEADERBOARD_SNAPSHOT_STR
                .replace("engine: datafusion", "engine: no-such-engine")
                .escape_default()
                .to_string(),
        )
        .await;

    let flow = kamu_api_server_client
        .flow()
        .run_transform(&derivative_dataset_id)
        .await;

    pretty_assertions::assert_eq!(Some("FlowFailedError"), flow.outcome.as_deref());
    pretty_assertions::assert_eq!(Some(false), flow.failure_recoverable);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_hard_compaction(mut kamu_api_server_client: KamuApiServerClient) {
    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset()
        .await;
    let dataset_alias = DATASET_ROOT_PLAYER_NAME.as_unqualified_alias();

    // Ingesting data in multiple chunks

    for chunk in [
        DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_1,
        DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2,
        DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_3,
    ] {
        kamu_api_server_client
            .dataset()
            .ingest_data(&dataset_alias, RequestBody::NdJson(chunk.into()))
            .await;
    }

    pretty_assertions::assert_eq!(
        indoc::indoc!(
            r#"
            op,system_time,match_time,match_id,player_id,score
            0,2050-01-02T03:04:05Z,2000-01-01T00:00:00Z,1,Bob,80
            0,2050-01-02T03:04:05Z,2000-01-01T00:00:00Z,1,Alice,100
            0,2050-01-02T03:04:05Z,2000-01-02T00:00:00Z,2,Alice,70
            0,2050-01-02T03:04:05Z,2000-01-02T00:00:00Z,2,Charlie,90
            0,2050-01-02T03:04:05Z,2000-01-03T00:00:00Z,3,Bob,60
            0,2050-01-02T03:04:05Z,2000-01-03T00:00:00Z,3,Charlie,110"#
        ),
        kamu_api_server_client
            .odf_query()
            .query_player_scores_dataset()
            .await
    );

    // Verify that there are multiple date blocks (3 AddData)

    pretty_assertions::assert_eq!(
        vec![
            (6, odf::metadata::MetadataEventTypeFlags::ADD_DATA),
            (5, odf::metadata::MetadataEventTypeFlags::ADD_DATA),
            (4, odf::metadata::MetadataEventTypeFlags::ADD_DATA),
            (3, odf::metadata::MetadataEventTypeFlags::SET_DATA_SCHEMA),
            (2, odf::metadata::MetadataEventTypeFlags::SET_VOCAB),
            (1, odf::metadata::MetadataEventTypeFlags::ADD_PUSH_SOURCE),
            (0, odf::metadata::MetadataEventTypeFlags::SEED),
        ],
        kamu_api_server_client
            .dataset()
            .blocks(&root_dataset_id)
            .await
            .blocks
            .into_iter()
            .map(|block| (block.sequence_number, block.event))
            .collect::<Vec<_>>()
    );

    kamu_api_server_client
        .flow()
        .run_compaction(&root_dataset_id)
        .await;

    pretty_assertions::assert_eq!(
        indoc::indoc!(
            r#"
            op,system_time,match_time,match_id,player_id,score
            0,2050-01-02T03:04:05Z,2000-01-01T00:00:00Z,1,Bob,80
            0,2050-01-02T03:04:05Z,2000-01-01T00:00:00Z,1,Alice,100
            0,2050-01-02T03:04:05Z,2000-01-02T00:00:00Z,2,Alice,70
            0,2050-01-02T03:04:05Z,2000-01-02T00:00:00Z,2,Charlie,90
            0,2050-01-02T03:04:05Z,2000-01-03T00:00:00Z,3,Bob,60
            0,2050-01-02T03:04:05Z,2000-01-03T00:00:00Z,3,Charlie,110"#
        ),
        kamu_api_server_client
            .odf_query()
            .query_player_scores_dataset()
            .await
    );

    // Checking that there is now only one block of data

    pretty_assertions::assert_eq!(
        vec![
            (4, odf::metadata::MetadataEventTypeFlags::ADD_DATA),
            (3, odf::metadata::MetadataEventTypeFlags::SET_DATA_SCHEMA),
            (2, odf::metadata::MetadataEventTypeFlags::SET_VOCAB),
            (1, odf::metadata::MetadataEventTypeFlags::ADD_PUSH_SOURCE),
            (0, odf::metadata::MetadataEventTypeFlags::SEED),
        ],
        kamu_api_server_client
            .dataset()
            .blocks(&root_dataset_id)
            .await
            .blocks
            .into_iter()
            .map(|block| (block.sequence_number, block.event))
            .collect::<Vec<_>>()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: the chain is compacted the same, by a
/// `Task` resource
pub async fn test_trigger_flow_hard_compaction_as_task_resource(client: KamuApiServerClient) {
    test_trigger_flow_hard_compaction(client.clone()).await;

    ResourceCtx::assert_admin_sees_dataset_tasks(
        &client,
        "player-scores",
        "Compaction",
        &["Success"],
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_reset(mut kamu_api_server_client: KamuApiServerClient) {
    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset()
        .await;

    pretty_assertions::assert_eq!(
        vec![
            (2, odf::metadata::MetadataEventTypeFlags::SET_VOCAB),
            (1, odf::metadata::MetadataEventTypeFlags::ADD_PUSH_SOURCE),
            (0, odf::metadata::MetadataEventTypeFlags::SEED),
        ],
        kamu_api_server_client
            .dataset()
            .blocks(&root_dataset_id)
            .await
            .blocks
            .into_iter()
            .map(|block| (block.sequence_number, block.event))
            .collect::<Vec<_>>()
    );

    let flow = kamu_api_server_client
        .flow()
        .run_reset(&root_dataset_id)
        .await;
    pretty_assertions::assert_eq!(
        Some("FlowSuccessResult"),
        flow.outcome.as_deref(),
        "{flow:?}"
    );

    pretty_assertions::assert_eq!(
        vec![(0, odf::metadata::MetadataEventTypeFlags::SEED)],
        kamu_api_server_client
            .dataset()
            .blocks(&root_dataset_id)
            .await
            .blocks
            .into_iter()
            .map(|block| (block.sequence_number, block.event))
            .collect::<Vec<_>>()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: the dataset is reset the same, by a `Task`
/// resource
pub async fn test_trigger_flow_reset_as_task_resource(client: KamuApiServerClient) {
    test_trigger_flow_reset(client.clone()).await;

    ResourceCtx::assert_admin_sees_dataset_tasks(&client, "player-scores", "Reset", &["Success"])
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_trigger_flow_reset_metadata_only(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset()
        .await;
    let dataset_alias = DATASET_ROOT_PLAYER_NAME.as_unqualified_alias();

    // Ingesting data in multiple chunks

    for chunk in [
        DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_1,
        DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_2,
        DATASET_ROOT_PLAYER_SCORES_INGEST_DATA_NDJSON_CHUNK_3,
    ] {
        kamu_api_server_client
            .dataset()
            .ingest_data(&dataset_alias, RequestBody::NdJson(chunk.into()))
            .await;
    }

    pretty_assertions::assert_eq!(
        indoc::indoc!(
            r#"
            op,system_time,match_time,match_id,player_id,score
            0,2050-01-02T03:04:05Z,2000-01-01T00:00:00Z,1,Bob,80
            0,2050-01-02T03:04:05Z,2000-01-01T00:00:00Z,1,Alice,100
            0,2050-01-02T03:04:05Z,2000-01-02T00:00:00Z,2,Alice,70
            0,2050-01-02T03:04:05Z,2000-01-02T00:00:00Z,2,Charlie,90
            0,2050-01-02T03:04:05Z,2000-01-03T00:00:00Z,3,Bob,60
            0,2050-01-02T03:04:05Z,2000-01-03T00:00:00Z,3,Charlie,110"#
        ),
        kamu_api_server_client
            .odf_query()
            .query_player_scores_dataset()
            .await
    );

    // Verify that there are multiple date blocks (3 AddData)

    pretty_assertions::assert_eq!(
        vec![
            (6, odf::metadata::MetadataEventTypeFlags::ADD_DATA),
            (5, odf::metadata::MetadataEventTypeFlags::ADD_DATA),
            (4, odf::metadata::MetadataEventTypeFlags::ADD_DATA),
            (3, odf::metadata::MetadataEventTypeFlags::SET_DATA_SCHEMA),
            (2, odf::metadata::MetadataEventTypeFlags::SET_VOCAB),
            (1, odf::metadata::MetadataEventTypeFlags::ADD_PUSH_SOURCE),
            (0, odf::metadata::MetadataEventTypeFlags::SEED),
        ],
        kamu_api_server_client
            .dataset()
            .blocks(&root_dataset_id)
            .await
            .blocks
            .into_iter()
            .map(|block| (block.sequence_number, block.event))
            .collect::<Vec<_>>()
    );

    let flow = kamu_api_server_client
        .flow()
        .run_reset_to_metadata_only(&root_dataset_id)
        .await;
    pretty_assertions::assert_eq!(
        Some("FlowSuccessResult"),
        flow.outcome.as_deref(),
        "{flow:?}"
    );

    pretty_assertions::assert_eq!(
        "", // empty, as we have reset all data records
        kamu_api_server_client
            .odf_query()
            .query_player_scores_dataset()
            .await
    );

    // Checking that there is now only one block of data

    pretty_assertions::assert_eq!(
        vec![
            (3, odf::metadata::MetadataEventTypeFlags::SET_DATA_SCHEMA),
            (2, odf::metadata::MetadataEventTypeFlags::SET_VOCAB),
            (1, odf::metadata::MetadataEventTypeFlags::ADD_PUSH_SOURCE),
            (0, odf::metadata::MetadataEventTypeFlags::SEED),
        ],
        kamu_api_server_client
            .dataset()
            .blocks(&root_dataset_id)
            .await
            .blocks
            .into_iter()
            .map(|block| (block.sequence_number, block.event))
            .collect::<Vec<_>>()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: the data is dropped the same, by a `Task`
/// resource
pub async fn test_trigger_flow_reset_metadata_only_as_task_resource(client: KamuApiServerClient) {
    test_trigger_flow_reset_metadata_only(client.clone()).await;

    ResourceCtx::assert_admin_sees_dataset_tasks(
        &client,
        "player-scores",
        "ResetToMetadata",
        &["Success"],
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A derivative is verified by replaying its transform with the real engine. A
/// root whose data file was lost fails, and the flow names the block
pub async fn test_trigger_flow_verify(mut kamu_api_server_client: KamuApiServerClient) {
    kamu_api_server_client.auth().login_as_kamu().await;
    let root = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let derivative = kamu_api_server_client.dataset().create_leaderboard().await;
    kamu_api_server_client
        .flow()
        .run_transform(&derivative.dataset_id)
        .await;

    let flow = kamu_api_server_client
        .flow()
        .run_verify(&derivative.dataset_id, true)
        .await;
    pretty_assertions::assert_eq!(
        json!({
            "verifiedHead": kamu_api_server_client
                .odf_transfer()
                .head(&derivative.dataset_alias)
                .await,
            "replayedTransform": true,
        }),
        flow.verify_result,
        "{flow:?}"
    );

    kamu_api_server_client
        .dataset()
        .delete_data_files(&root.dataset_id);

    let flow = kamu_api_server_client
        .flow()
        .run_verify(&root.dataset_id, false)
        .await;
    pretty_assertions::assert_eq!(
        json!({
            "problem": "DATA_DOES_NOT_MATCH_METADATA",
            "blockHash": kamu_api_server_client
                .odf_transfer()
                .head(&root.dataset_alias)
                .await,
        }),
        flow.failure_reason,
        "{flow:?}"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: the flows report the same, and their work
/// was done by `Task` resources
pub async fn test_trigger_flow_verify_as_task_resources(client: KamuApiServerClient) {
    test_trigger_flow_verify(client.clone()).await;

    ResourceCtx::assert_admin_sees_dataset_tasks_of_kinds(
        &client,
        "leaderboard",
        &[("Transform", "Success"), ("Verify", "Success")],
    )
    .await;
    ResourceCtx::assert_admin_sees_dataset_tasks(&client, "player-scores", "Verify", &["Failed"])
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_transform_trigger_recovers_from_input_reset_to_metadata(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let derivative_dataset_id =
        reset_root_to_metadata_behind_in_sync_leaderboard(&mut kamu_api_server_client).await;

    kamu_api_server_client
        .flow()
        .set_reactive_transform_trigger(&derivative_dataset_id, "RECOVER")
        .await;
    kamu_api_server_client
        .flow()
        .wait(&derivative_dataset_id, 2)
        .await;

    // Root has no data left, so nothing is transformed after the reset
    pretty_assertions::assert_eq!(
        vec![
            "FlowDescriptionDatasetResetToMetadata",
            "FlowDescriptionDatasetExecuteTransform",
        ],
        kamu_api_server_client
            .flow()
            .list_flows(&derivative_dataset_id)
            .await
            .into_iter()
            .map(|flow| flow.description)
            .collect::<Vec<_>>()
    );
    pretty_assertions::assert_eq!(
        "",
        kamu_api_server_client
            .dataset()
            .tail_data(&derivative_dataset_id)
            .await
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_transform_trigger_recovers_from_input_reset_with_new_data(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let derivative_dataset_id =
        reset_root_to_metadata_behind_in_sync_leaderboard(&mut kamu_api_server_client).await;

    // The new root records reach the same offset as the reset ones
    kamu_api_server_client
        .dataset()
        .ingest_player_scores_chunk_2(&DATASET_ROOT_PLAYER_NAME.as_unqualified_alias())
        .await;

    kamu_api_server_client
        .flow()
        .set_reactive_transform_trigger(&derivative_dataset_id, "RECOVER")
        .await;
    kamu_api_server_client
        .flow()
        .wait(&derivative_dataset_id, 3)
        .await;

    pretty_assertions::assert_eq!(
        vec![
            "FlowDescriptionDatasetExecuteTransform",
            "FlowDescriptionDatasetResetToMetadata",
            "FlowDescriptionDatasetExecuteTransform",
        ],
        kamu_api_server_client
            .flow()
            .list_flows(&derivative_dataset_id)
            .await
            .into_iter()
            .map(|flow| flow.description)
            .collect::<Vec<_>>()
    );

    // Derived data is rebuilt from the new root records only
    let derivative_dataset_query = indoc::indoc!(
        r#"
        SELECT match_time,
               place,
               match_id,
               player_id,
               score
        FROM 'leaderboard'
        ORDER BY place
        "#
    );
    assert_matches!(
        kamu_api_server_client.odf_query().query(derivative_dataset_query).await,
        Ok(result)
            if result == indoc::indoc!(
                r#"
                match_time,place,match_id,player_id,score
                2000-01-02T00:00:00Z,1,2,Charlie,90
                2000-01-02T00:00:00Z,2,2,Alice,70"#
            )
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// With `flowSystem.taskSystem: New`: the derivative recovers the same, and all
/// its flows were `Task` resources
pub async fn test_transform_trigger_recovers_from_input_reset_with_new_data_as_task_resources(
    client: KamuApiServerClient,
) {
    test_transform_trigger_recovers_from_input_reset_with_new_data(client.clone()).await;

    ResourceCtx::assert_admin_sees_dataset_tasks_of_kinds(
        &client,
        "leaderboard",
        &[
            ("Transform", "Success"),
            ("ResetToMetadata", "Success"),
            ("Transform", "Success"),
        ],
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Creates `player-scores` with data and a `leaderboard` transformed from it,
/// then resets the root to metadata while the leaderboard has no trigger to
/// notice it. Returns the leaderboard's ID
async fn reset_root_to_metadata_behind_in_sync_leaderboard(
    kamu_api_server_client: &mut KamuApiServerClient,
) -> odf::DatasetID {
    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_player_scores_dataset_with_data()
        .await;
    let CreateDatasetResponse {
        dataset_id: derivative_dataset_id,
        ..
    } = kamu_api_server_client.dataset().create_leaderboard().await;

    kamu_api_server_client
        .flow()
        .run_transform(&derivative_dataset_id)
        .await;
    kamu_api_server_client
        .flow()
        .run_reset_to_metadata_only(&root_dataset_id)
        .await;

    derivative_dataset_id
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_flow_planning_failure(mut kamu_api_server_client: KamuApiServerClient) {
    let temp_dir = tempfile::tempdir().unwrap();

    let root_dataset_snapshot = indoc::formatdoc!(
        r#"
        kind: DatasetSnapshot
        version: 1
        content:
          name: root-dataset
          kind: Root
          metadata:
            - kind: SetPollingSource
              fetch:
                kind: FilesGlob
                path: {}
              read:
                kind: Csv
                header: true
                schema:
                  fields:
                  - name: event_time
                    type: Timestamp
                  - name: city
                    type: String
                  - name: population
                    type: Int64
              merge:
                kind: Ledger
                primaryKey:
                  - event_time
                  - city
        "#,
        temp_dir.path().join("chunk-*.csv").display()
    )
    .escape_default()
    .to_string();

    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id,
        dataset_alias,
    } = kamu_api_server_client
        .dataset()
        .create_dataset(&root_dataset_snapshot)
        .await;

    let kamu = KamuCliPuppet::new(kamu_api_server_client.get_workspace_path());
    kamu.execute([
        "repo",
        "alias",
        "add",
        &dataset_alias.dataset_name,
        "http://foo", // Invalid URL to trigger recoverable failure
        "--pull",
    ])
    .await
    .success();

    kamu_api_server_client.flow().run_ingest(&dataset_id).await;

    kamu_api_server_client
        .graphql_api_call_assert(
            &get_dataset_list_flows_query(&dataset_id),
            Ok(&indoc::indoc!(
                r#"
                {
                  "datasets": {
                    "__typename": "Datasets",
                    "byId": {
                      "__typename": "Dataset",
                      "alias": "kamu/root-dataset",
                      "flows": {
                        "__typename": "DatasetFlows",
                        "runs": {
                          "__typename": "DatasetFlowRuns",
                          "table": {
                            "__typename": "FlowConnection",
                            "edges": [
                              {
                                "__typename": "FlowEdge",
                                "node": {
                                  "__typename": "Flow",
                                  "configSnapshot": null,
                                  "datasetId": $datasetId,
                                  "description": {
                                    "__typename": "FlowDescriptionDatasetPollingIngest",
                                    "ingestResult": null
                                  },
                                  "initiator": {
                                    "__typename": "Account",
                                    "accountName": "kamu",
                                    "accountType": "USER",
                                    "avatarUrl": "https://avatars.githubusercontent.com/u/50896974?s=200&v=4",
                                    "displayName": "kamu",
                                    "isAdmin": true
                                  },
                                  "outcome": {
                                    "__typename": "FlowFailedError",
                                    "reason": {
                                      "__typename": "TaskFailureReasonGeneral",
                                      "message": "FAILED",
                                      "recoverable": true
                                    }
                                  },
                                  "startCondition": null,
                                  "status": "FINISHED",
                                  "timing": {
                                    "__typename": "FlowTimingRecords"
                                  }
                                }
                              }
                            ],
                            "nodes": [
                              {
                                "__typename": "Flow",
                                "configSnapshot": null,
                                "datasetId": $datasetId,
                                "description": {
                                  "__typename": "FlowDescriptionDatasetPollingIngest",
                                  "ingestResult": null
                                },
                                "initiator": {
                                  "__typename": "Account",
                                  "accountName": "kamu",
                                  "accountType": "USER",
                                  "avatarUrl": "https://avatars.githubusercontent.com/u/50896974?s=200&v=4",
                                  "displayName": "kamu",
                                  "isAdmin": true
                                },
                                "outcome": {
                                  "__typename": "FlowFailedError",
                                  "reason": {
                                    "__typename": "TaskFailureReasonGeneral",
                                    "message": "FAILED",
                                    "recoverable": true
                                  }
                                },
                                "startCondition": null,
                                "status": "FINISHED",
                                "timing": {
                                  "__typename": "FlowTimingRecords"
                                }
                              }
                            ],
                            "pageInfo": {
                              "__typename": "PageBasedInfo",
                              "currentPage": 0,
                              "hasNextPage": false,
                              "hasPreviousPage": false,
                              "totalPages": 1
                            },
                            "totalCount": 1
                          },
                          "tiles": {
                            "__typename": "FlowConnection",
                            "nodes": [
                              {
                                "__typename": "Flow",
                                "initiator": {
                                  "__typename": "Account",
                                  "accountName": "kamu"
                                },
                                "outcome": {
                                  "__typename": "FlowFailedError",
                                  "reason": {
                                    "__typename": "TaskFailureReasonGeneral",
                                    "message": "FAILED",
                                    "recoverable": true
                                  }
                                },
                                "status": "FINISHED",
                                "timing": {
                                  "__typename": "FlowTimingRecords"
                                }
                              }
                            ],
                            "totalCount": 1
                          }
                        }
                      },
                      "kind": "ROOT",
                      "metadata": {
                        "__typename": "DatasetMetadata",
                        "currentPollingSource": {
                          "__typename": "SetPollingSource",
                          "fetch": {
                            "__typename": "FetchStepFilesGlob",
                            "cache": null,
                            "eventTime": null,
                            "order": null,
                            "path": $tmpPath
                          }
                        },
                        "currentTransform": null
                      },
                      "name": "root-dataset",
                      "owner": {
                        "__typename": "Account",
                        "accountName": "kamu"
                      }
                    }
                  }
                }
                "#
            )
                .replace("$datasetId", &format!("\"{dataset_id}\""))
                .replace("$tmpPath", &format!("\"{}\"", temp_dir.path().join("chunk-*.csv").display()))
          ),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_ingest_flow_lists_reactive_transform_downstream(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let temp_dir = tempfile::tempdir().unwrap();

    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_dataset(&DATASET_ROOT_CITY_POPULATION_SNAPSHOT.replace(
            "<chunks_glob>",
            &temp_dir.path().join("chunk-*.csv").display().to_string(),
        ))
        .await;
    let CreateDatasetResponse {
        dataset_id: derived_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_dataset(&DATASET_DERIVATIVE_CITY_POPULATION_SNAPSHOT)
        .await;

    kamu_api_server_client
        .flow()
        .set_reactive_transform_trigger(&derived_dataset_id, "RECOVER")
        .await;

    std::fs::write(
        temp_dir.path().join("chunk-1.csv"),
        indoc::indoc!(
            r#"
            event_time,city,population
            2020-01-01,A,1000
            "#
        ),
    )
    .unwrap();

    let FlowTriggerResponse::Success(ingest_flow_id) = kamu_api_server_client
        .flow()
        .trigger_ingest(&root_dataset_id)
        .await
    else {
        panic!("ingest flow must be triggered");
    };

    kamu_api_server_client
        .flow()
        .wait(&root_dataset_id, 1)
        .await;
    kamu_api_server_client
        .flow()
        .wait(&derived_dataset_id, 1)
        .await;

    let transform_flows = kamu_api_server_client
        .flow()
        .list_flows(&derived_dataset_id)
        .await;

    pretty_assertions::assert_eq!(
        vec![FlowDownstreamSummary {
            flow_id: transform_flows[0].flow_id.clone(),
            dataset_id: Some(derived_dataset_id.as_did_str().to_string()),
            description: Some("FlowDescriptionDatasetExecuteTransform".to_owned()),
        }],
        kamu_api_server_client
            .flow()
            .downstream_flows(&root_dataset_id, ingest_flow_id, 1)
            .await
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Helpers
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn get_dataset_list_flows_query(dataset_id: &odf::DatasetID) -> String {
    // The query is almost identical to kamu-web-ui, for ease of later edits.
    // Except for commented dynamic dataset ID fields:
    // - search FlowDescriptionDatasetHardCompaction (datasetId)
    // - search DatasetBasics (id)
    // - search FlowDescriptionDatasetExecuteTransform (id)
    // - search FlowItemWidgetData.timing:
    //   - awaitingExecutorSince
    //   - runningSince
    //   - lastAttemptFinishedAt
    // - search FlowSummaryData (flowId)
    // - search AccountBasics (id)
    // - search Account (id)

    indoc::indoc!(
        r#"
        query getDatasetListFlows() {
          datasets {
            byId(datasetId: $datasetId) {
              ...DatasetListFlowsData
              flows {
                runs {
                  table: listFlows(
                    page: $page
                    perPage: $perPageTable
                    filters: $filters
                  ) {
                    ...FlowConnectionData
                    __typename
                  }
                  tiles: listFlows(
                    page: 0
                    perPage: $perPageTiles
                    filters: { byProcessType: null, byStatus: null, byInitiator: null }
                  ) {
                    ...FlowConnectionWidgetData
                    __typename
                  }
                  __typename
                }
                __typename
              }
              __typename
            }
            __typename
          }
        }

        fragment DatasetListFlowsData on Dataset {
          ...DatasetBasics
          metadata {
            currentPollingSource {
              fetch {
                ...FetchStepUrlData
                ...FetchStepFilesGlobData
                ...FetchStepContainerData
                __typename
              }
              __typename
            }
            currentTransform {
              inputs {
                __typename
              }
              transform {
                ... on TransformSql {
                  engine
                  __typename
                }
                __typename
              }
              __typename
            }
            __typename
          }
          __typename
        }

        fragment DatasetBasics on Dataset {
          # id
          kind
          name
          owner {
            ...AccountBasics
            __typename
          }
          alias
          __typename
        }

        fragment AccountBasics on Account {
          accountName
          __typename
        }

        fragment FetchStepUrlData on FetchStepUrl {
          url
          eventTime {
            ... on EventTimeSourceFromPath {
              pattern
              timestampFormat
              __typename
            }
            ... on EventTimeSourceFromMetadata {
              __typename
            }
            ... on EventTimeSourceFromSystemTime {
              __typename
            }
            __typename
          }
          headers {
            name
            value
            __typename
          }
          cache {
            __typename
          }
          __typename
        }

        fragment FetchStepFilesGlobData on FetchStepFilesGlob {
          path
          eventTime {
            ... on EventTimeSourceFromPath {
              pattern
              timestampFormat
              __typename
            }
            ... on EventTimeSourceFromMetadata {
              __typename
            }
            ... on EventTimeSourceFromSystemTime {
              __typename
            }
            __typename
          }
          cache {
            __typename
          }
          order
          __typename
        }

        fragment FetchStepContainerData on FetchStepContainer {
          image
          command
          args
          env {
            name
            value
            __typename
          }
          __typename
        }

        fragment FlowConnectionData on FlowConnection {
          nodes {
            ...FlowSummaryData
            __typename
          }
          totalCount
          pageInfo {
            ...DatasetPageInfo
            __typename
          }
          edges {
            node {
              ...FlowSummaryData
              __typename
            }
            __typename
          }
          __typename
        }

        fragment FlowSummaryData on Flow {
          datasetId
          description {
            ... on FlowDescriptionDatasetPollingIngest {
              ingestResult {
                ... on FlowDescriptionUpdateResultUpToDate {
                  uncacheable
                }
                ... on FlowDescriptionUpdateResultSuccess {
                  numBlocks
                  numRecords
                  updatedWatermark
                }
              }
              __typename
            }
            ... on FlowDescriptionDatasetPushIngest {
              sourceName
              ingestResult {
                ... on FlowDescriptionUpdateResultUpToDate {
                  uncacheable
                }
                ... on FlowDescriptionUpdateResultSuccess {
                  numBlocks
                  numRecords
                  updatedWatermark
                }
                __typename
              }
            }
            ... on FlowDescriptionDatasetExecuteTransform {
              transformResult {
                ... on FlowDescriptionUpdateResultUpToDate {
                  uncacheable
                }
                ... on FlowDescriptionUpdateResultSuccess {
                  numBlocks
                  numRecords
                  updatedWatermark
                }
                __typename
              }
            }
            ... on FlowDescriptionDatasetHardCompaction {
              compactionResult {
                ... on FlowDescriptionReorganizationSuccess {
                  originalBlocksCount
                  resultingBlocksCount
                  newHead
                }
                ... on FlowDescriptionReorganizationNothingToDo {
                  message
                  dummy
                }
                __typename
              }
            }
            ... on FlowDescriptionSystemGC {
              dummy
            }
            ... on FlowDescriptionDatasetReset {
              resetResult {
                newHead
                __typename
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
                  dummy
                }
                __typename
              }
            }
            __typename
          }
          # flowId
          status
          initiator {
            ...Account
            __typename
          }
          outcome {
            ...FlowOutcomeData
            __typename
          }
          timing {
            __typename
          }
          startCondition {
            __typename
            ... on FlowStartConditionThrottling {
              intervalSec
              wakeUpAt
              shiftedFrom
              __typename
            }
            ... on FlowStartConditionReactive {
              activeBatchingRule {
                ... on FlowTriggerBatchingRule {
                  ... on FlowTriggerBatchingRuleBuffering {
                    minRecordsToAwait
                    maxBatchingInterval {
                      ...TimeDeltaData
                      __typename
                    }
                  }
                }
                __typename
              }
              batchingDeadline
              accumulatedRecordsCount
              watermarkModified
              forBreakingChange
              __typename
            }
            ... on FlowStartConditionSchedule {
              wakeUpAt
              __typename
            }
            ... on FlowStartConditionExecutor {
              taskId
              __typename
            }
          }
          configSnapshot {
            ... on FlowConfigRuleIngest {
              fetchUncacheable
            }
            ... on FlowConfigRuleCompaction {
              maxSliceSize
              maxSliceRecords
            }
            __typename
          }
          __typename
        }

        fragment Account on Account {
          accountName
          displayName
          accountType
          avatarUrl
          isAdmin
          __typename
        }

        fragment FlowOutcomeData on FlowOutcome {
          ... on FlowSuccessResult {
            message
            __typename
          }
          ... on FlowFailedError {
            reason {
              ... on TaskFailureReasonGeneral {
                message
                recoverable
                __typename
              }
              ... on TaskFailureReasonInputDatasetCompacted {
                message
                inputDataset {
                  ... on DatasetAccessResultAccessible {
                    dataset {
                      ...DatasetBasics
                      __typename
                    }
                  }
                  ... on DatasetAccessResultNotAccessible {
                    id
                  }
                  __typename
                }
                __typename
              }
              __typename
            }
            __typename
          }
          ... on FlowAbortedResult {
            message
            __typename
          }
          __typename
        }

        fragment TimeDeltaData on TimeDelta {
          every
          unit
          __typename
        }

        fragment DatasetPageInfo on PageBasedInfo {
          hasNextPage
          hasPreviousPage
          currentPage
          totalPages
          __typename
        }

        fragment FlowConnectionWidgetData on FlowConnection {
          nodes {
            ...FlowItemWidgetData
            __typename
          }
          totalCount
          __typename
        }

        fragment FlowItemWidgetData on Flow {
          status
          initiator {
            accountName
            __typename
          }
          outcome {
            ...FlowOutcomeData
            __typename
          }
          timing {
            # awaitingExecutorSince
            # runningSince
            # lastAttemptFinishedAt
            __typename
          }
          __typename
        }
        "#
    )
    .replace("$datasetId", &format!("\"{dataset_id}\""))
    .replace("$page", "0")
    .replace("$perPageTable", "15")
    .replace("$perPageTiles", "150")
    .replace("$filters", "{}")
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_schedule_change_reaches_waiting_flow(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let temp_dir = tempfile::tempdir().unwrap();

    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_dataset(&DATASET_ROOT_CITY_POPULATION_SNAPSHOT.replace(
            "<chunks_glob>",
            &temp_dir.path().join("chunk-*.csv").display().to_string(),
        ))
        .await;

    // The system time is frozen at 2050-01-02: the flow waits for March
    kamu_api_server_client
        .flow()
        .set_cron_ingest_trigger(&dataset_id, "0 0 1 3 *")
        .await;
    let waiting_flow = kamu_api_server_client
        .flow()
        .wait_for_waiting_flow(&dataset_id, |flow| flow.wake_up_at.is_some())
        .await;
    pretty_assertions::assert_eq!(
        Some(Utc.with_ymd_and_hms(2050, 3, 1, 0, 0, 0).unwrap()),
        waiting_flow.wake_up_at
    );

    // A later schedule postpones the same flow
    kamu_api_server_client
        .flow()
        .set_cron_ingest_trigger(&dataset_id, "0 0 1 6 *")
        .await;
    let postponed_flow = kamu_api_server_client
        .flow()
        .wait_for_waiting_flow(&dataset_id, |flow| {
            flow.wake_up_at == Some(Utc.with_ymd_and_hms(2050, 6, 1, 0, 0, 0).unwrap())
        })
        .await;
    pretty_assertions::assert_eq!(waiting_flow.flow_id, postponed_flow.flow_id);

    // An earlier schedule brings it forward
    kamu_api_server_client
        .flow()
        .set_cron_ingest_trigger(&dataset_id, "0 0 1 2 *")
        .await;
    let advanced_flow = kamu_api_server_client
        .flow()
        .wait_for_waiting_flow(&dataset_id, |flow| {
            flow.wake_up_at == Some(Utc.with_ymd_and_hms(2050, 2, 1, 0, 0, 0).unwrap())
        })
        .await;
    pretty_assertions::assert_eq!(waiting_flow.flow_id, advanced_flow.flow_id);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_config_change_reaches_waiting_flow(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let temp_dir = tempfile::tempdir().unwrap();

    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse { dataset_id, .. } = kamu_api_server_client
        .dataset()
        .create_dataset(&DATASET_ROOT_CITY_POPULATION_SNAPSHOT.replace(
            "<chunks_glob>",
            &temp_dir.path().join("chunk-*.csv").display().to_string(),
        ))
        .await;

    // The system time is frozen at 2050-01-02: the flow waits for March
    kamu_api_server_client
        .flow()
        .set_cron_ingest_trigger(&dataset_id, "0 0 1 3 *")
        .await;
    let waiting_flow = kamu_api_server_client
        .flow()
        .wait_for_waiting_flow(&dataset_id, |flow| flow.wake_up_at.is_some())
        .await;

    kamu_api_server_client
        .flow()
        .set_ingest_config(&dataset_id, true, false, 3)
        .await;

    let configured_flow = kamu_api_server_client
        .flow()
        .wait_for_waiting_flow(&dataset_id, |flow| flow.fetch_uncacheable == Some(true))
        .await;
    pretty_assertions::assert_eq!(waiting_flow.flow_id, configured_flow.flow_id);
    pretty_assertions::assert_eq!(Some(3), configured_flow.retry_max_attempts);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_batching_rule_change_reaches_waiting_flow(
    mut kamu_api_server_client: KamuApiServerClient,
) {
    let temp_dir = tempfile::tempdir().unwrap();

    kamu_api_server_client.auth().login_as_kamu().await;

    let CreateDatasetResponse {
        dataset_id: root_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_dataset(&DATASET_ROOT_CITY_POPULATION_SNAPSHOT.replace(
            "<chunks_glob>",
            &temp_dir.path().join("chunk-*.csv").display().to_string(),
        ))
        .await;
    let CreateDatasetResponse {
        dataset_id: derived_dataset_id,
        ..
    } = kamu_api_server_client
        .dataset()
        .create_dataset(&DATASET_DERIVATIVE_CITY_POPULATION_SNAPSHOT)
        .await;

    // The transform batches inputs until 1000 records, or for a day
    kamu_api_server_client
        .flow()
        .set_buffering_transform_trigger(&derived_dataset_id, 1000, 24)
        .await;

    std::fs::write(
        temp_dir.path().join("chunk-1.csv"),
        indoc::indoc!(
            r#"
            event_time,city,population
            2020-01-01,A,1000
            "#
        ),
    )
    .unwrap();

    kamu_api_server_client
        .flow()
        .run_ingest(&root_dataset_id)
        .await;

    // 1 record so far: the transform keeps batching
    kamu_api_server_client
        .flow()
        .wait_for_waiting_flow(&derived_dataset_id, |flow| {
            flow.start_condition.as_deref() == Some("FlowStartConditionReactive")
        })
        .await;

    // 1 record is enough now: the transform runs without waiting for more inputs
    kamu_api_server_client
        .flow()
        .set_buffering_transform_trigger(&derived_dataset_id, 1, 24)
        .await;
    kamu_api_server_client
        .flow()
        .wait(&derived_dataset_id, 1)
        .await;

    let transform_flows = kamu_api_server_client
        .flow()
        .list_flows(&derived_dataset_id)
        .await;
    pretty_assertions::assert_eq!(
        vec![Some("FlowSuccessResult".to_owned())],
        transform_flows
            .into_iter()
            .map(|flow| flow.outcome)
            .collect::<Vec<_>>()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use container_runtime::*;
use datafusion::prelude::*;
use flate2::Compression;
use flate2::write::GzEncoder;
use indoc::indoc;
use internal_error::ResultIntoInternal;
use kamu::domain::*;
use kamu::testing::*;
use kamu::utils::docker_images;
use kamu::*;
use kamu_accounts::CurrentAccountSubject;
use kamu_datasets::*;
use kamu_datasets_services::DatasetKeyValueServiceSysEnv;
use kamu_ingest_datafusion::DataWriterDataFusion;
use odf::dataset::testing::create_test_dataset_from_snapshot;
use odf::metadata::testing::MetadataFactory;
use random_strings::get_random_name;
use tempfile::TempDir;
use test_utils::HttpFileServer;
use time_source::{SystemTimeSource, SystemTimeSourceStub};
use url::Url;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_snapshot() {
    let harness = IngestTestHarness::new();

    let src_path = harness.temp_dir.path().join("data.csv");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::string("city"),
                        odf::schema::DataField::i64("population"),
                    ])),
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .preprocess(odf::metadata::TransformSql {
                    engine: "datafusion".to_string(),
                    version: None,
                    query: None,
                    queries: Some(vec![
                        odf::metadata::SqlQueryStep {
                            alias: Some("step1".to_string()),
                            query: indoc::indoc!(
                                r#"
                                select
                                    city,
                                    population * 10 as population
                                from input
                                "#
                            )
                            .to_string(),
                        },
                        odf::metadata::SqlQueryStep {
                            alias: None,
                            query: indoc::indoc!(
                                r#"
                                select
                                    city,
                                    population + 1 as population
                                from step1
                                "#
                            )
                            .to_string(),
                        },
                    ]),
                    temporal_tables: None,
                })
                .merge(odf::metadata::MergeStrategySnapshot {
                    primary_key: vec!["city".to_string()],
                    compare_columns: None,
                })
                .build(),
        )
        .build();

    let dataset_alias = dataset_snapshot.name.clone();

    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    // Round 1
    std::fs::write(
        &src_path,
        indoc!(
            "
            city,population
            A,1000
            B,2000
            C,3000
            "
        ),
    )
    .unwrap();

    harness.ingest(target.clone()).await.unwrap();

    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT64 event_time (TIMESTAMP(MILLIS,true));
                  REQUIRED BYTE_ARRAY city (STRING);
                  REQUIRED INT64 population;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+----------------------+------+------------+
                | offset | op | system_time          | event_time           | city | population |
                +--------+----+----------------------+----------------------+------+------------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | A    | 10001      |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | B    | 20001      |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | C    | 30001      |
                +--------+----+----------------------+----------------------+------+------------+
                "#
            ),
        )
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2050-01-01T12:00:00+00:00".to_string())
    );

    // Round 2
    std::fs::write(
        &src_path,
        indoc!(
            "
            city,population
            A,1000
            B,2000
            C,4000
            "
        ),
    )
    .unwrap();

    harness
        .time_source
        .set(Utc.with_ymd_and_hms(2050, 2, 1, 12, 0, 0).unwrap());

    harness.ingest(target.clone()).await.unwrap();

    data_helper
        .assert_last_data_records_eq(indoc!(
            r#"
            +--------+----+----------------------+----------------------+------+------------+
            | offset | op | system_time          | event_time           | city | population |
            +--------+----+----------------------+----------------------+------+------------+
            | 3      | 2  | 2050-02-01T12:00:00Z | 2050-01-01T12:00:00Z | C    | 30001      |
            | 4      | 3  | 2050-02-01T12:00:00Z | 2050-02-01T12:00:00Z | C    | 40001      |
            +--------+----+----------------------+----------------------+------+------------+
            "#
        ))
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2050-02-01T12:00:00+00:00".to_string())
    );

    // Round 3 (no-op, only updates source state)
    std::fs::write(
        &src_path,
        indoc!(
            "
            city,population
            A,1000
            B,2000
            C,4000
            "
        ),
    )
    .unwrap();

    harness
        .time_source
        .set(Utc.with_ymd_and_hms(2050, 2, 1, 12, 0, 0).unwrap());

    harness.ingest(target).await.unwrap();
    let event = data_helper
        .get_last_block_typed::<odf::metadata::AddData>()
        .await
        .event;

    assert_eq!(event.new_data, None);
    assert_eq!(
        event.new_watermark.map(|dt| dt.to_rfc3339()),
        Some("2050-02-01T12:00:00+00:00".to_string())
    );
    assert!(event.new_source_state.is_some());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_ledger() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::timestamp_millis_utc("date"),
                        odf::schema::DataField::string("city"),
                        odf::schema::DataField::i64("population"),
                    ])),
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .merge(odf::metadata::MergeStrategyLedger {
                    primary_key: vec!["date".to_string(), "city".to_string()],
                })
                .build(),
        )
        .push_event(odf::metadata::SetVocab {
            event_time_column: Some("date".to_string()),
            ..Default::default()
        })
        .build();

    let dataset_alias = dataset_snapshot.name.clone();

    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    // Round 1
    std::fs::write(
        &src_path,
        indoc!(
            "
            date,city,population
            2020-01-01,A,1000
            2020-01-01,B,2000
            2020-01-01,C,3000
            "
        ),
    )
    .unwrap();

    harness.ingest(target.clone()).await.unwrap();
    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT64 date (TIMESTAMP(MILLIS,true));
                  REQUIRED BYTE_ARRAY city (STRING);
                  REQUIRED INT64 population;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+----------------------+------+------------+
                | offset | op | system_time          | date                 | city | population |
                +--------+----+----------------------+----------------------+------+------------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T00:00:00Z | A    | 1000       |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T00:00:00Z | B    | 2000       |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T00:00:00Z | C    | 3000       |
                +--------+----+----------------------+----------------------+------+------------+
                "#
            ),
        )
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2020-01-01T00:00:00+00:00".to_string())
    );

    // Round 2
    std::fs::write(
        &src_path,
        indoc!(
            "
            date,city,population
            2020-01-01,B,2000
            2020-01-01,C,3000
            2021-01-01,C,4000
            "
        ),
    )
    .unwrap();

    harness.ingest(target.clone()).await.unwrap();

    data_helper
        .assert_last_data_records_eq(indoc!(
            r#"
            +--------+----+----------------------+----------------------+------+------------+
            | offset | op | system_time          | date                 | city | population |
            +--------+----+----------------------+----------------------+------+------------+
            | 3      | 0  | 2050-01-01T12:00:00Z | 2021-01-01T00:00:00Z | C    | 4000       |
            +--------+----+----------------------+----------------------+------+------------+
            "#
        ))
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2021-01-01T00:00:00+00:00".to_string())
    );

    // Round 3
    std::fs::write(
        &src_path,
        indoc!(
            "
            date,city,population
            2020-01-01,D,4000
            "
        ),
    )
    .unwrap();

    harness.ingest(target.clone()).await.unwrap();

    data_helper
        .assert_last_data_records_eq(indoc!(
            r#"
            +--------+----+----------------------+----------------------+------+------------+
            | offset | op | system_time          | date                 | city | population |
            +--------+----+----------------------+----------------------+------+------------+
            | 4      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T00:00:00Z | D    | 4000       |
            +--------+----+----------------------+----------------------+------+------------+
            "#
        ))
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2021-01-01T00:00:00+00:00".to_string())
    );

    // Round 4 (duplicate data, commit only updates the source state)
    std::fs::write(
        &src_path,
        indoc!(
            "
            date,city,population
            2020-01-01,D,4000
            "
        ),
    )
    .unwrap();

    harness.ingest(target.clone()).await.unwrap();
    let event = data_helper
        .get_last_block_typed::<odf::metadata::AddData>()
        .await
        .event;

    assert_eq!(event.new_data, None);
    assert_eq!(
        event.new_watermark.map(|dt| dt.to_rfc3339()),
        Some("2021-01-01T00:00:00+00:00".to_string())
    );
    assert!(event.new_source_state.is_some());

    // Round 5 (empty data, commit only updates the source state)
    std::fs::write(&src_path, "").unwrap();

    harness.ingest(target).await.unwrap();
    let event = data_helper
        .get_last_block_typed::<odf::metadata::AddData>()
        .await
        .event;

    assert_eq!(event.new_data, None);
    assert_eq!(
        event.new_watermark.map(|dt| dt.to_rfc3339()),
        Some("2021-01-01T00:00:00+00:00".to_string())
    );
    assert!(event.new_source_state.is_some());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_empty_data() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(false),
                    schema: None,
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .preprocess(odf::metadata::TransformSql {
                    engine: "datafusion".to_string(),
                    version: None,
                    query: Some("select date, city, population from input".to_string()),
                    queries: None,
                    temporal_tables: None,
                })
                .merge(odf::metadata::MergeStrategyLedger {
                    primary_key: vec!["date".to_string(), "city".to_string()],
                })
                .build(),
        )
        .push_event(odf::metadata::SetVocab {
            event_time_column: Some("date".to_string()),
            ..Default::default()
        })
        .build();

    let dataset_alias = dataset_snapshot.name.clone();

    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    std::fs::write(&src_path, "").unwrap();
    harness.ingest(target).await.unwrap();

    // Should only contain source state
    let event = data_helper
        .get_last_block_typed::<odf::metadata::AddData>()
        .await
        .event;
    assert_eq!(event.new_data, None);
    assert_eq!(event.new_watermark, None);
    assert!(event.new_source_state.is_some());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_event_time_as_date() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::date("date"),
                        odf::schema::DataField::string("city"),
                        odf::schema::DataField::i64("population"),
                    ])),
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .merge(odf::metadata::MergeStrategySnapshot {
                    primary_key: vec!["date".to_string(), "city".to_string()],
                    compare_columns: None,
                })
                .build(),
        )
        .push_event(odf::metadata::SetVocab {
            event_time_column: Some("date".to_string()),
            ..Default::default()
        })
        .build();

    let dataset_alias = dataset_snapshot.name.clone();
    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    std::fs::write(
        &src_path,
        indoc!(
            "
            date,city,population
            2020-01-01,A,1000
            2020-01-01,B,2000
            2020-01-01,C,3000
            "
        ),
    )
    .unwrap();

    harness.ingest(target).await.unwrap();

    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT32 date (DATE);
                  REQUIRED BYTE_ARRAY city (STRING);
                  REQUIRED INT64 population;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+------------+------+------------+
                | offset | op | system_time          | date       | city | population |
                +--------+----+----------------------+------------+------+------------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2020-01-01 | A    | 1000       |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2020-01-01 | B    | 2000       |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2020-01-01 | C    | 3000       |
                +--------+----+----------------------+------------+------+------------+
                "#
            ),
        )
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2020-01-01T00:00:00+00:00".to_string())
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_event_time_of_invalid_type() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::string("date"),
                        odf::schema::DataField::string("city"),
                        odf::schema::DataField::i64("population"),
                    ])),
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .build(),
        )
        .push_event(odf::metadata::SetVocab {
            event_time_column: Some("date".to_string()),
            ..Default::default()
        })
        .build();

    let dataset_alias = dataset_snapshot.name.clone();

    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    std::fs::write(
        &src_path,
        indoc!(
            "
            date,city,population
            2020-01-01,A,1000
            2020-01-01,B,2000
            2020-01-01,C,3000
            "
        ),
    )
    .unwrap();

    let res = harness.ingest(target).await;
    assert_matches!(res, Err(PollingIngestError::BadInputSchema(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_bad_column_names_preserve() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.json");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStepNdJson {
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::date("Date (UTC)"),
                        odf::schema::DataField::string("City Name"),
                        odf::schema::DataField::i64("Population"),
                    ])),
                    ..odf::metadata::ReadStepNdJson::default()
                })
                .build(),
        )
        .push_event(odf::metadata::SetVocab {
            event_time_column: Some("Date (UTC)".to_string()),
            ..Default::default()
        })
        .build();

    let dataset_alias = dataset_snapshot.name.clone();
    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    std::fs::write(
        &src_path,
        indoc!(
            r#"
            {"Date (UTC)": "2020-01-01", "City Name": "A", "Population": 1000}
            {"Date (UTC)": "2020-01-01", "City Name": "B", "Population": 2000}
            {"Date (UTC)": "2020-01-01", "City Name": "C", "Population": 3000}
            "#
        ),
    )
    .unwrap();

    harness.ingest(target).await.unwrap();
    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT32 Date (UTC) (DATE);
                  REQUIRED BYTE_ARRAY City Name (STRING);
                  REQUIRED INT64 Population;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+------------+-----------+------------+
                | offset | op | system_time          | Date (UTC) | City Name | Population |
                +--------+----+----------------------+------------+-----------+------------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2020-01-01 | A         | 1000       |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2020-01-01 | B         | 2000       |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2020-01-01 | C         | 3000       |
                +--------+----+----------------------+------------+-----------+------------+
                "#
            ),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_bad_column_names_rename() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.json");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStepNdJson {
                    ..odf::metadata::ReadStepNdJson::default()
                })
                .preprocess(odf::metadata::TransformSql {
                    engine: "datafusion".to_string(),
                    version: None,
                    query: Some(
                        r#"
                    select
                        to_timestamp_millis("Timestamp (UTC)") as event_time,
                        "City Name" as city,
                        "Population" as population
                    from input
                    "#
                        .to_string(),
                    ),
                    queries: None,
                    temporal_tables: None,
                })
                .build(),
        )
        .build();

    let dataset_alias = dataset_snapshot.name.clone();
    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    std::fs::write(
        &src_path,
        indoc!(
            r#"
            {"Timestamp (UTC)": "2020-01-01T12:00:00", "City Name": "A", "Population": 1000}
            {"Timestamp (UTC)": "2020-01-01T12:00:00", "City Name": "B", "Population": 2000}
            {"Timestamp (UTC)": "2020-01-01T12:00:00", "City Name": "C", "Population": 3000}
            "#
        ),
    )
    .unwrap();

    harness.ingest(target).await.unwrap();

    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT64 event_time (TIMESTAMP(MILLIS,true));
                  OPTIONAL BYTE_ARRAY city (STRING);
                  OPTIONAL INT64 population;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+----------------------+------+------------+
                | offset | op | system_time          | event_time           | city | population |
                +--------+----+----------------------+----------------------+------+------------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T12:00:00Z | A    | 1000       |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T12:00:00Z | B    | 2000       |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T12:00:00Z | C    | 3000       |
                +--------+----+----------------------+----------------------+------+------------+
                "#
            ),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// See: https://github.com/apache/datafusion/issues/7460
// See: https://github.com/kamu-data/kamu-cli/issues/899
#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_schema_case_sensitivity() {
    let harness = IngestTestHarness::new();

    let src_path = harness.temp_dir.path().join("data.csv");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: None,
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::timestamp_millis_utc("date"),
                        odf::schema::DataField::string("UPPER"),
                        odf::schema::DataField::i64("lower"),
                    ])),
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .merge(odf::metadata::MergeStrategyLedger {
                    primary_key: vec!["date".to_string()],
                })
                .build(),
        )
        .push_event(odf::metadata::SetVocab {
            event_time_column: Some("date".to_string()),
            ..Default::default()
        })
        .build();

    let dataset_alias = dataset_snapshot.name.clone();
    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    // Round 1
    std::fs::write(
        &src_path,
        indoc!(
            "
            date,UPPER,lower
            2020-01-01,A,1000
            2020-01-02,B,2000
            2020-01-03,C,3000
            "
        ),
    )
    .unwrap();

    harness.ingest(target.clone()).await.unwrap();

    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT64 date (TIMESTAMP(MILLIS,true));
                  REQUIRED BYTE_ARRAY UPPER (STRING);
                  REQUIRED INT64 lower;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+----------------------+-------+-------+
                | offset | op | system_time          | date                 | UPPER | lower |
                +--------+----+----------------------+----------------------+-------+-------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T00:00:00Z | A     | 1000  |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2020-01-02T00:00:00Z | B     | 2000  |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2020-01-03T00:00:00Z | C     | 3000  |
                +--------+----+----------------------+----------------------+-------+-------+
                "#
            ),
        )
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2020-01-03T00:00:00+00:00".to_string())
    );

    // Round 2
    std::fs::write(
        &src_path,
        indoc!(
            "
            date,UPPER,lower
            2020-01-01,A,1000
            2020-01-02,B,2000
            2020-01-03,C,3000
            2020-01-04,D,4000
            "
        ),
    )
    .unwrap();

    harness
        .time_source
        .set(Utc.with_ymd_and_hms(2050, 1, 2, 12, 0, 0).unwrap());

    harness.ingest(target.clone()).await.unwrap();

    data_helper
        .assert_last_data_records_eq(indoc!(
            r#"
            +--------+----+----------------------+----------------------+-------+-------+
            | offset | op | system_time          | date                 | UPPER | lower |
            +--------+----+----------------------+----------------------+-------+-------+
            | 3      | 0  | 2050-01-02T12:00:00Z | 2020-01-04T00:00:00Z | D     | 4000  |
            +--------+----+----------------------+----------------------+-------+-------+
            "#
        ))
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2020-01-04T00:00:00+00:00".to_string())
    );

    // Round 3 (no-op)
    std::fs::write(
        &src_path,
        indoc!(
            "
            date,UPPER,lower
            2020-01-01,A,1000
            2020-01-02,B,2000
            2020-01-03,C,3000
            2020-01-04,D,4000
            "
        ),
    )
    .unwrap();

    harness
        .time_source
        .set(Utc.with_ymd_and_hms(2050, 1, 3, 12, 0, 0).unwrap());

    harness.ingest(target).await.unwrap();
    let event = data_helper
        .get_last_block_typed::<odf::metadata::AddData>()
        .await
        .event;

    assert_eq!(event.new_data, None);
    assert_eq!(
        event.new_watermark.map(|dt| dt.to_rfc3339()),
        Some("2020-01-04T00:00:00+00:00".to_string())
    );
    assert!(event.new_source_state.is_some());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(containerized, engine, ingest, spark)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_preprocess_with_spark() {
    let harness = IngestTestHarness::new();

    let src_path = harness.temp_dir.path().join("data.csv");
    std::fs::write(
        &src_path,
        indoc!(
            "
            city,population
            A,1000
            B,2000
            C,3000
            "
        ),
    )
    .unwrap();

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch_file(&src_path)
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::string("city"),
                        odf::schema::DataField::i64("population"),
                    ])),
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .preprocess(odf::metadata::TransformSql {
                    engine: "spark".to_string(),
                    version: None,
                    query: Some(
                        indoc::indoc!(
                            r#"
                            select
                                city,
                                population * 10 as population
                            from input
                            "#
                        )
                        .to_string(),
                    ),
                    queries: None,
                    temporal_tables: None,
                })
                .build(),
        )
        .build();

    let dataset_alias = dataset_snapshot.name.clone();
    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    harness.ingest(target).await.unwrap();

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT64 event_time (TIMESTAMP(MILLIS,true));
                  OPTIONAL BYTE_ARRAY city (STRING);
                  OPTIONAL INT64 population;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+----------------------+------+------------+
                | offset | op | system_time          | event_time           | city | population |
                +--------+----+----------------------+----------------------+------+------------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | A    | 10000      |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | B    | 20000      |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | C    | 30000      |
                +--------+----+----------------------+----------------------+------+------------+
                "#
            ),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(containerized, engine, ingest, flink)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_preprocess_with_flink() {
    let harness = IngestTestHarness::new();

    let src_path = harness.temp_dir.path().join("data.csv");
    std::fs::write(
        &src_path,
        indoc!(
            "
            city,population
            A,1000
            B,2000
            C,3000
            "
        ),
    )
    .unwrap();

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch_file(&src_path)
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::string("city"),
                        odf::schema::DataField::i64("population"),
                    ])),
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .preprocess(odf::metadata::TransformSql {
                    engine: "flink".to_string(),
                    version: None,
                    query: Some(
                        indoc::indoc!(
                            r#"
                            select
                                city,
                                population * 10 as population
                            from input
                            "#
                        )
                        .to_string(),
                    ),
                    queries: None,
                    temporal_tables: None,
                })
                .build(),
        )
        .build();

    let dataset_alias = dataset_snapshot.name.clone();
    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    harness.ingest(target).await.unwrap();

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT64 event_time (TIMESTAMP(MILLIS,true));
                  REQUIRED BYTE_ARRAY city (STRING);
                  REQUIRED INT64 population;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+----------------------+------+------------+
                | offset | op | system_time          | event_time           | city | population |
                +--------+----+----------------------+----------------------+------+------------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | A    | 10000      |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | B    | 20000      |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2050-01-01T12:00:00Z | C    | 30000      |
                +--------+----+----------------------+----------------------+------+------------+
                "#
            ),
        )
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_deprecated_ddl_schema() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");

    let dataset_snapshot = MetadataFactory::dataset_snapshot()
        .name("foo.bar")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                    url: Url::from_file_path(&src_path).unwrap().as_str().to_owned(),
                    event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                    cache: None,
                    headers: None,
                }))
                .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    ddl_schema: Some(vec![
                        "date TIMESTAMP".to_owned(),
                        "city STRING".to_owned(),
                        "population BIGINT".to_owned(),
                    ]),
                    ..odf::metadata::ReadStepCsv::default()
                }))
                .merge(odf::metadata::MergeStrategyLedger {
                    primary_key: vec!["date".to_string(), "city".to_string()],
                })
                .build(),
        )
        .push_event(odf::metadata::SetVocab {
            event_time_column: Some("date".to_string()),
            ..Default::default()
        })
        .build();

    let dataset_alias = dataset_snapshot.name.clone();

    let stored = harness.create_dataset(dataset_snapshot).await;
    let target = ResolvedDataset::from_stored(&stored, &dataset_alias);

    let data_helper = harness.dataset_data_helper(&dataset_alias).await;

    // Round 1
    std::fs::write(
        &src_path,
        indoc!(
            "
            date,city,population
            2020-01-01,A,1000
            2020-01-01,B,2000
            2020-01-01,C,3000
            "
        ),
    )
    .unwrap();

    harness.ingest(target.clone()).await.unwrap();
    data_helper
        .assert_last_data_eq(
            indoc!(
                r#"
                message arrow_schema {
                  REQUIRED INT64 offset;
                  REQUIRED INT32 op;
                  REQUIRED INT64 system_time (TIMESTAMP(MILLIS,true));
                  REQUIRED INT64 date (TIMESTAMP(MILLIS,true));
                  OPTIONAL BYTE_ARRAY city (STRING);
                  OPTIONAL INT64 population;
                }
                "#
            ),
            indoc!(
                r#"
                +--------+----+----------------------+----------------------+------+------------+
                | offset | op | system_time          | date                 | city | population |
                +--------+----+----------------------+----------------------+------+------------+
                | 0      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T00:00:00Z | A    | 1000       |
                | 1      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T00:00:00Z | B    | 2000       |
                | 2      | 0  | 2050-01-01T12:00:00Z | 2020-01-01T00:00:00Z | C    | 3000       |
                +--------+----+----------------------+----------------------+------+------------+
                "#
            ),
        )
        .await;

    assert_eq!(
        data_helper
            .get_last_data_block()
            .await
            .event
            .new_watermark
            .map(|dt| dt.to_rfc3339()),
        Some("2020-01-01T00:00:00+00:00".to_string())
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_reports_increment_and_removes_its_directory() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");
    let target = harness.create_csv_polling_dataset(&src_path).await;
    std::fs::write(&src_path, "city,population\nA,1000\nB,2000\nC,3000\n").unwrap();

    let res = harness.ingest(target).await.unwrap();

    assert_matches!(
        res,
        PollingIngestResult::Updated {
            increment: odf::dataset::MetadataChainIncrementInterval {
                num_blocks: 2,
                num_records: 3,
                ..
            },
            new_source_state: Some(odf::metadata::SourceState { kind, .. }),
            has_more: false,
            ..
        } if kind == odf::metadata::SourceState::KIND_LAST_MODIFIED
    );
    assert_eq!(harness.ingest_dirs_left(), Vec::<String>::new());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_failure_keeps_its_directory() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");
    let target = harness.create_csv_polling_dataset(&src_path).await;
    std::fs::write(&src_path, "city,population\nA,not-a-number\n").unwrap();

    let res = harness.ingest(target).await;

    assert_matches!(res, Err(e) if !e.is_recoverable());
    assert_eq!(harness.ingest_dirs_left().len(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_wrong_typed_json_value_is_execution_error() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.json");
    let target = harness.create_ndjson_polling_dataset(&src_path).await;
    std::fs::write(&src_path, r#"{"city": "A", "population": "not-a-number"}"#).unwrap();

    let res = harness.ingest(target).await;

    assert_matches!(res, Err(PollingIngestError::ExecutionError(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_failed_cast_in_preprocess_is_execution_error() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");
    std::fs::write(&src_path, "city,population\nA,1000\n").unwrap();
    let target = harness
        .create_csv_url_polling_dataset(
            Url::from_file_path(&src_path).unwrap(),
            Some(odf::metadata::TransformSql {
                engine: "datafusion".to_string(),
                version: None,
                query: Some(
                    "select city, cast(city as bigint) as population from input".to_string(),
                ),
                queries: None,
                temporal_tables: None,
            }),
        )
        .await;

    let res = harness.ingest(target).await;

    assert_matches!(res, Err(PollingIngestError::ExecutionError(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_fixed_zero_copy_source_is_ingested_once() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");
    let target = harness.create_csv_polling_dataset(&src_path).await;

    std::fs::write(&src_path, "city,population\nA,not-a-number\n").unwrap();
    assert_matches!(harness.ingest(target.clone()).await, Err(_));
    assert_eq!(harness.savepoints_left(), 0);

    std::fs::write(&src_path, "city,population\nA,1000\n").unwrap();
    let first = harness.ingest(target.clone()).await.unwrap();
    let second = harness.ingest(target).await.unwrap();

    assert_matches!(
        first,
        PollingIngestResult::Updated {
            increment: odf::dataset::MetadataChainIncrementInterval { num_records: 1, .. },
            ..
        }
    );
    assert_matches!(second, PollingIngestResult::UpToDate { .. });
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_resumes_from_savepoint_without_downloading() {
    let harness = IngestTestHarness::new();
    let url = harness
        .serve_file("data.csv", "city,population\nA,not-a-number\n")
        .await;
    let target = harness.create_csv_url_polling_dataset(url, None).await;

    assert_matches!(
        harness.ingest(target.clone()).await,
        Err(PollingIngestError::ExecutionError(_))
    );
    assert_eq!(harness.savepoints_left(), 1);

    // A re-download would fail with `NotFound`, so `ExecutionError` shows the savepoint was resumed
    harness.remove_served_file("data.csv");
    let res = harness.ingest(target).await;

    assert_matches!(res, Err(PollingIngestError::ExecutionError(_)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_savepoints_are_not_shared_between_datasets() {
    let harness = IngestTestHarness::new();
    let url = harness
        .serve_file("data.csv", "city,population\nA,not-a-number\n")
        .await;
    let fetch_step = odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
        url: url.to_string(),
        event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
        cache: None,
        headers: None,
    });
    let foo = harness
        .create_named_csv_dataset_fetching("foo", fetch_step.clone(), None)
        .await;
    let bar = harness
        .create_named_csv_dataset_fetching("bar", fetch_step, None)
        .await;

    assert_matches!(
        harness.ingest(foo).await,
        Err(PollingIngestError::ExecutionError(_))
    );
    assert_eq!(harness.savepoints_left(), 1);

    // The same fetch step of another dataset fetches for itself
    harness.write_served_file("data.csv", "city,population\nA,1000\n");
    let res = harness.ingest(bar).await.unwrap();

    assert_matches!(
        res,
        PollingIngestResult::Updated {
            increment: odf::dataset::MetadataChainIncrementInterval { num_records: 1, .. },
            ..
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_unusable_savepoint_downloads_again() {
    /// Case name and the step that makes the savepoint unusable
    type Corruption = (&'static str, fn(&IngestTestHarness));
    let corruptions: [Corruption; 2] = [
        (
            "data files removed",
            IngestTestHarness::remove_downloaded_files,
        ),
        (
            "savepoint truncated",
            IngestTestHarness::truncate_savepoints,
        ),
    ];

    for (corruption, corrupt) in corruptions {
        let harness = IngestTestHarness::new();
        let url = harness
            .serve_file("data.csv", "city,population\nA,not-a-number\n")
            .await;
        let target = harness.create_csv_url_polling_dataset(url, None).await;

        assert_matches!(harness.ingest(target.clone()).await, Err(_));
        assert_eq!(harness.savepoints_left(), 1);

        corrupt(&harness);
        harness.write_served_file("data.csv", "city,population\nA,1000\n");
        let res = harness.ingest(target).await.unwrap();

        assert_matches!(
            res,
            PollingIngestResult::Updated {
                increment: odf::dataset::MetadataChainIncrementInterval { num_records: 1, .. },
                ..
            },
            "{corruption}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_failed_staging_removes_prepared_data() {
    let harness = IngestTestHarness::new();
    let url = harness
        .serve_gzipped_file("data.csv.gz", "city,population\nA,not-a-number\n")
        .await;
    let target = harness.create_gzipped_csv_url_polling_dataset(url).await;

    assert_matches!(
        harness.ingest(target).await,
        Err(PollingIngestError::ExecutionError(_))
    );
    assert_eq!(harness.prepared_files(), Vec::<String>::new());
    assert_eq!(harness.downloaded_files().len(), 1);
    assert_eq!(harness.savepoints_left(), 1);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_failed_download_leaves_no_files() {
    let harness = IngestTestHarness::new();
    let url = harness
        .serve_file("data.csv", "city,population\nA,1000\n")
        .await;
    let target = harness.create_csv_url_polling_dataset(url, None).await;
    harness.remove_served_file("data.csv");

    let res = harness.ingest(target).await;

    assert_matches!(res, Err(PollingIngestError::NotFound { .. }));
    assert_eq!(harness.savepoints_left(), 0);
    assert_eq!(harness.downloaded_files(), Vec::<String>::new());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_aborted_download_leaves_no_files() {
    let harness = IngestTestHarness::new();
    let url = harness.serve_endless_download().await;
    let target = harness.create_csv_url_polling_dataset(url, None).await;

    tokio::select! {
        res = harness.ingest(target) => panic!("The download ended: {res:?}"),
        () = harness.wait_download_started() => {}
    }

    assert_eq!(harness.savepoints_left(), 0);
    assert_eq!(harness.downloaded_files(), Vec::<String>::new());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_preprocess_with_unsupported_engine_fails_unrecoverably() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");
    std::fs::write(&src_path, "city,population\nA,1000\n").unwrap();
    let target = harness
        .create_csv_url_polling_dataset(
            Url::from_file_path(&src_path).unwrap(),
            Some(odf::metadata::TransformSql {
                engine: "no-such-engine".to_string(),
                version: None,
                query: Some("select * from input".to_string()),
                queries: None,
                temporal_tables: None,
            }),
        )
        .await;

    let res = harness.ingest(target).await;

    assert_matches!(
        res,
        Err(ref e @ PollingIngestError::EngineProvisioningError(
            EngineProvisioningError::UnsupportedEngine(_)
        )) if !e.is_recoverable()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_source_without_state_is_skipped_unless_fetching_uncacheable() {
    let harness = IngestTestHarness::new();
    let src_path = harness.temp_dir.path().join("data.csv");
    let target = harness.create_csv_polling_dataset(&src_path).await;
    std::fs::write(&src_path, "city,population\nA,1000\n").unwrap();
    harness.ingest(target.clone()).await.unwrap();

    // Like `kamu set-watermark`, this records no source state
    harness
        .set_watermark(&target, Utc.with_ymd_and_hms(2050, 1, 1, 13, 0, 0).unwrap())
        .await;

    let skipped = harness.ingest(target.clone()).await.unwrap();
    let fetched = harness
        .ingest_with(
            target,
            PollingIngestOptions {
                fetch_uncacheable: true,
                ..PollingIngestOptions::default()
            },
        )
        .await
        .unwrap();

    assert_matches!(skipped, PollingIngestResult::UpToDate { uncacheable: true });
    assert_matches!(
        fetched,
        PollingIngestResult::Updated {
            uncacheable: true,
            increment: odf::dataset::MetadataChainIncrementInterval { num_records: 1, .. },
            ..
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(containerized, engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_source_stops_at_the_requested_slice_size() {
    let harness = IngestTestHarness::new();
    let target = harness
        .create_container_polling_dataset(
            "echo city,population; seq $ODF_BATCH_SIZE | sed 's/$/,1000/'",
        )
        .await;

    let result = harness.ingest_slice(target, 3).await.unwrap();

    assert_matches!(
        result,
        PollingIngestResult::Updated {
            increment: odf::dataset::MetadataChainIncrementInterval { num_records: 3, .. },
            ..
        }
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(containerized, engine, ingest, datafusion)]
#[test_log::test(tokio::test)]
async fn test_ingest_polling_smaller_slice_does_not_resume_a_larger_one() {
    let harness = IngestTestHarness::new();
    // Only a slice of one record can be read
    let target = harness
        .create_container_polling_dataset(
            "echo city,population; if [ $ODF_BATCH_SIZE = 1 ]; then echo A,1000; else echo \
             A,not-a-number; fi",
        )
        .await;

    for _ in 0..2 {
        assert_matches!(
            harness.ingest_slice(target.clone(), 3).await,
            Err(PollingIngestError::ExecutionError(_))
        );
        // The second run resumes from the savepoint of the first
        assert_eq!(harness.downloaded_files().len(), 1);
    }

    assert_matches!(
        harness.ingest_slice(target, 1).await,
        Ok(PollingIngestResult::Updated { .. })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct IngestTestHarness {
    temp_dir: TempDir,
    dataset_registry: Arc<dyn DatasetRegistry>,
    dataset_storage_unit_writer: Arc<dyn odf::DatasetStorageUnitWriter>,
    ingest_svc: Arc<dyn PollingIngestService>,
    did_generator: Arc<dyn DidGenerator>,
    time_source: Arc<SystemTimeSourceStub>,
    ctx: SessionContext,
}

impl IngestTestHarness {
    fn new() -> Self {
        let temp_dir = tempfile::tempdir().unwrap();
        let run_info_dir = temp_dir.path().join("run");
        let cache_dir = temp_dir.path().join("cache");
        let datasets_dir = temp_dir.path().join("datasets");
        std::fs::create_dir(&run_info_dir).unwrap();
        std::fs::create_dir(&cache_dir).unwrap();
        std::fs::create_dir(&datasets_dir).unwrap();

        let mut b = dill::CatalogBuilder::new();

        b.add::<DidGeneratorDefault>()
            .add_value(RunInfoDir::new(run_info_dir))
            .add_value(CacheDir::new(cache_dir))
            .add_value(ContainerRuntimeConfig::default())
            .add::<ContainerRuntime>()
            .add::<ObjectStoreRegistryImpl>()
            .add::<ObjectStoreBuilderLocalFs>();
        CurrentAccountSubject::new_test().register(&mut b);
        b.add_value(TenancyConfig::SingleTenant)
            .add_builder(odf::dataset::DatasetStorageUnitLocalFs::builder(
                datasets_dir,
            ))
            .add::<odf::dataset::DatasetLfsBuilderDefault>()
            .add::<DatasetRegistrySoloUnitBridge>()
            .add_value(EngineProvisionerLocalConfig::default())
            .add::<EngineProvisionerLocal>()
            .add_value(SystemTimeSourceStub::new_set(
                Utc.with_ymd_and_hms(2050, 1, 1, 12, 0, 0).unwrap(),
            ))
            .bind::<dyn SystemTimeSource, SystemTimeSourceStub>()
            .add::<DataFormatRegistryImpl>()
            .add::<FetchService>()
            .add_value(EngineConfigDatafusionEmbeddedIngest::default())
            .add::<PollingIngestServiceImpl>()
            .add::<DatasetKeyValueServiceSysEnv>();

        database_common::NoOpDatabasePlugin::init_database_components(&mut b);
        let catalog = b.build();

        Self {
            temp_dir,
            dataset_registry: catalog.get_one().unwrap(),
            dataset_storage_unit_writer: catalog.get_one().unwrap(),
            ingest_svc: catalog.get_one().unwrap(),
            did_generator: catalog.get_one().unwrap(),
            time_source: catalog.get_one().unwrap(),
            ctx: SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1)),
        }
    }

    async fn create_dataset(
        &self,
        dataset_snapshot: odf::DatasetSnapshot,
    ) -> odf::dataset::StoreDatasetResult {
        create_test_dataset_from_snapshot(
            self.dataset_registry.as_ref(),
            self.dataset_storage_unit_writer.as_ref(),
            dataset_snapshot,
            self.did_generator.generate_dataset_id().0,
            self.time_source.now(),
        )
        .await
        .unwrap()
    }

    /// A root dataset polling a CSV file with `city` and `population`
    async fn create_csv_polling_dataset(&self, src_path: &std::path::Path) -> ResolvedDataset {
        self.create_csv_url_polling_dataset(Url::from_file_path(src_path).unwrap(), None)
            .await
    }

    /// A root dataset polling a CSV file with `city` and `population` from
    /// `url`, with an optional preprocess step
    async fn create_csv_url_polling_dataset(
        &self,
        url: Url,
        preprocess: Option<odf::metadata::TransformSql>,
    ) -> ResolvedDataset {
        self.create_csv_dataset_fetching(
            odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                url: url.to_string(),
                event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                cache: None,
                headers: None,
            }),
            preprocess,
        )
        .await
    }

    /// A root dataset polling a container, whose shell `script` prints CSV with
    /// `city` and `population`
    async fn create_container_polling_dataset(&self, script: &str) -> ResolvedDataset {
        self.create_csv_dataset_fetching(
            odf::metadata::FetchStep::Container(odf::metadata::FetchStepContainer {
                image: docker_images::BUSYBOX.to_owned(),
                command: Some(vec!["sh".to_owned()]),
                args: Some(vec!["-c".to_owned(), script.to_owned()]),
                env: None,
            }),
            None,
        )
        .await
    }

    /// A root dataset polling an NDJSON file with `city` and `population`
    async fn create_ndjson_polling_dataset(&self, src_path: &std::path::Path) -> ResolvedDataset {
        let dataset_snapshot = MetadataFactory::dataset_snapshot()
            .name("foo")
            .kind(odf::DatasetKind::Root)
            .push_event(
                MetadataFactory::set_polling_source()
                    .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                        url: Url::from_file_path(src_path).unwrap().to_string(),
                        event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                        cache: None,
                        headers: None,
                    }))
                    .read(odf::metadata::ReadStepNdJson {
                        schema: Some(odf::schema::DataSchema::new(vec![
                            odf::schema::DataField::string("city"),
                            odf::schema::DataField::i64("population"),
                        ])),
                        ..odf::metadata::ReadStepNdJson::default()
                    })
                    .build(),
            )
            .build();

        let dataset_alias = dataset_snapshot.name.clone();
        let stored = self.create_dataset(dataset_snapshot).await;
        ResolvedDataset::from_stored(&stored, &dataset_alias)
    }

    async fn create_csv_dataset_fetching(
        &self,
        fetch_step: odf::metadata::FetchStep,
        preprocess: Option<odf::metadata::TransformSql>,
    ) -> ResolvedDataset {
        self.create_named_csv_dataset_fetching("foo", fetch_step, preprocess)
            .await
    }

    async fn create_named_csv_dataset_fetching(
        &self,
        name: &str,
        fetch_step: odf::metadata::FetchStep,
        preprocess: Option<odf::metadata::TransformSql>,
    ) -> ResolvedDataset {
        let mut source = MetadataFactory::set_polling_source()
            .fetch(fetch_step)
            .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                header: Some(true),
                schema: Some(odf::schema::DataSchema::new(vec![
                    odf::schema::DataField::string("city"),
                    odf::schema::DataField::i64("population"),
                ])),
                ..odf::metadata::ReadStepCsv::default()
            }));
        if let Some(preprocess) = preprocess {
            source = source.preprocess(preprocess);
        }

        let dataset_snapshot = MetadataFactory::dataset_snapshot()
            .name(name)
            .kind(odf::DatasetKind::Root)
            .push_event(source.build())
            .build();

        let dataset_alias = dataset_snapshot.name.clone();
        let stored = self.create_dataset(dataset_snapshot).await;
        ResolvedDataset::from_stored(&stored, &dataset_alias)
    }

    /// Serves `name` with `contents` over HTTP and returns its URL
    async fn serve_file(&self, name: &str, contents: impl AsRef<[u8]>) -> Url {
        let server_dir = self.temp_dir.path().join("srv");
        std::fs::create_dir_all(&server_dir).unwrap();
        self.write_served_file(name, contents);

        let server = HttpFileServer::new(&server_dir).await;
        let url = Url::parse(&format!("http://{}/{name}", server.local_addr())).unwrap();
        tokio::spawn(server.run());
        url
    }

    /// Serves a file whose download starts and never ends, and returns its URL
    async fn serve_endless_download(&self) -> Url {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        tokio::spawn(async move {
            let (mut connection, _) = listener.accept().await.unwrap();
            connection
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\ncity,population\n")
                .await
                .unwrap();
            pending::<()>().await;
        });
        url
    }

    async fn wait_download_started(&self) {
        while self.downloaded_files().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn write_served_file(&self, name: &str, contents: impl AsRef<[u8]>) {
        std::fs::write(self.temp_dir.path().join("srv").join(name), contents).unwrap();
    }

    /// Serves `contents` gzipped as `name` over HTTP and returns its URL
    async fn serve_gzipped_file(&self, name: &str, contents: &str) -> Url {
        use std::io::Write;

        let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
        gzip.write_all(contents.as_bytes()).unwrap();
        self.serve_file(name, gzip.finish().unwrap()).await
    }

    /// A root dataset polling a gzipped CSV file with `city` and `population`
    /// from `url`
    async fn create_gzipped_csv_url_polling_dataset(&self, url: Url) -> ResolvedDataset {
        let mut source = MetadataFactory::set_polling_source()
            .fetch(odf::metadata::FetchStep::Url(odf::metadata::FetchStepUrl {
                url: url.to_string(),
                event_time: Some(odf::metadata::EventTimeSourceFromSystemTime {}.into()),
                cache: None,
                headers: None,
            }))
            .read(odf::metadata::ReadStep::Csv(odf::metadata::ReadStepCsv {
                header: Some(true),
                schema: Some(odf::schema::DataSchema::new(vec![
                    odf::schema::DataField::string("city"),
                    odf::schema::DataField::i64("population"),
                ])),
                ..odf::metadata::ReadStepCsv::default()
            }))
            .build();
        source.prepare = Some(vec![odf::metadata::PrepStep::Decompress(
            odf::metadata::PrepStepDecompress {
                format: odf::metadata::CompressionFormat::Gzip,
                sub_path: None,
            },
        )]);

        let dataset_snapshot = MetadataFactory::dataset_snapshot()
            .name("foo")
            .kind(odf::DatasetKind::Root)
            .push_event(source)
            .build();

        let dataset_alias = dataset_snapshot.name.clone();
        let stored = self.create_dataset(dataset_snapshot).await;
        ResolvedDataset::from_stored(&stored, &dataset_alias)
    }

    /// Data the prepare steps wrote into the cache
    fn prepared_files(&self) -> Vec<String> {
        self.cache_entries()
            .iter()
            .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("prepare-"))
            .collect()
    }

    fn remove_served_file(&self, name: &str) {
        std::fs::remove_file(self.temp_dir.path().join("srv").join(name)).unwrap();
    }

    fn cache_entries(&self) -> Vec<std::path::PathBuf> {
        std::fs::read_dir(self.temp_dir.path().join("cache"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect()
    }

    /// Downloaded data files in the cache, savepoints aside
    fn downloaded_files(&self) -> Vec<String> {
        self.cache_entries()
            .iter()
            .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("fetch-") && !name.starts_with("fetch-savepoint-"))
            .collect()
    }

    fn remove_downloaded_files(&self) {
        for name in self.downloaded_files() {
            std::fs::remove_file(self.temp_dir.path().join("cache").join(name)).unwrap();
        }
    }

    fn savepoint_paths(&self) -> Vec<std::path::PathBuf> {
        self.cache_entries()
            .into_iter()
            .filter(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("fetch-savepoint-")
            })
            .collect()
    }

    fn savepoints_left(&self) -> usize {
        self.savepoint_paths().len()
    }

    /// Cuts every savepoint short, as a write interrupted by a crash would
    fn truncate_savepoints(&self) {
        for path in self.savepoint_paths() {
            std::fs::write(
                path,
                "kind: FetchSavepoint\nversion: 1\ncontent:\n  createdAt: 20",
            )
            .unwrap();
        }
    }

    /// Ingest operation directories left in the run directory
    fn ingest_dirs_left(&self) -> Vec<String> {
        std::fs::read_dir(self.temp_dir.path().join("run"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("ingest-"))
            .collect()
    }

    async fn ingest(
        &self,
        target: ResolvedDataset,
    ) -> Result<PollingIngestResult, PollingIngestError> {
        self.ingest_with(target, PollingIngestOptions::default())
            .await
    }

    async fn ingest_slice(
        &self,
        target: ResolvedDataset,
        target_records_per_slice: u64,
    ) -> Result<PollingIngestResult, PollingIngestError> {
        self.ingest_with(
            target,
            PollingIngestOptions {
                target_records_per_slice: Some(target_records_per_slice),
                ..PollingIngestOptions::default()
            },
        )
        .await
    }

    async fn ingest_with(
        &self,
        target: ResolvedDataset,
        options: PollingIngestOptions,
    ) -> Result<PollingIngestResult, PollingIngestError> {
        let metadata_state =
            DataWriterMetadataState::build(target.clone(), &odf::BlockRef::Head, None, None)
                .await
                .unwrap();

        let ingest_res = self
            .ingest_svc
            .ingest(
                target.clone(),
                PollingIngestPlan::new(target.get_handle(), Box::new(metadata_state)).unwrap(),
                options,
                &IngestEnvVars::default(),
                &get_random_name(None, 10),
                None,
            )
            .await;

        if let Ok(PollingIngestResult::Updated {
            old_head, new_head, ..
        }) = &ingest_res
        {
            target
                .as_metadata_chain()
                .set_ref(
                    &odf::BlockRef::Head,
                    Some(old_head),
                    new_head,
                    odf::dataset::SetRefOpts {
                        validate_block_present: true,
                    },
                )
                .await
                .int_err()?;
        }

        ingest_res
    }

    /// Commits a block that only advances the watermark and records no source
    /// state, as `kamu set-watermark` does
    async fn set_watermark(&self, target: &ResolvedDataset, watermark: DateTime<Utc>) {
        let metadata_state =
            DataWriterMetadataState::build(target.clone(), &odf::BlockRef::Head, None, None)
                .await
                .unwrap();
        let mut writer = DataWriterDataFusion::from_metadata_state(
            self.ctx.clone(),
            target.clone(),
            metadata_state,
        );

        let res = writer
            .write_watermark(
                watermark,
                WriteWatermarkOpts {
                    system_time: self.time_source.now(),
                    new_source_state: None,
                },
            )
            .await
            .unwrap();

        target
            .as_metadata_chain()
            .set_ref(
                &odf::BlockRef::Head,
                Some(&res.old_head),
                &res.new_head,
                odf::dataset::SetRefOpts {
                    validate_block_present: true,
                },
            )
            .await
            .unwrap();
    }

    async fn dataset_data_helper(&self, dataset_alias: &odf::DatasetAlias) -> DatasetDataHelper {
        let resolved_dataset = self
            .dataset_registry
            .get_dataset_by_ref(&dataset_alias.as_local_ref())
            .await
            .unwrap();

        DatasetDataHelper::new_with_context((*resolved_dataset).clone(), self.ctx.clone())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

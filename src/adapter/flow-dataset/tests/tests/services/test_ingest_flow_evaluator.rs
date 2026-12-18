// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu::PollingIngestPlannerImpl;
use kamu::testing::{BaseRepoHarness, BaseUseCaseHarness, BaseUseCaseHarnessOptions};
use kamu_adapter_flow_dataset::{IngestFlowEvaluator, IngestFlowEvaluatorImpl};
use odf::metadata::testing::MetadataFactory;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_source_is_uncacheable_once_it_gave_data_without_a_state() {
    let url = MetadataFactory::set_polling_source().build();
    let mqtt = MetadataFactory::set_polling_source()
        .fetch(odf::metadata::FetchStepMqtt {
            host: "localhost".to_string(),
            port: 1883,
            username: None,
            password: None,
            topics: Vec::new(),
        })
        .build();
    let without_state = MetadataFactory::add_data().some_new_data().build();
    let with_state = MetadataFactory::add_data()
        .some_new_data()
        .some_new_source_state()
        .build();

    for (source, maybe_ingested, expected) in [
        (&url, None, false),
        (&url, Some(&with_state), false),
        (&url, Some(&without_state), true),
        (&mqtt, Some(&without_state), false),
    ] {
        let harness = IngestFlowEvaluatorHarness::new();
        let dataset_id = harness.create_dataset(source, maybe_ingested).await;

        assert_eq!(
            harness.is_source_uncacheable(&dataset_id).await,
            expected,
            "{source:?}, {maybe_ingested:?}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_missing_source_is_not_uncacheable() {
    let harness = IngestFlowEvaluatorHarness::new();
    let without_source = harness
        .create_root_dataset_without_source(&BaseRepoHarness::alias("foo"))
        .await
        .dataset_handle
        .id;
    let deleted = odf::DatasetID::new_seeded_ed25519(b"deleted");

    for dataset_id in [without_source, deleted] {
        assert!(!harness.is_source_uncacheable(&dataset_id).await);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseUseCaseHarness, base_use_case_harness)]
struct IngestFlowEvaluatorHarness {
    base_use_case_harness: BaseUseCaseHarness,
    evaluator: Arc<dyn IngestFlowEvaluator>,
}

impl IngestFlowEvaluatorHarness {
    fn new() -> Self {
        let base_use_case_harness = BaseUseCaseHarness::new(BaseUseCaseHarnessOptions::new());

        let mut b = dill::CatalogBuilder::new_chained(base_use_case_harness.catalog());
        b.add::<IngestFlowEvaluatorImpl>()
            .add::<PollingIngestPlannerImpl>();

        Self {
            base_use_case_harness,
            evaluator: b.build().get_one().unwrap(),
        }
    }

    /// A root dataset with `source`, which ingested `maybe_ingested`
    async fn create_dataset(
        &self,
        source: &odf::metadata::SetPollingSource,
        maybe_ingested: Option<&odf::metadata::AddData>,
    ) -> odf::DatasetID {
        let created = self
            .create_root_dataset_with_events(
                &BaseRepoHarness::alias("foo"),
                vec![
                    source.clone().into(),
                    MetadataFactory::set_data_schema().build().into(),
                ],
            )
            .await;
        if let Some(add_data) = maybe_ingested {
            self.append_event(&created, add_data.clone().into()).await;
        }
        created.dataset_handle.id
    }

    async fn is_source_uncacheable(&self, dataset_id: &odf::DatasetID) -> bool {
        self.evaluator
            .is_source_uncacheable(dataset_id)
            .await
            .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

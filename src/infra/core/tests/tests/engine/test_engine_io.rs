// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::path::Path;
use std::sync::Arc;

use container_runtime::ContainerRuntime;
use indoc::indoc;
use kamu::domain::*;
use kamu::*;
use kamu_accounts::{AccountService, CurrentAccountSubject, Principal};
use kamu_accounts_inmem::InMemoryAccountRepository;
use kamu_accounts_services::AccountServiceImpl;
use kamu_datasets::{AlwaysHappyDatasetPermissionChecker, DatasetRegistryExt, ResolvedDataset};
use kamu_datasets_services::DatasetKeyValueServiceSysEnv;
use odf::dataset::testing::create_test_dataset_from_snapshot;
use odf::metadata::testing::MetadataFactory;
use random_strings::get_random_name;
use test_utils::LocalS3Server;
use time_source::{SystemTimeSource, SystemTimeSourceDefault};

use crate::TransformTestHelper;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn test_engine_io_common<
    TDatasetStorageUnit: odf::DatasetStorageUnit + odf::DatasetStorageUnitWriter + 'static,
>(
    object_stores: Vec<Arc<dyn ObjectStoreBuilder>>,
    storage_unit: Arc<TDatasetStorageUnit>,
    did_generator: Arc<dyn DidGenerator>,
    run_info_dir: &Path,
    cache_dir: &Path,
    transform: odf::metadata::Transform,
) {
    let run_info_dir = Arc::new(RunInfoDir::new(run_info_dir.to_path_buf()));
    let cache_dir = Arc::new(CacheDir::new(cache_dir.to_path_buf()));

    let account_service = dill::CatalogBuilder::new()
        .add::<AccountServiceImpl>()
        .add::<InMemoryAccountRepository>()
        .build()
        .get_one::<dyn AccountService>()
        .unwrap();

    let dataset_registry = DatasetRegistrySoloUnitBridge::new(
        storage_unit.clone(),
        Arc::new(Principal::new_test()),
        account_service.clone(),
        Arc::new(TenancyConfig::SingleTenant),
    );

    let engine_provisioner = Arc::new(EngineProvisionerLocal::new(
        EngineProvisionerLocalConfig::default(),
        Arc::new(ContainerRuntime::default()),
        run_info_dir.clone(),
    ));

    let object_store_registry = Arc::new(ObjectStoreRegistryImpl::new(object_stores));
    let time_source = Arc::new(SystemTimeSourceDefault);
    let dataset_env_var_sys_env = Arc::new(DatasetKeyValueServiceSysEnv::new());

    let ingest_svc = PollingIngestServiceImpl::new(
        Arc::new(FetchService::new(
            Arc::new(ContainerRuntime::default()),
            None,
            None,
            None,
            None,
            dataset_env_var_sys_env,
            run_info_dir.clone(),
        )),
        engine_provisioner.clone(),
        object_store_registry.clone(),
        Arc::new(DataFormatRegistryImpl::new()),
        Arc::new(EngineConfigDatafusionEmbeddedIngest::default()),
        run_info_dir.clone(),
        cache_dir,
        time_source.clone(),
    );

    let transform_helper = TransformTestHelper::build(
        Arc::new(DatasetRegistrySoloUnitBridge::new(
            storage_unit.clone(),
            Arc::new(Principal::new_test()),
            account_service,
            Arc::new(TenancyConfig::SingleTenant),
        )),
        time_source.clone(),
        engine_provisioner.clone(),
    );

    ///////////////////////////////////////////////////////////////////////////
    // Root setup
    ///////////////////////////////////////////////////////////////////////////

    let src_path = run_info_dir.join("data.csv");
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

    let root_snapshot = MetadataFactory::dataset_snapshot()
        .name("root")
        .kind(odf::DatasetKind::Root)
        .push_event(
            MetadataFactory::set_polling_source()
                .fetch_file(&src_path)
                .read(odf::metadata::ReadStepCsv {
                    header: Some(true),
                    schema: Some(odf::schema::DataSchema::new(vec![
                        odf::schema::DataField::string("city"),
                        odf::schema::DataField::i32("population"),
                    ])),
                    ..odf::metadata::ReadStepCsv::default()
                })
                .merge(odf::metadata::MergeStrategySnapshot {
                    primary_key: vec!["city".to_string()],
                    compare_columns: None,
                })
                .build(),
        )
        .build();

    let root_alias = root_snapshot.name.clone();

    let root_stored = create_test_dataset_from_snapshot(
        &dataset_registry,
        storage_unit.as_ref(),
        root_snapshot,
        did_generator.generate_dataset_id().0,
        time_source.now(),
    )
    .await
    .unwrap();

    let root_target = dataset_registry
        .get_dataset_by_id(&root_stored.did)
        .await
        .unwrap();

    let root_metadata_state =
        DataWriterMetadataState::build(root_target.clone(), &odf::BlockRef::Head, None, None)
            .await
            .unwrap();

    ingest(
        &ingest_svc,
        root_target.clone(),
        Box::new(root_metadata_state),
    )
    .await;

    ///////////////////////////////////////////////////////////////////////////
    // Derivative setup
    ///////////////////////////////////////////////////////////////////////////

    let deriv_snapshot = MetadataFactory::dataset_snapshot()
        .name("deriv")
        .kind(odf::DatasetKind::Derivative)
        .push_event(
            MetadataFactory::set_transform()
                .inputs_from_refs([&root_alias.dataset_name])
                .transform(transform)
                .build(),
        )
        .build();

    let deriv_stored = create_test_dataset_from_snapshot(
        &dataset_registry,
        storage_unit.as_ref(),
        deriv_snapshot,
        did_generator.generate_dataset_id().0,
        time_source.now(),
    )
    .await
    .unwrap();

    let deriv_target = dataset_registry
        .get_dataset_by_id(&deriv_stored.did)
        .await
        .unwrap();

    let block_hash = match transform_helper
        .transform_dataset(deriv_target.clone())
        .await
    {
        TransformResult::Updated { new_head, .. } => new_head,
        v @ TransformResult::UpToDate => panic!("Unexpected result: {v:?}"),
    };

    use odf::metadata::IntoDataStreamBlock;
    let block = deriv_stored
        .dataset
        .as_metadata_chain()
        .get_block(&block_hash)
        .await
        .unwrap()
        .into_data_stream_block()
        .unwrap();

    assert_eq!(
        block.event.new_data.unwrap().offset_interval,
        odf::metadata::OffsetInterval { start: 0, end: 2 }
    );

    ///////////////////////////////////////////////////////////////////////////
    // Round 2
    ///////////////////////////////////////////////////////////////////////////

    std::fs::write(
        &src_path,
        indoc!(
            "
            city,population
            A,1000
            B,2000
            C,3000
            D,4000
            E,5000
            "
        ),
    )
    .unwrap();

    let root_metadata_state =
        DataWriterMetadataState::build(root_target.clone(), &odf::BlockRef::Head, None, None)
            .await
            .unwrap();

    ingest(
        &ingest_svc,
        root_target.clone(),
        Box::new(root_metadata_state),
    )
    .await;

    let block_hash = match transform_helper
        .transform_dataset(deriv_target.clone())
        .await
    {
        TransformResult::Updated { new_head, .. } => new_head,
        v @ TransformResult::UpToDate => panic!("Unexpected result: {v:?}"),
    };

    let block = deriv_stored
        .dataset
        .as_metadata_chain()
        .get_block(&block_hash)
        .await
        .unwrap()
        .into_data_stream_block()
        .unwrap();

    assert_eq!(
        block.event.new_data.unwrap().offset_interval,
        odf::metadata::OffsetInterval { start: 3, end: 4 }
    );

    ///////////////////////////////////////////////////////////////////////////
    // Verify
    ///////////////////////////////////////////////////////////////////////////

    let verify_result = transform_helper.verify_transform(deriv_target).await;
    assert_matches!(verify_result, Ok(()));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(containerized, engine, transform, datafusion)]
#[test_log::test(tokio::test)]
async fn test_engine_io_local_file_mount() {
    let tempdir = tempfile::tempdir().unwrap();
    let run_info_dir = tempdir.path().join("run");
    let cache_dir = tempdir.path().join("cache");
    let datasets_dir = tempdir.path().join("datasets");
    std::fs::create_dir(&datasets_dir).unwrap();
    std::fs::create_dir(&run_info_dir).unwrap();
    std::fs::create_dir(&cache_dir).unwrap();

    let mut b = dill::CatalogBuilder::new();
    b.add::<DidGeneratorDefault>()
        .add::<SystemTimeSourceDefault>()
        .add::<AlwaysHappyDatasetPermissionChecker>()
        .add::<DatasetKeyValueServiceSysEnv>();
    CurrentAccountSubject::new_test().register(&mut b);
    b.add_value(TenancyConfig::SingleTenant)
        .add_builder(odf::dataset::DatasetStorageUnitLocalFs::builder(
            datasets_dir,
        ))
        .add::<odf::dataset::DatasetLfsBuilderDefault>();

    database_common::NoOpDatabasePlugin::init_database_components(&mut b);
    let catalog = b.build();

    let storage_unit = catalog
        .get_one::<odf::dataset::DatasetStorageUnitLocalFs>()
        .unwrap();
    let did_generator = catalog.get_one::<dyn DidGenerator>().unwrap();

    test_engine_io_common(
        vec![Arc::new(ObjectStoreBuilderLocalFs::new())],
        storage_unit,
        did_generator,
        &run_info_dir,
        &cache_dir,
        MetadataFactory::transform()
            .engine("datafusion")
            .query(
                "SELECT event_time, city, cast(population * 10 as int) as population_x10 FROM root",
            )
            .build(),
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(containerized, engine, transform, datafusion)]
#[test_log::test(tokio::test)]
async fn test_engine_io_s3_to_local_file_mount_proxy() {
    let s3 = LocalS3Server::new().await;
    let tmp_workspace_dir = tempfile::tempdir().unwrap();
    let run_info_dir = tmp_workspace_dir.path().join("run");
    let cache_dir = tmp_workspace_dir.path().join("cache");
    std::fs::create_dir(&run_info_dir).unwrap();
    std::fs::create_dir(&cache_dir).unwrap();

    let mut b = dill::CatalogBuilder::new();
    b.add::<DidGeneratorDefault>()
        .add::<SystemTimeSourceDefault>()
        .add::<AlwaysHappyDatasetPermissionChecker>();
    CurrentAccountSubject::new_test().register(&mut b);
    b.add_value(TenancyConfig::SingleTenant)
        .add_builder(odf::dataset::DatasetStorageUnitS3::builder(s3.ctx.clone()))
        .add_builder(odf::dataset::DatasetS3BuilderDefault::builder(None));

    database_common::NoOpDatabasePlugin::init_database_components(&mut b);
    let catalog = b.build();

    let storage_unit = catalog
        .get_one::<odf::dataset::DatasetStorageUnitS3>()
        .unwrap();
    let did_generator = catalog.get_one::<dyn DidGenerator>().unwrap();

    test_engine_io_common(
        vec![
            Arc::new(ObjectStoreBuilderLocalFs::new()),
            // Note that DataFusion ingest will use S3 object store directly, but transform engine
            // will use the IO proxying
            Arc::new(ObjectStoreBuilderS3::new(
                s3.ctx.clone(),
                true,
                Some(s3.access_key.clone()),
                Some(s3.secret_key.clone()),
            )),
        ],
        storage_unit,
        did_generator,
        &run_info_dir,
        &cache_dir,
        MetadataFactory::transform()
            .engine("datafusion")
            .query(
                "SELECT event_time, city, cast(population * 10 as int) as population_x10 FROM root",
            )
            .build(),
    )
    .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn ingest(
    ingest_svc: &dyn PollingIngestService,
    target: ResolvedDataset,
    metadata_state: Box<DataWriterMetadataState>,
) {
    let ingest_result = ingest_svc
        .ingest(
            target.clone(),
            PollingIngestPlan::new(target.get_handle(), metadata_state).unwrap(),
            PollingIngestOptions::default(),
            &IngestEnvVars::default(),
            &get_random_name(None, 10),
            None,
        )
        .await
        .unwrap();

    if let PollingIngestResult::Updated {
        old_head, new_head, ..
    } = &ingest_result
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
            .unwrap();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

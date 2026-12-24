// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::path::Path;
use std::{fs, iter};

use background_agent_host::{BackgroundAgent, BackgroundAgentHost};
use database_common::{DatabaseConnectionSettings, SqlitePoolOptions, TransactionRef};
use dill::CatalogBuilder;
use kamu::domain::{KamuBackgroundCatalog, ServerUrlConfig, TenancyConfig};
use kamu_accounts::{CurrentAccountSubject, JwtAuthenticationConfig, Principal};
use kamu_adapter_flight_sql::SessionId;
use kamu_adapter_flow_dataset::{
    FLOW_TYPE_DATASET_COMPACT,
    FLOW_TYPE_DATASET_INGEST,
    FLOW_TYPE_DATASET_PUSH,
    FLOW_TYPE_DATASET_RESET,
    FLOW_TYPE_DATASET_RESET_TO_METADATA,
    FLOW_TYPE_DATASET_TRANSFORM,
    FLOW_TYPE_DATASET_VERIFY,
};
use kamu_adapter_flow_webhook::FLOW_TYPE_WEBHOOK_DELIVER;
use kamu_adapter_http::AccessToken;
use kamu_adapter_oauth::GithubAuthenticationConfig;
use kamu_adapter_task_dataset::{
    CompactionTaskWorker,
    PollingIngestTaskWorker,
    ResetTaskWorker,
    ResetToMetadataTaskWorker,
    SyncFromTaskWorker,
    SyncToTaskWorker,
    TransformTaskWorker,
    VerifyTaskWorker,
};
use kamu_adapter_task_webhook::WebhookDeliveryTaskWorker;
use kamu_cli::config::CLIConfig;
use kamu_cli::services::config::DatabaseConfig;
use kamu_cli::{self, Interact, OutputConfig, WorkspaceLayout, WorkspaceStatus};
use kamu_flow_system::{FLOW_TYPE_SYSTEM_GC, FlowController, get_flow_controller_from_catalog};
use kamu_task_system::{
    TaskKind,
    TaskKindDocuments,
    TaskKindSpec,
    TaskResourceSpec,
    TaskWorkerDescriptor,
};
use kamu_task_system_services::{
    ProbeTaskWorker,
    TaskExecutionParentCatalog,
    TaskWorker,
    TaskWorkerRegistry,
};
use kamu_webhooks::{WebhookDeliveryService, WebhookSender, WebhookSubscriptionQueryService};
use pretty_assertions::assert_eq;
use tempfile::TempDir;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The kind and the agent name of every task worker the application registers
const TASK_WORKERS: [(&str, &str); 10] = [
    worker::<ProbeTaskWorker>(),
    worker::<TransformTaskWorker>(),
    worker::<PollingIngestTaskWorker>(),
    worker::<CompactionTaskWorker>(),
    worker::<ResetToMetadataTaskWorker>(),
    worker::<ResetTaskWorker>(),
    worker::<VerifyTaskWorker>(),
    worker::<SyncFromTaskWorker>(),
    worker::<SyncToTaskWorker>(),
    worker::<WebhookDeliveryTaskWorker>(),
];

const fn worker<T: TaskWorker>() -> (&'static str, &'static str) {
    (T::KIND, T::AGENT_NAME)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

macro_rules! test_di_permutations {
    ($test_name: expr) => {
        paste::paste! {
            #[test_log::test(tokio::test)]
            pub async fn [<$test_name "_st_inmem">]() {
                $test_name(TenancyConfig::SingleTenant, RepositoriesConfig::InMemory);
            }

            #[test_log::test(tokio::test)]
            pub async fn [<$test_name "_st_sqlite">]() {
                $test_name(TenancyConfig::SingleTenant, RepositoriesConfig::Sqlite);
            }

            #[test_log::test(tokio::test)]
            pub async fn [<$test_name "_mt_inmem">]() {
                $test_name(TenancyConfig::MultiTenant, RepositoriesConfig::InMemory);
            }

            #[test_log::test(tokio::test)]
            pub async fn [<$test_name "_mt_sqlite">]() {
                $test_name(TenancyConfig::MultiTenant, RepositoriesConfig::Sqlite);
            }
        }
    };
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Tests
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

test_di_permutations!(test_di_cli_graph_validates);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

test_di_permutations!(test_di_server_graph_validates);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

test_di_permutations!(test_di_background_catalog_acts_as_node);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

test_di_permutations!(test_di_server_background_catalog_acts_as_node);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The flow agent looks a controller up by flow type only when it activates a
/// flow, so the validation of the graph does not notice a missing one
#[test_log::test(tokio::test)]
async fn test_di_server_background_catalog_has_every_flow_controller() {
    // Neither tenancy nor storage decides which controllers are registered
    let harness = DiGraphHarness::new(TenancyConfig::SingleTenant, RepositoriesConfig::InMemory);
    let background_catalog = harness.server_background_catalog_builder().build();

    let flow_types = [
        FLOW_TYPE_DATASET_COMPACT,
        FLOW_TYPE_DATASET_INGEST,
        FLOW_TYPE_DATASET_PUSH,
        FLOW_TYPE_DATASET_RESET,
        FLOW_TYPE_DATASET_RESET_TO_METADATA,
        FLOW_TYPE_DATASET_TRANSFORM,
        FLOW_TYPE_DATASET_VERIFY,
        FLOW_TYPE_SYSTEM_GC,
        FLOW_TYPE_WEBHOOK_DELIVER,
    ];
    for flow_type in flow_types {
        let controller = get_flow_controller_from_catalog(&background_catalog, flow_type).unwrap();
        assert_eq!(controller.flow_type(), flow_type);
    }

    // A new controller belongs in `flow_types`
    let controllers = background_catalog
        .get::<dill::AllOf<dyn FlowController>>()
        .unwrap();
    assert_eq!(controllers.len(), flow_types.len());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

test_di_permutations!(test_di_task_executions_run_as_their_own_principal);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Implementations
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Copy, Clone)]
pub enum RepositoriesConfig {
    InMemory,
    Sqlite,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn test_di_cli_graph_validates(
    tenancy_config: TenancyConfig,
    repositories_config: RepositoriesConfig,
) {
    let harness = DiGraphHarness::new(tenancy_config, repositories_config);

    let validate_result = harness.cli_catalog_builder().validate();

    assert!(validate_result.is_ok(), "{}", validate_result.unwrap_err());

    // Admission asks it in CLI commands too
    let registry = harness
        .cli_catalog_builder()
        .build()
        .get_one::<TaskWorkerRegistry>()
        .unwrap();
    for (task_kind, _) in TASK_WORKERS {
        assert!(
            registry.serves(&TaskKind::try_new(task_kind).unwrap()),
            "{task_kind}"
        );
    }

    // Apply asks the plug-ins in CLI commands too, and loses its step for every
    // kind when one of them cannot be built
    let with_plug_in: BTreeSet<String> = harness
        .cli_catalog_builder()
        .build()
        .get::<dill::AllOf<dyn TaskKindSpec>>()
        .unwrap()
        .iter()
        .map(|kind| {
            TaskResourceSpec::queue_kind(kind.kind())
                .unwrap()
                .to_string()
        })
        .collect();
    let with_worker: BTreeSet<String> = harness
        .cli_catalog_builder()
        .build()
        .get::<dill::AllOf<dyn TaskWorkerDescriptor>>()
        .unwrap()
        .iter()
        .map(|worker| worker.task_kind().to_string())
        .collect();
    // Apply accepts it, and admission refuses it until it has a worker
    let without_worker = BTreeSet::from(["GarbageCollection".to_string()]);
    assert_eq!(&with_plug_in - &with_worker, without_worker);
    assert_eq!(&with_worker - &with_plug_in, BTreeSet::new());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn test_di_background_catalog_acts_as_node(
    tenancy_config: TenancyConfig,
    repositories_config: RepositoriesConfig,
) {
    let harness = DiGraphHarness::new(tenancy_config, repositories_config);
    let subject = CurrentAccountSubject::new_test();

    let mut background_catalog_builder = harness.background_catalog_builder();
    let validate_result = background_catalog_builder.validate();
    assert!(validate_result.is_ok(), "{}", validate_result.unwrap_err());

    let background_catalog = background_catalog_builder.build();
    let cli_catalog = harness.cli_catalog_builder().build();

    assert_eq!(
        *cli_catalog.get_one::<Principal>().unwrap(),
        Principal::from(&subject)
    );
    assert_eq!(
        *background_catalog.get_one::<Principal>().unwrap(),
        Principal::Node
    );
    // Background work has no caller
    assert!(
        background_catalog
            .get_one::<CurrentAccountSubject>()
            .is_err()
    );
    // Remote pulls in background still find the process account's saved tokens
    background_catalog
        .get_one::<dyn odf::dataset::DatasetFactory>()
        .unwrap();

    let node_catalog = harness.node_catalog();
    assert_eq!(
        *node_catalog.get_one::<Principal>().unwrap(),
        Principal::Node
    );
    assert!(node_catalog.get_one::<CurrentAccountSubject>().is_err());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn test_di_server_graph_validates(
    tenancy_config: TenancyConfig,
    repositories_config: RepositoriesConfig,
) {
    let harness = DiGraphHarness::new(tenancy_config, repositories_config);

    // TODO: We should ensure this test covers parameters requested by commands and
    // types needed for GQL/HTTP adapter that are currently being constructed
    // manually
    let validate_result = harness.server_request_catalog_builder().validate();

    assert!(validate_result.is_ok(), "{}", validate_result.unwrap_err());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The background catalog of `system api-server run`: built over the server
/// catalog, it is where the server's agents are resolved
fn test_di_server_background_catalog_acts_as_node(
    tenancy_config: TenancyConfig,
    repositories_config: RepositoriesConfig,
) {
    let harness = DiGraphHarness::new(tenancy_config, repositories_config);

    let mut background_catalog_builder = harness.server_background_catalog_builder();
    let validate_result = background_catalog_builder.validate();
    assert!(validate_result.is_ok(), "{}", validate_result.unwrap_err());

    let background_catalog = background_catalog_builder.build();
    assert_eq!(
        *background_catalog.get_one::<Principal>().unwrap(),
        Principal::Node
    );

    let background_agents = background_catalog
        .get::<dill::AllOf<dyn BackgroundAgent>>()
        .unwrap();
    for (_, agent_name) in TASK_WORKERS {
        assert!(
            background_agents
                .iter()
                .any(|agent| agent.agent_name() == agent_name),
            "{agent_name}"
        );
    }

    // What a webhook delivery asks the catalog for as it runs. The database ones
    // need a transaction, so they are only looked up
    background_catalog.get_one::<dyn WebhookSender>().unwrap();
    assert_eq!(
        background_catalog
            .builders_for::<dyn WebhookDeliveryService>()
            .count(),
        1
    );
    assert_eq!(
        background_catalog
            .builders_for::<dyn WebhookSubscriptionQueryService>()
            .count(),
        1
    );

    // What `api-server` runs them with
    background_catalog.get_one::<BackgroundAgentHost>().unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The catalog of an execution is built when a task is claimed, beside the
/// background catalog the workers' agents are resolved from
fn test_di_task_executions_run_as_their_own_principal(
    tenancy_config: TenancyConfig,
    repositories_config: RepositoriesConfig,
) {
    let harness = DiGraphHarness::new(tenancy_config, repositories_config);
    let background_catalog = harness.server_background_catalog_builder().build();
    let principal = Principal::new_test();

    let mut execution_catalog_builder = background_catalog
        .get_one::<TaskExecutionParentCatalog>()
        .unwrap()
        .builder_as(principal.clone());
    let validate_result = execution_catalog_builder.validate();
    assert!(validate_result.is_ok(), "{}", validate_result.unwrap_err());

    let execution_catalog = execution_catalog_builder.build();
    assert_eq!(
        *execution_catalog.get_one::<Principal>().unwrap(),
        principal
    );
    assert!(
        execution_catalog
            .get_one::<CurrentAccountSubject>()
            .is_err()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(resourcegen)]
#[test_log::test(tokio::test)]
async fn update_task_spec_documents() {
    let harness = DiGraphHarness::new(TenancyConfig::MultiTenant, RepositoriesConfig::InMemory);
    let kind_documents = harness.task_kind_documents();

    let mut path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("../../../resources/schemas/tasks");
    fs::create_dir_all(&path).unwrap();

    let stored_ids = kind_documents.iter().map(|documents| documents.stored);
    let input_ids = kind_documents.iter().map(|documents| documents.input);
    for (name, document) in [
        (
            "TaskSpec",
            DiGraphHarness::task_spec_document("TaskSpec", stored_ids),
        ),
        (
            "TaskSpecInput",
            DiGraphHarness::task_spec_document("TaskSpecInput", input_ids),
        ),
    ] {
        let mut text = serde_json::to_string_pretty(&document).unwrap();
        text.push('\n');
        fs::write(path.join(format!("{name}.json")), text).unwrap();
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_group::group(resourcegen)]
#[test_log::test(tokio::test)]
async fn update_di_graph() {
    let harness = DiGraphHarness::new(TenancyConfig::MultiTenant, RepositoriesConfig::Sqlite);

    let puml = dill::utils::plantuml::render(&harness.cli_catalog_builder().build());

    let mut path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    path.push("../../../resources/di.puml");

    std::fs::write(&path, puml.as_bytes()).unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct DiGraphHarness {
    tenancy_config: TenancyConfig,
    process_catalog: dill::Catalog,
    _temp_dir: TempDir,
}

impl DiGraphHarness {
    fn new(tenancy_config: TenancyConfig, repositories_config: RepositoriesConfig) -> Self {
        let temp_dir = tempfile::tempdir().unwrap();
        let workspace_layout = WorkspaceLayout::new(temp_dir.path());
        let mut base_catalog_builder = kamu_cli::configure_base_catalog(
            &workspace_layout,
            WorkspaceStatus::Created(tenancy_config),
            &CLIConfig::default(),
            tenancy_config,
            None,
            false,
        );

        Self::register_repositories(&mut base_catalog_builder, repositories_config);

        base_catalog_builder.add_value(OutputConfig::default());

        kamu_cli::register_config_in_catalog(
            &CLIConfig::default(),
            &mut base_catalog_builder,
            WorkspaceStatus::Created(tenancy_config),
            None,
            false,
        )
        .unwrap();
        base_catalog_builder.add_value(Interact::new(false, false));
        let base_catalog = base_catalog_builder.build();

        let process_catalog =
            kamu_cli::configure_process_catalog(&base_catalog, &CurrentAccountSubject::new_test())
                .build();

        Self {
            tenancy_config,
            process_catalog,
            _temp_dir: temp_dir,
        }
    }

    fn register_repositories(b: &mut CatalogBuilder, repositories_config: RepositoriesConfig) {
        match repositories_config {
            RepositoriesConfig::InMemory => {
                kamu_cli::configure_in_memory_components(b);
            }
            RepositoriesConfig::Sqlite => {
                let fake_path = Path::new("will-not-be-created.db.sqlite");
                let database_config = DatabaseConfig::sqlite(fake_path);
                let db_connection_settings = DatabaseConnectionSettings::sqlite_from(fake_path);

                kamu_cli::configure_database_components(
                    b,
                    &database_config,
                    db_connection_settings,
                );

                let pool = SqlitePoolOptions::default()
                    .connect_lazy("sqlite::memory:")
                    .unwrap();

                b.add_value(pool.clone());

                let transaction_ref = TransactionRef::new(pool);
                transaction_ref.register(b);
            }
        }
    }

    /// The published documents of every registered Kamu kind, in the order of
    /// their IDs
    fn task_kind_documents(&self) -> Vec<TaskKindDocuments> {
        let mut documents: Vec<_> = self
            .cli_catalog_builder()
            .build()
            .get::<dill::AllOf<dyn TaskKindSpec>>()
            .unwrap()
            .iter()
            .filter_map(|kind| kind.documents())
            .collect();
        documents.sort_by_key(|documents| Self::document_id(documents.stored));
        documents
    }

    fn document_id(document: &str) -> String {
        let document: serde_json::Value = serde_json::from_str(document).unwrap();
        document["$id"].as_str().unwrap().to_string()
    }

    /// ODF's document `name` with the Kamu kinds added. Every spec valid against
    /// ODF's document is valid against it
    fn task_spec_document<'a>(
        name: &str,
        kind_documents: impl Iterator<Item = &'a str>,
    ) -> serde_json::Value {
        let refs: Vec<_> = iter::once(format!(
            "https://opendatafabric.org/schemas/tasks/v1alpha1/{name}"
        ))
        .chain(kind_documents.map(Self::document_id))
        .map(|id| serde_json::json!({"$ref": id}))
        .collect();
        let mut document = serde_json::json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$id": format!("https://kamu.dev/schemas/tasks/v1alpha1/{name}"),
            "description": format!(
                "ODF's {name} with Kamu's task kinds added, named by URI. Every spec valid \
                 against ODF's schema is valid here."
            ),
            "oneOf": refs,
        });
        if name == "TaskSpecInput" {
            document["canonicalType"] = "https://kamu.dev/schemas/tasks/v1alpha1/TaskSpec".into();
        }
        document
    }

    /// The catalog a CLI command runs in
    fn cli_catalog_builder(&self) -> CatalogBuilder {
        let mut b = kamu_cli::configure_cli_catalog(&self.process_catalog, self.tenancy_config);

        CurrentAccountSubject::new_test().register(&mut b);
        b.add_value(JwtAuthenticationConfig::default());
        b.add_value(GithubAuthenticationConfig::default());
        b.add_value(SessionId(String::new()));

        b
    }

    /// The catalog CLI background work runs in
    fn background_catalog_builder(&self) -> CatalogBuilder {
        kamu_cli::configure_background_catalog(&self.process_catalog)
    }

    fn node_catalog(&self) -> dill::Catalog {
        KamuBackgroundCatalog::new(self.process_catalog.clone()).node_catalog()
    }

    /// The server catalog `system api-server run` chains its catalogs from
    fn server_catalog(&self) -> dill::Catalog {
        let wrapped_catalog = CatalogBuilder::new_chained(&self.process_catalog)
            .add_value(KamuBackgroundCatalog::new(self.process_catalog.clone()))
            .build();

        let mut b = kamu_cli::configure_server_catalog(&wrapped_catalog, self.tenancy_config);
        b.add_value(JwtAuthenticationConfig::default());
        b.add_value(GithubAuthenticationConfig::default());
        b.add_value(ServerUrlConfig::new_test(None));
        b.add_value(AccessToken::new("some-test-token"));
        b.add_value(SessionId(String::new()));
        b.build()
    }

    /// The catalog a server request runs in, on behalf of a test account
    fn server_request_catalog_builder(&self) -> CatalogBuilder {
        let mut b = CatalogBuilder::new_chained(&self.server_catalog());
        CurrentAccountSubject::new_test().register(&mut b);
        b
    }

    /// The background catalog of the server
    fn server_background_catalog_builder(&self) -> CatalogBuilder {
        kamu_cli::configure_background_catalog(&self.server_catalog())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

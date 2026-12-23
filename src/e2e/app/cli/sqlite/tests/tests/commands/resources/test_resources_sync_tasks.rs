// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_cli_e2e_common::prelude::*;
use kamu_cli_e2e_repo_tests::commands::{
    sync_tasks_kamu_config,
    sync_tasks_kamu_config_with_legacy_task_system,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Secret sets and the tasks that read them are stored in the database of the node
kamu_cli_run_api_server_e2e_test!(
    storage = sqlite,
    fixture =
        kamu_cli_e2e_repo_tests::commands::test_resources_sync_tasks_use_credentials_of_their_spec,
    options = Options::default()
        .with_multi_tenant()
        .with_kamu_config(&sync_tasks_kamu_config())
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_run_api_server_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_sync_from_task_serves_ingest_flow_of_pulled_dataset,
    options = Options::default()
        .with_multi_tenant()
        .with_kamu_config(&sync_tasks_kamu_config())
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_run_api_server_e2e_test!(
    storage = sqlite,
    fixture =
        kamu_cli_e2e_repo_tests::commands::test_resources_push_flow_uses_a_secret_of_the_owner,
    options = Options::default()
        .with_multi_tenant()
        .with_kamu_config(&sync_tasks_kamu_config())
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_run_api_server_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_push_flow_uses_a_secret_of_the_owner_in_legacy_task_system,
    options = Options::default()
        .with_multi_tenant()
        .with_kamu_config(&sync_tasks_kamu_config_with_legacy_task_system()),
    sqlite_only = "checks the legacy task system's push; the legacy flow scenarios run its store \
                   on Postgres"
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// The node reads its stored token at startup, so the fixture starts it after
// `kamu login` in its workspace
kamu_cli_execute_command_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_sync_tasks_of_maintainer_send_no_stored_token,
    options = Options::default()
        .with_multi_tenant()
        .with_kamu_config(&sync_tasks_kamu_config()),
    sqlite_only = "the stored token is a workspace file and the rule is the worker's; the other \
                   sync scenarios run on Postgres"
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_cli_e2e_common::prelude::*;
use kamu_cli_e2e_repo_tests::private_datasets::PRIVATE_DATESET_WORKSPACE_KAMU_CONFIG;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Roles on datasets and the target filter are read back from the database
kamu_cli_run_api_server_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_task_access_follows_its_target,
    options = Options::default()
        .with_multi_tenant()
        .with_kamu_config(PRIVATE_DATESET_WORKSPACE_KAMU_CONFIG)
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_run_api_server_e2e_test!(
    storage = sqlite,
    fixture =
        kamu_cli_e2e_repo_tests::commands::test_resources_task_is_cancelled_by_maintainers_of_its_target,
    options = Options::default()
        .with_multi_tenant()
        .with_kamu_config(PRIVATE_DATESET_WORKSPACE_KAMU_CONFIG)
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_execute_command_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_task_targets_in_local_workspace,
    sqlite_only = "checks which component of the CLI looks the datasets up; the server scenario \
                   covers the queries"
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_run_api_server_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_task_targets_in_single_tenant,
    sqlite_only = "checks how a single-tenant server resolves names; the multi-tenant scenario \
                   covers the queries"
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

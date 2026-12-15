// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_cli_e2e_common::prelude::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Resource delete semantics (emits _local + _remote)
//
// Applying SecretSets requires secrets encryption to be enabled, hence the
// `with_kamu_config`.
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_resource_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_delete_semantics,
    options = Options::default().with_kamu_config(
        kamu_cli_e2e_repo_tests::resources::fixtures::SECRETS_ENCRYPTION_KAMU_CONFIG
    ),
    sqlite_only = "checks how the CLI reads delete selectors; the deletion visibility scenario \
                   covers deletions in both databases"
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Resource bare ID selector (emits _local + _remote)
//
// Applying SecretSets requires secrets encryption to be enabled, hence the
// `with_kamu_config`.
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_resource_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_bare_id_selector,
    options = Options::default().with_kamu_config(
        kamu_cli_e2e_repo_tests::resources::fixtures::SECRETS_ENCRYPTION_KAMU_CONFIG
    )
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Visibility of resources whose deletion was requested (emits _local + _remote)
//
// Applying SecretSets requires secrets encryption to be enabled, hence the
// `with_kamu_config`.
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_cli_resource_e2e_test!(
    storage = sqlite,
    fixture = kamu_cli_e2e_repo_tests::commands::test_resources_deletion_visibility,
    options = Options::default().with_kamu_config(
        kamu_cli_e2e_repo_tests::resources::fixtures::SECRETS_ENCRYPTION_KAMU_CONFIG
    )
);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

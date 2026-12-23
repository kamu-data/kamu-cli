// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu::domain::TenancyConfig;
use kamu_adapter_task_dataset::SyncAddressConfig;
use kamu_cli::config::CLIConfig;
use kamu_cli::{WorkspaceStatus, register_config_in_catalog};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_syncs_of_e2e_tests_reach_only_loopback_hosts() {
    for is_e2e_testing in [false, true] {
        assert_eq!(
            SyncAddressConfigHarness::registered(is_e2e_testing).loopback_hosts_only,
            is_e2e_testing
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

struct SyncAddressConfigHarness;

impl SyncAddressConfigHarness {
    /// The address configuration the CLI registers for its default config
    fn registered(is_e2e_testing: bool) -> SyncAddressConfig {
        let mut b = dill::CatalogBuilder::new();
        register_config_in_catalog(
            &CLIConfig::default(),
            &mut b,
            WorkspaceStatus::Created(TenancyConfig::SingleTenant),
            None,
            is_e2e_testing,
        )
        .unwrap();
        b.build()
            .get_one::<SyncAddressConfig>()
            .unwrap()
            .as_ref()
            .clone()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu::domain::TenancyConfig;
use kamu_cli::config::CLIConfig;
use kamu_cli::{WorkspaceStatus, register_config_in_catalog};
use kamu_task_system::{SyncAddressConfig, SyncEndpointRights};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_syncs_of_e2e_tests_reach_only_loopback_hosts() {
    for (is_e2e_testing, expected) in [
        (false, odf::dataset::RemoteAddresses::Public),
        (true, odf::dataset::RemoteAddresses::Loopback),
    ] {
        let config = SyncAddressConfigHarness::registered(is_e2e_testing);

        assert_eq!(
            config.addresses(SyncEndpointRights::NONE),
            expected,
            "is_e2e_testing: {is_e2e_testing}"
        );
        assert_eq!(
            config.addresses(SyncEndpointRights::ALL),
            odf::dataset::RemoteAddresses::Any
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

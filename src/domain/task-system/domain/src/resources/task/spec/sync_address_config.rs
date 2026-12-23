// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::SyncEndpointRights;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The network addresses that a sync without the right to reach any address
/// may use ([`SyncEndpointRights::any_address`]): public ones only, so that it
/// cannot reach the node's own services or its private network
#[derive(Debug, Clone, Default)]
pub struct SyncAddressConfig {
    /// Accepts only addresses that are loopback instead. Set only in E2E
    /// testing, so that tests sync between local nodes and can never reach an
    /// external host
    pub loopback_hosts_only: bool,
}

impl SyncAddressConfig {
    pub fn addresses(&self, rights: SyncEndpointRights) -> odf::storage::RemoteAddresses {
        if rights.any_address {
            odf::storage::RemoteAddresses::Any
        } else if self.loopback_hosts_only {
            odf::storage::RemoteAddresses::Loopback
        } else {
            odf::storage::RemoteAddresses::Public
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use odf::storage::RemoteAddresses::{Any, Loopback, Public};
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn test_only_syncs_without_the_right_are_restricted() {
        let config = SyncAddressConfig::default();
        let e2e_config = SyncAddressConfig {
            loopback_hosts_only: true,
        };
        let push_by_administrator = SyncEndpointRights {
            may_use_node: false,
            any_address: true,
        };
        for (config, rights, expected) in [
            (&config, SyncEndpointRights::NONE, Public),
            (&config, SyncEndpointRights::ALL, Any),
            (&config, push_by_administrator, Any),
            (&e2e_config, SyncEndpointRights::NONE, Loopback),
            (&e2e_config, SyncEndpointRights::ALL, Any),
        ] {
            assert_eq!(config.addresses(rights), expected, "{config:?} {rights:?}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_accounts::Principal;
use kamu_resources::NODE_RESOURCE_OWNER;
use pretty_assertions::{assert_eq, assert_ne};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_node_owns_resources_under_its_identity_as_a_principal() {
    let owner = &*NODE_RESOURCE_OWNER;
    let principal = Principal::Node.handle().unwrap();
    assert_eq!(owner.r#type, principal.r#type);
    assert_eq!(owner.id, principal.id);
    assert_eq!(owner.name.as_str(), principal.name.as_str());
}

#[test]
fn test_node_owns_resources_apart_from_an_account_of_its_name() {
    let namesake = odf::ResourceOwnerHandle::new_user_seeded(&NODE_RESOURCE_OWNER.name);
    assert_eq!(namesake.name, NODE_RESOURCE_OWNER.name);
    assert_ne!(namesake.did, NODE_RESOURCE_OWNER.did);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

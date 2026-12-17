// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::LazyLock;

use crate::ResourceID;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The local node as an owner of resources. It has no account to read its name
/// and ID from: they are those of the node as a principal.
///
/// The DID is the same on every node: it only labels what the node owns, and
/// proves nothing. An account name cannot contain the colon of the seed, so no
/// account with a DID seeded from its name gets this one
pub static NODE_RESOURCE_OWNER: LazyLock<odf::ResourceOwnerHandle> =
    LazyLock::new(|| odf::ResourceOwnerHandle {
        r#type: odf::metadata::auth::Node::type_uri().clone(),
        id: ResourceID::new(uuid::Uuid::from_u128(
            0x68bf_a7b4_b5a1_53fe_8360_7be9_1858_ba00,
        )),
        did: odf::AccountID::new_seeded_ed25519(b"kamu:node"),
        name: odf::AccountName::new_unchecked("node"),
    });

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What the requests to one remote send, and the addresses they may reach
pub(crate) struct RemoteRequestAccess {
    pub headers: http::HeaderMap,
    pub addresses: odf::dataset::RemoteAddresses,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

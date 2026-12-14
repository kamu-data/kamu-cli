// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use nutype::nutype;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names the worker holding a claim, for diagnostics only: ownership is the
/// claim token
#[nutype(derive(Debug, Display, AsRef, Clone, PartialEq, Eq, Hash))]
pub struct WorkerId(String);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

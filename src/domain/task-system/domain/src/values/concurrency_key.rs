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

/// Tasks with the same key never run at the same time, and run in enqueue
/// order. Opaque to the queue: its user decides what a key stands for
#[nutype(derive(Debug, Display, AsRef, Clone, PartialEq, Eq, Hash, PartialOrd, Ord))]
pub struct ConcurrencyKey(String);

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

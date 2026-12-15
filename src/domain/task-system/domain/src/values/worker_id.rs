// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::LazyLock;

use nutype::nutype;
use uuid::Uuid;

use crate::TaskKind;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names the worker holding a claim, for diagnostics only: ownership is the
/// claim token
#[nutype(derive(Debug, Display, AsRef, Clone, PartialEq, Eq, Hash))]
pub struct WorkerId(String);

impl WorkerId {
    /// The worker of a slot: `{process}/{kind}/{slot}`, where `process` is
    /// generated once per process. A label for logs and metrics, never compared
    pub fn of_slot(task_kind: &TaskKind, slot: usize) -> Self {
        static PROCESS: LazyLock<String> = LazyLock::new(|| {
            let mut process = Uuid::new_v4().simple().to_string();
            process.truncate(8);
            process
        });
        Self::new(format!("{}/{task_kind}/{slot}", *PROCESS))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

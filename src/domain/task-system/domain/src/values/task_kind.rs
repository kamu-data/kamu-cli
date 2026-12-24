// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use nutype::nutype;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// What a task does, and so which worker runs it. Wakeup channels and
/// queries are named after it, so it is limited to ASCII letters and digits,
/// and to 52 of them, which keeps `task_queue_<kind>` within the 63-byte
/// Postgres channel name
#[nutype(
    validate(
        not_empty,
        len_char_max = 52,
        predicate = |kind| kind.bytes().all(|byte| byte.is_ascii_alphanumeric()),
    ),
    derive(Debug, Display, AsRef, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)
)]
pub struct TaskKind(String);

impl TaskKind {
    /// The channel of the kind's queue wakeups, `task_queue_<kind>`, as the
    /// Postgres migration's triggers name it. Hubs take static channel names, so
    /// each is allocated once and kept: there are only a few kinds
    pub fn queue_wakeup_channel(&self) -> &'static str {
        static CHANNELS: LazyLock<Mutex<HashMap<TaskKind, &'static str>>> =
            LazyLock::new(Default::default);

        CHANNELS
            .lock()
            .unwrap()
            .entry(self.clone())
            .or_insert_with(|| String::leak(format!("task_queue_{self}")))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

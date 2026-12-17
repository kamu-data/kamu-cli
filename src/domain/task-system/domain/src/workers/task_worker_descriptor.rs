// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::TaskKind;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A registered task worker, as admission sees it: whatever runs it, the
/// kind it serves. Every worker agent provides one, in every process, so that
/// a process which runs no agents, such as a CLI command, admits the same
/// kinds as the API server
pub trait TaskWorkerDescriptor: Send + Sync {
    fn task_kind(&self) -> &TaskKind;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

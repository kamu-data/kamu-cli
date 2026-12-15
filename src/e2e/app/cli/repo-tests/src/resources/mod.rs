// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Shared building blocks for resource CLI e2e scenarios: the [`ResourceCtx`]
//! local/remote abstraction, manifest [`fixtures`], and the [`CliOutput`]
//! checks.
//!
//! Scenario bodies live in `crate::commands::test_resources_*` and are written
//! once against [`ResourceCtx`], then wired per-database as local and remote
//! permutations.

mod cli_output;
mod context;
pub mod fixtures;
mod get_view;
mod task_context;
mod watch_reader;

pub use cli_output::*;
pub use context::*;
pub use get_view::*;
pub use watch_reader::*;

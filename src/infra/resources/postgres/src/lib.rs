// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

// Re-exports
pub use kamu_resources as domain;

mod dependencies;
mod postgres_raw_resource_event_store;
mod postgres_resource_label_projection_repository;
mod postgres_resource_owner_projection_repository;
mod postgres_resource_repository;
mod postgres_resource_target_projection_repository;

pub use dependencies::*;
pub use postgres_raw_resource_event_store::*;
pub use postgres_resource_label_projection_repository::*;
pub use postgres_resource_owner_projection_repository::*;
pub use postgres_resource_repository::*;
pub use postgres_resource_target_projection_repository::*;

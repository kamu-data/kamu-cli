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
mod inmem_raw_resource_event_state;
mod inmem_raw_resource_event_store;
mod inmem_resource_label_projection_repository;
mod inmem_resource_owner_projection_repository;
mod inmem_resource_repository;
mod inmem_resource_state;
mod inmem_resource_target_projection_repository;
mod resource_removal_listener;

pub use dependencies::*;
pub use inmem_raw_resource_event_state::*;
pub use inmem_raw_resource_event_store::*;
pub use inmem_resource_label_projection_repository::*;
pub use inmem_resource_owner_projection_repository::*;
pub use inmem_resource_repository::*;
pub use inmem_resource_state::*;
pub use inmem_resource_target_projection_repository::*;
pub use resource_removal_listener::*;

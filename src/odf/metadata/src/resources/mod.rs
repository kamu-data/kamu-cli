// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

// Combine this module's types with generated DTOs
pub use crate::dtos::resources::*;

mod resource_extension;
mod resource_handle_t;
mod resource_identity;
mod resource_ref_t;
mod resource_registry;
mod resource_selector;
mod resource_type;
mod resource_types;

pub use resource_extension::*;
pub use resource_handle_t::*;
pub use resource_identity::*;
pub use resource_ref_t::*;
pub use resource_registry::*;
pub use resource_selector::*;
pub use resource_type::*;
pub use resource_types::*;

pub trait IntoResourceRef: Into<ResourceRef> {}

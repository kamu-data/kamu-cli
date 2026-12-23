// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod compaction;
mod garbage_collection;
mod polling_ingest;
mod reset;
mod reset_to_metadata;
mod sync;
#[cfg(test)]
mod task_kinds_tests;
mod transform;
mod verify;

pub use compaction::*;
pub use garbage_collection::*;
pub use polling_ingest::*;
pub use reset::*;
pub use reset_to_metadata::*;
pub use sync::*;
pub use transform::*;
pub use verify::*;

/// The fields of an ODF kind's [`TypedTaskKind`](kamu_task_system::TypedTaskKind),
/// read and written as ODF publishes them: `$proxy` for the stored spec,
/// `$input_proxy` for a manifest
macro_rules! odf_task_kind_fields {
    ($proxy:ident, $input_proxy:ident) => {
        fn read_fields(
            fields: serde_json::Map<String, serde_json::Value>,
        ) -> Result<Self::Spec, serde_json::Error> {
            kamu_task_system::OdfTaskFields::read::<odf::metadata::serde::yaml::tasks::$proxy>(
                fields,
            )
        }

        fn write_fields(
            spec: &Self::Spec,
        ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
            kamu_task_system::OdfTaskFields::write::<odf::metadata::serde::yaml::tasks::$proxy>(
                spec.clone(),
            )
        }

        fn check_manifest_fields(
            fields: serde_json::Map<String, serde_json::Value>,
        ) -> Result<(), serde_json::Error> {
            kamu_task_system::OdfTaskFields::read::<
                                odf::metadata::serde::yaml::tasks::$input_proxy,
                            >(fields)
                            .map(|_| ())
        }
    };
}

pub(crate) use odf_task_kind_fields;

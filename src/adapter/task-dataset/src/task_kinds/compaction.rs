// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::{OdfTaskFields, TypedTaskKind};
use setty::types::ByteSize;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// ODF's `Compaction`: merges small data slices of a dataset
pub struct CompactionTaskKind;

impl CompactionTaskKind {
    /// Writes the slice size in bytes if its usual form, such as `286.1 MiB`,
    /// rounds it: the task would run with another limit, and applying its
    /// manifest again would look like a change
    fn keep_exact_slice_size(
        fields: &mut serde_json::Map<String, serde_json::Value>,
        max_slice_size: Option<ByteSize>,
    ) {
        if let Some(size) = max_slice_size
            && size.to_string().parse() != Ok(size)
        {
            fields.insert(
                "maxSliceSize".to_string(),
                format!("{} B", size.as_u64()).into(),
            );
        }
    }
}

impl TypedTaskKind for CompactionTaskKind {
    const KIND: &'static str = "Compaction";
    const ALIASES: &'static [&'static str] = &["compaction"];
    const HAS_TARGET: bool = true;

    type Spec = odf::metadata::tasks::TaskSpecCompaction;

    fn read_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self::Spec, serde_json::Error> {
        OdfTaskFields::read::<odf::metadata::serde::yaml::tasks::TaskSpecCompaction>(fields)
    }

    fn write_fields(
        spec: &Self::Spec,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        let mut fields = OdfTaskFields::write::<
            odf::metadata::serde::yaml::tasks::TaskSpecCompaction,
        >(spec.clone())?;
        Self::keep_exact_slice_size(&mut fields, spec.max_slice_size);
        Ok(fields)
    }

    fn check_manifest_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), serde_json::Error> {
        OdfTaskFields::read::<odf::metadata::serde::yaml::tasks::TaskSpecInputCompaction>(fields)
            .map(|_| ())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

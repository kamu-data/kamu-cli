// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use setty::types::ByteSize;

use crate::KamuTaskKind;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A spec's JSON, split by who owns its `kind`
pub(crate) enum TaskSpecFields {
    Odf(serde_json::Value),
    Kamu(KamuTaskKind, serde_json::Map<String, serde_json::Value>),
}

impl TaskSpecFields {
    pub(crate) fn split(value: serde_json::Value) -> Result<Self, serde_json::Error> {
        use serde::de::Error as _;

        let serde_json::Value::Object(mut fields) = value else {
            return Err(serde_json::Error::custom("a task spec must be an object"));
        };
        let Some(serde_json::Value::String(kind)) = fields.get("kind") else {
            return Err(serde_json::Error::custom(
                "a task spec needs a string 'kind'",
            ));
        };
        if !KamuTaskKind::is_uri(kind) {
            return Ok(Self::Odf(serde_json::Value::Object(fields)));
        }

        let kind: KamuTaskKind = kind
            .parse()
            .map_err(|_| serde_json::Error::custom(format!("unknown task kind '{kind}'")))?;
        fields.remove("kind");
        Ok(Self::Kamu(kind, fields))
    }

    /// Writes the slice size of an ODF `Compaction` in bytes if its usual form,
    /// such as `286.1 MiB`, rounds it: the task would run with another limit,
    /// and applying its manifest again would look like a change
    pub(crate) fn keep_exact_slice_size(
        odf_spec: &mut serde_json::Value,
        max_slice_size: Option<ByteSize>,
    ) {
        if let Some(size) = max_slice_size
            && size.to_string().parse() != Ok(size)
        {
            odf_spec["maxSliceSize"] = format!("{} B", size.as_u64()).into();
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

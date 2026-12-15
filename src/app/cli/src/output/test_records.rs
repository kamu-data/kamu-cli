// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Records with a name and an outcome, which may be missing
pub(crate) fn outcome_records(rows: &[(&str, Option<&str>)]) -> RecordBatch {
    let (names, outcomes): (Vec<_>, Vec<_>) = rows.iter().copied().unzip();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("Name", DataType::Utf8, false),
            Field::new("Outcome", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(outcomes)),
        ],
    )
    .unwrap()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

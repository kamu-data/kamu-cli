// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::TypedTaskKind;

use crate::task_kinds::odf_task_kind_fields;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// ODF's `GarbageCollection`, which has no worker yet: apply takes it, admission refuses it
pub struct GarbageCollectionTaskKind;

impl TypedTaskKind for GarbageCollectionTaskKind {
    const KIND: &'static str = "GarbageCollection";
    const ALIASES: &'static [&'static str] = &["garbageCollection", "garbagecollection"];
    const HAS_TARGET: bool = true;

    type Spec = odf::metadata::tasks::TaskSpecGarbageCollection;

    odf_task_kind_fields!(TaskSpecGarbageCollection, TaskSpecInputGarbageCollection);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

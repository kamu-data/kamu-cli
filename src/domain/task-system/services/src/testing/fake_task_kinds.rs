// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_task_system::{KamuTaskSpec, TaskSpecCommon, TaskSpecCommonInput, TypedTaskKind};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A test kind of tasks on a dataset, with free fields, for tests of the task
/// system that no real kind should decide
pub struct FakeDatasetTaskKind;

impl TypedTaskKind for FakeDatasetTaskKind {
    const KIND: &'static str = "https://example.com/tasks/FakeDataset";
    const HAS_TARGET: bool = true;

    type Spec = FakeTaskSpec;

    fn read_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self::Spec, serde_json::Error> {
        FakeTaskSpec::from_fields(fields)
    }

    fn write_fields(
        spec: &Self::Spec,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        spec.to_fields()
    }

    fn check_manifest_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), serde_json::Error> {
        FakeTaskSpecInput::from_fields(fields).map(|_| ())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// [`FakeDatasetTaskKind`] whose tasks only maintainers of the dataset read
pub struct FakeMaintainedTaskKind;

impl TypedTaskKind for FakeMaintainedTaskKind {
    const KIND: &'static str = "https://example.com/tasks/FakeMaintained";
    const HAS_TARGET: bool = true;
    const READ_NEEDS_MAINTAIN: bool = true;

    type Spec = FakeTaskSpec;

    fn read_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<Self::Spec, serde_json::Error> {
        FakeDatasetTaskKind::read_fields(fields)
    }

    fn write_fields(
        spec: &Self::Spec,
    ) -> Result<serde_json::Map<String, serde_json::Value>, serde_json::Error> {
        FakeDatasetTaskKind::write_fields(spec)
    }

    fn check_manifest_fields(
        fields: serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), serde_json::Error> {
        FakeDatasetTaskKind::check_manifest_fields(fields)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type FakeTaskSpec = KamuTaskSpec<TaskSpecCommon, serde_json::Map<String, serde_json::Value>>;

pub type FakeTaskSpecInput =
    KamuTaskSpec<TaskSpecCommonInput, serde_json::Map<String, serde_json::Value>>;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

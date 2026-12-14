// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::{EventSourcedResourceState, ResourceStateModel};

use crate::{TaskResourceSpec, TaskResourceSpecInput};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub type TaskResourceState = EventSourcedResourceState<TaskResourceStateModel>;

pub struct TaskResourceStateModel {}

impl ResourceStateModel for TaskResourceStateModel {
    type Spec = TaskResourceSpec;
    type SpecInput = TaskResourceSpecInput;
    type State = TaskResourceState;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

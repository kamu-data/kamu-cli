// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

mod base_task_service_harness;
mod fake_task_kinds;
mod fake_task_worker_descriptor;
mod scripted_task_queue_repository;

pub use base_task_service_harness::*;
pub use fake_task_kinds::*;
pub use fake_task_worker_descriptor::*;
pub use kamu_task_system::testing::{
    TypedTaskKindApply,
    assert_error_document_matches,
    assert_kind_documents_match,
    assert_payload_document_matches,
};
pub use scripted_task_queue_repository::*;

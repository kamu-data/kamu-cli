// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;

use kamu_resources::{
    ApplyManifestApplicationDecision,
    ApplyManifestPlanningDecision,
    ApplyResourceOutcome,
    ApplyResourceRejectionCategory,
    Resource,
    ResourceHandle,
    ResourceID,
    ResourceListColumnValue,
    ResourceSummaryView,
    TypeUri,
};
use kamu_resources_facade::{ApplyManifestRequest, BatchResourceResponse, ResourceFacade};
use pretty_assertions::assert_eq;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Asserts the stable semantic fields of a `Resource` without comparing
/// volatile timestamps or exact UID values.
#[track_caller]
pub fn assert_resource_view_fields(
    view: &Resource,
    expected_schema: &TypeUri,
    expected_name: &str,
) {
    assert_eq!(view.schema, *expected_schema, "schema mismatch");
    assert_eq!(view.headers.name, expected_name, "name mismatch");
    assert!(
        view.headers.deleted_at.is_none(),
        "resource should not be deleted"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Asserts the stable fields of a `ResourceHandle`.
#[track_caller]
pub fn assert_handle_fields(
    handle: &ResourceHandle,
    expected_schema: &TypeUri,
    expected_name: &str,
    expected_uid: &ResourceID,
) {
    assert_eq!(handle.r#type, *expected_schema, "handle schema mismatch");
    assert_eq!(handle.name, expected_name, "handle name mismatch");
    assert_eq!(handle.id, *expected_uid, "handle id mismatch");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Asserts that an `ApplyManifestPlanningDecision` is `Planned` with the
/// expected `ApplyResourceOutcome`.
#[track_caller]
pub fn assert_planning_outcome(
    decision: &ApplyManifestPlanningDecision,
    expected_outcome: ApplyResourceOutcome,
) {
    let ApplyManifestPlanningDecision::Planned(plan) = decision else {
        panic!("expected Planned decision, got Rejected");
    };
    assert_eq!(plan.outcome, expected_outcome, "planning outcome mismatch");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Asserts that an `ApplyManifestApplicationDecision` is `Applied` with the
/// expected `ApplyResourceOutcome` and returns the embedded `Resource`.
#[track_caller]
pub fn assert_applied_outcome(
    decision: &ApplyManifestApplicationDecision,
    expected_outcome: ApplyResourceOutcome,
) -> &Resource {
    let ApplyManifestApplicationDecision::Applied(result) = decision else {
        panic!("expected Applied decision, got Rejected");
    };
    assert_eq!(result.outcome, expected_outcome, "apply outcome mismatch");
    &result.resource
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Returns the single success item from a batch response, panicking if the
/// batch contains anything other than exactly one success and zero problems.
#[track_caller]
pub fn assert_single_batch_success<T: std::fmt::Debug, E: std::fmt::Debug>(
    response: BatchResourceResponse<T, E>,
) -> T {
    assert!(
        response.problems.is_empty(),
        "expected no batch problems, got: {:#?}",
        response.problems
    );
    assert_eq!(
        response.successes.len(),
        1,
        "expected exactly one success, got: {:#?}",
        response.successes
    );
    response.successes.into_iter().next().unwrap().item
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Returns the single problem from a batch response, panicking if the batch
/// contains anything other than exactly one problem and zero successes.
///
/// The mirror of [`assert_single_batch_success`] for the lookup-failure
/// assertions: a one-element batch reports a bad ref as a per-item problem,
/// not as a call-level `Err`.
#[track_caller]
pub fn assert_single_batch_problem<T: std::fmt::Debug, E: std::fmt::Debug>(
    response: BatchResourceResponse<T, E>,
) -> E {
    assert!(
        response.successes.is_empty(),
        "expected no batch successes, got: {:#?}",
        response.successes
    );
    assert_eq!(
        response.problems.len(),
        1,
        "expected exactly one problem, got: {:#?}",
        response.problems
    );
    response.problems.into_iter().next().unwrap().error
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Asserts that `request_index` values in successes and problems match
/// `expected_success_indexes` and `expected_problem_indexes` respectively,
/// independent of order within each list.
#[track_caller]
pub fn assert_batch_indexes<T, E>(
    response: &BatchResourceResponse<T, E>,
    expected_success_indexes: &[usize],
    expected_problem_indexes: &[usize],
) {
    let mut actual_success: Vec<usize> =
        response.successes.iter().map(|s| s.request_index).collect();
    let mut actual_problem: Vec<usize> =
        response.problems.iter().map(|p| p.request_index).collect();
    actual_success.sort_unstable();
    actual_problem.sort_unstable();

    let mut exp_success = expected_success_indexes.to_vec();
    let mut exp_problem = expected_problem_indexes.to_vec();
    exp_success.sort_unstable();
    exp_problem.sort_unstable();

    assert_eq!(actual_success, exp_success, "success indexes mismatch");
    assert_eq!(actual_problem, exp_problem, "problem indexes mismatch");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Normalizes a slice of `ResourceSummaryView` by sorting by `(schema, name)`.
pub fn normalize_summary_views(views: &mut [ResourceSummaryView]) {
    views.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
}

/// Renders a view's typed list columns as sorted `key=value` pairs.
///
/// Typed columns are what the CLI's `list` table shows beyond the generic
/// columns, and they are schema-specific — a `VariableSet` reports
/// `variables`, a `SecretSet` reports `secrets`. Stringified so one assertion
/// can span several types.
pub fn summary_column_pairs(view: &ResourceSummaryView) -> Vec<String> {
    let mut pairs = view
        .list_values
        .iter()
        .map(|column| match &column.value {
            ResourceListColumnValue::String(value) => format!("{}={value}", column.key),
            ResourceListColumnValue::UInt64(value) => format!("{}={value}", column.key),
            ResourceListColumnValue::Bool(value) => format!("{}={value}", column.key),
            ResourceListColumnValue::DateTime(value) => format!("{}={value}", column.key),
        })
        .collect::<Vec<_>>();
    pairs.sort();
    pairs
}

/// Normalizes a slice of `ResourceHandle` by sorting by `(schema, name)`.
pub fn normalize_handles(views: &mut [ResourceHandle]) {
    views.sort_by(|a, b| (&a.r#type, &a.name).cmp(&(&b.r#type, &b.name)));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Plan and apply reject alike
pub async fn assert_plan_and_apply_rejected(
    facade: &dyn ResourceFacade,
    request: ApplyManifestRequest,
    category: ApplyResourceRejectionCategory,
) -> String {
    let planned = facade.plan_apply_manifest(request.clone()).await.unwrap();
    let ApplyManifestPlanningDecision::Rejected(plan_rejection) = planned else {
        panic!("expected a rejected plan, got: {planned:?}");
    };

    let applied = facade.apply_manifest(request).await.unwrap();
    let ApplyManifestApplicationDecision::Rejected(rejection) = applied else {
        panic!("expected a rejected apply, got: {applied:?}");
    };

    assert_eq!(plan_rejection.category, category);
    assert_eq!(rejection.category, category);
    assert_eq!(plan_rejection.message, rejection.message);
    rejection.message
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Asserts that `err` denies access to an account. The remote facade gets the
/// denial of the server as a request error, so its message is checked rather
/// than its variant
#[track_caller]
pub fn assert_access_denied(err: &dyn Error) {
    let message = err.to_string();
    assert!(
        message.contains("not allowed to use resources") || message.contains("Unauthorized"),
        "expected an access denial, got: {message}"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use database_common::PaginationOpts;
use kamu_configuration::{SecretSetResource, VariableSetResource};
use kamu_resources::{
    ApplyManifestApplicationDecision,
    ApplyResourceOutcome,
    Resource,
    ResourceHandle,
    ResourceID,
    ResourceLabelFilterInput,
    ResourcePresentation,
    ResourceRef,
    ResourceSchemaProvider,
    ResourceSelector,
    ResourceSummaryView,
    ResourceVisibility,
    ResourcesSummary,
    TypeName,
    TypeRef,
    TypeUri,
};
use kamu_resources_facade::{
    ApplyManifestError,
    ApplyManifestRequest,
    ResourceFacade,
    ResourceManifestFormat,
    SearchResourcesRequest,
    SpecViewOpts,
};
use kamu_resources_services::testing::TestResource;
use pretty_assertions::assert_matches;

use crate::harness::{FacadeContractHarness, TestAccount};
use crate::helpers::{
    assert_applied_outcome,
    assert_single_batch_success,
    normalize_handles,
    normalize_summary_views,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub const VARIABLE_SET_CANONICAL_SELECTOR: &str = "VariableSet";
pub const VARIABLE_SET_SCHEMA_STR: &str = VariableSetResource::SCHEMA_STR;

pub const SECRET_SET_CANONICAL_SELECTOR: &str = "SecretSet";
pub const SECRET_SET_SCHEMA_STR: &str = SecretSetResource::SCHEMA_STR;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Builds a `VariableSet` manifest JSON string.
pub fn variable_set_manifest_json(
    name: &str,
    account: Option<&str>,
    vars: &[(&str, &str)],
) -> String {
    let account_field = match account {
        Some(a) => indoc::formatdoc!(
            r#"
            "account": {{"name": "{a}"}},
            "#
        ),
        None => String::new(),
    };
    let variables: String = vars
        .iter()
        .map(|(k, v)| {
            indoc::formatdoc!(
                r#"
                    "{k}": {{"value": "{v}"}}
                "#
            )
        })
        .collect::<Vec<_>>()
        .join(",\n");
    indoc::formatdoc!(
        r#"
        {{
            "$schema": "{VARIABLE_SET_SCHEMA_STR}",
            "headers": {{"name": "{name}"}},
            {account_field}"spec": {{
                "variables": {{
                    {variables}
                }}
            }}
        }}"#
    )
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Builds a `VariableSet` manifest JSON string addressing the resource by
/// `headers.id`, with one `K` variable.
pub fn variable_set_manifest_json_with_id(id: ResourceID, name: &str, value: &str) -> String {
    serde_json::json!({
        "$schema": VARIABLE_SET_SCHEMA_STR,
        "headers": {
            "id": id,
            "name": name
        },
        "spec": {
            "variables": {
                "K": {"value": value}
            }
        }
    })
    .to_string()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Builds a `VariableSet` manifest YAML string.
pub fn variable_set_manifest_yaml(
    name: &str,
    account: Option<&str>,
    vars: &[(&str, &str)],
) -> String {
    let account_section = match account {
        Some(a) => indoc::formatdoc!(
            "
            account:
              name: {a}
            "
        ),
        None => String::new(),
    };
    // Interpolated YAML blocks are not re-indented by `formatdoc!`.
    let variables_section: String = vars
        .iter()
        .map(|(k, v)| format!("    {k}:\n      value: {v}"))
        .collect::<Vec<_>>()
        .join("\n");
    indoc::formatdoc!(
        "
        $schema: {VARIABLE_SET_SCHEMA_STR}
        headers:
          name: {name}
        {account_section}spec:
          variables:
        {variables_section}
        "
    )
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn sorted_handle_names(mut items: Vec<ResourceHandle>) -> Vec<String> {
    normalize_handles(&mut items);
    items
        .into_iter()
        .map(|item| item.name.to_string())
        .collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn sorted_summary_names(mut items: Vec<ResourceSummaryView>) -> Vec<String> {
    normalize_summary_views(&mut items);
    items
        .into_iter()
        .map(|item| item.name.to_string())
        .collect()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn total_schema_count(summary: ResourcesSummary, schema: &TypeUri) -> u64 {
    summary
        .resource_counts
        .into_iter()
        .find(|count| count.schema == *schema)
        .map_or(0, |count| count.total_count)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A search request for `selectors`, with the defaults of
/// [`SearchResourcesRequest::new`] and a page large enough for any fixture
pub fn search_request(selectors: Vec<ResourceSelector>) -> SearchResourcesRequest {
    SearchResourcesRequest::new(selectors, PaginationOpts::from_max_results(1000))
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A ref to the `VariableSet` of this name, in the caller's account.
pub fn variable_set_ref_by_name(name: &str) -> ResourceRef {
    ResourceRef {
        r#type: Some(VARIABLE_SET_CANONICAL_SELECTOR.parse().unwrap()),
        name: Some(name.parse().unwrap()),
        ..ResourceRef::default()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A ref to the `VariableSet` of this id.
pub fn variable_set_ref_by_id(id: ResourceID) -> ResourceRef {
    ResourceRef {
        r#type: Some(VARIABLE_SET_CANONICAL_SELECTOR.parse().unwrap()),
        id: Some(id),
        ..ResourceRef::default()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A ref to the resource of this id, whatever its type.
pub fn ref_by_id(id: ResourceID) -> ResourceRef {
    ResourceRef {
        id: Some(id),
        ..ResourceRef::default()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Creates a default `VariableSet` (one `K=v` variable) and returns its id.
///
/// The default fixture for tests that need *a* resource to exist and do not
/// care what is in it.
pub async fn create_variable_set(
    h: &impl FacadeContractHarness,
    account: TestAccount,
    name: &str,
) -> ResourceID {
    apply_manifest_and_get_id(
        h,
        account,
        variable_set_manifest_json(name, None, &[("K", "v")]),
    )
    .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Creates a `SecretSet` with the given secret entries and returns its id.
pub async fn create_secret_set(
    h: &impl FacadeContractHarness,
    account: TestAccount,
    name: &str,
    secrets: &[(&str, &str)],
) -> ResourceID {
    apply_manifest_and_get_id(h, account, secret_set_manifest_json(name, None, secrets)).await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Applies a labeled `VariableSet` manifest and returns its id.
pub async fn create_variable_set_with_labels(
    h: &impl FacadeContractHarness,
    account: TestAccount,
    name: &str,
    labels: &[(&str, serde_json::Value)],
) -> ResourceID {
    let labels_json: serde_json::Map<_, _> = labels
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    let manifest = serde_json::json!({
        "$schema": VARIABLE_SET_SCHEMA_STR,
        "headers": {
            "name": name,
            "labels": labels_json,
        },
        "spec": {"variables": {"K": {"value": "v"}}}
    })
    .to_string();

    apply_manifest_and_get_id(h, account, manifest).await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Builds a `ResourceLabelFilterInput` from string-valued entries.
pub fn label_filter(entries: &[(&str, &str)]) -> ResourceLabelFilterInput {
    ResourceLabelFilterInput {
        entries: entries
            .iter()
            .map(|(k, v)| {
                (
                    (*k).to_string(),
                    serde_json::Value::String((*v).to_string()),
                )
            })
            .collect(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Applies a `VariableSet` manifest through `facade`, asserting it is applied.
pub async fn apply_variable_set(facade: &dyn ResourceFacade, name: &str, vars: &[(&str, &str)]) {
    let decision = facade
        .apply_manifest(ApplyManifestRequest {
            format: ResourceManifestFormat::Json,
            manifest: variable_set_manifest_json(name, None, vars),
        })
        .await
        .unwrap();
    assert_matches!(decision, ApplyManifestApplicationDecision::Applied(_));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Gets the active resource `resource_ref` names, with its spec encrypted.
pub async fn get_resource(facade: &dyn ResourceFacade, resource_ref: ResourceRef) -> Resource {
    let response = facade
        .get(
            vec![resource_ref],
            SpecViewOpts::ENCRYPTED,
            ResourceVisibility::Active,
        )
        .await
        .unwrap();
    assert_single_batch_success(response)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn apply_manifest_and_get_id(
    h: &impl FacadeContractHarness,
    account: TestAccount,
    manifest: String,
) -> ResourceID {
    let decision = h
        .facade_for(account)
        .apply_manifest(ApplyManifestRequest {
            format: ResourceManifestFormat::Json,
            manifest,
        })
        .await
        .unwrap();
    let view = assert_applied_outcome(&decision, ApplyResourceOutcome::Created);
    view.headers.id
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Builds a `SecretSet` manifest JSON string.
///
/// Each secret is emitted as `{"value": "<v>"}` — the structured,
/// non-encrypted form of `odf::metadata::config::Secret`.
pub fn secret_set_manifest_json(
    name: &str,
    account: Option<&str>,
    secrets: &[(&str, &str)],
) -> String {
    let account_field = match account {
        Some(a) => indoc::formatdoc!(
            r#"
            "account": {{"name": "{a}"}},
            "#
        ),
        None => String::new(),
    };
    let entries: String = secrets
        .iter()
        .map(|(k, v)| {
            indoc::formatdoc!(
                r#"
                    "{k}": {{"value": "{v}"}}
                "#
            )
        })
        .collect::<Vec<_>>()
        .join(",\n");
    indoc::formatdoc!(
        r#"
        {{
            "$schema": "{SECRET_SET_SCHEMA_STR}",
            "headers": {{"name": "{name}"}},
            {account_field}"spec": {{
                "secrets": {{
                    {entries}
                }}
            }}
        }}"#
    )
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn test_resource_type() -> TypeRef {
    TestResource::PRESENTATION
        .canonical_selector
        .as_str()
        .parse::<TypeName>()
        .unwrap()
        .into()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A manifest of `TestResource`, with `extra_headers` added to its headers
pub fn test_resource_manifest_request(
    account: Option<&odf::AccountName>,
    name: &str,
    value: &str,
    extra_headers: serde_json::Value,
) -> ApplyManifestRequest {
    let mut headers = extra_headers;
    headers["name"] = serde_json::json!(name);
    if let Some(account) = account {
        headers["account"] = serde_json::json!({ "name": account.as_str() });
    }

    ApplyManifestRequest {
        format: ResourceManifestFormat::Json,
        manifest: serde_json::json!({
            "$schema": TestResource::SCHEMA_STR,
            "headers": headers,
            "spec": { "value": value },
        })
        .to_string(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn apply_test_resource(
    h: &impl FacadeContractHarness,
    actor: TestAccount,
    account: Option<&odf::AccountName>,
    name: &str,
    value: &str,
) -> Result<ApplyManifestApplicationDecision, ApplyManifestError> {
    h.facade_for(actor)
        .apply_manifest(test_resource_manifest_request(
            account,
            name,
            value,
            serde_json::json!({}),
        ))
        .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn create_test_resource(
    h: &impl FacadeContractHarness,
    owner: TestAccount,
    name: &str,
    value: &str,
) -> ResourceID {
    let ApplyManifestApplicationDecision::Applied(result) =
        apply_test_resource(h, owner, None, name, value)
            .await
            .unwrap()
    else {
        panic!("expected {name} to be created");
    };
    result.resource.headers.id
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

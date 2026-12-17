// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use database_common::PaginationOpts;
use kamu_resources::{ResourceOwnerRef, ResourceSelector, ResourceVisibility};
use kamu_resources_facade::{ListResourcesError, SearchResourcesRequest};
use pretty_assertions::assert_eq;
use serde_json::json;

use crate::contract_test;
use crate::harness::{
    FacadeContractHarness,
    LocalFacadeHarnessOpts,
    RemoteGraphqlFacadeHarness,
    TestAccount,
    TestTargetDatasets,
};
use crate::helpers::{
    VARIABLE_SET_CANONICAL_SELECTOR,
    assert_access_denied,
    create_test_resource,
    sorted_handle_names,
    sorted_summary_names,
    test_resource_type,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const PUBLIC: &str = TestTargetDatasets::PUBLIC;
const PRIVATE: &str = TestTargetDatasets::PRIVATE;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// RF-216
contract_test!(
    target_filters_in_the_account_of_the_dataset,
    super::test_target_filters_in_the_account_of_the_dataset,
    opts = super::LocalFacadeHarnessOpts::with_guarded_test_resources()
);

pub async fn test_target_filters_in_the_account_of_the_dataset(h: &impl FacadeContractHarness) {
    create_targeting(h, TestAccount::Alice, "alice-public", PUBLIC).await;
    create_targeting(h, TestAccount::Alice, "alice-private", PRIVATE).await;
    create_test_resource(h, TestAccount::Alice, "alice-untargeted", "plain").await;
    create_targeting(h, TestAccount::Bob, "bob-public", PUBLIC).await;

    let alias = TestTargetDatasets::by_alias;
    let id = TestTargetDatasets::by_id;
    let bare = |name: &str| name.parse().unwrap();

    use TestAccount::{Alice, Bob};
    for (actor, targets, expected) in [
        (Alice, vec![alias(Alice, PUBLIC)], vec!["alice-public"]),
        (Alice, vec![id(Alice, PRIVATE)], vec!["alice-private"]),
        (Alice, vec![bare(PRIVATE)], vec!["alice-private"]),
        // A reader of another account's dataset
        (Bob, vec![alias(Alice, PUBLIC)], vec!["alice-public"]),
        (Bob, vec![id(Alice, PUBLIC)], vec!["alice-public"]),
        // By ID, a dataset the caller may not read is searched for in their
        // own account, like one that is gone
        (Bob, vec![id(Alice, PRIVATE)], vec![]),
        (Bob, vec![id(Alice, "missing")], vec![]),
        // Several datasets, of several accounts
        (
            Bob,
            vec![alias(Alice, PUBLIC), bare(PUBLIC)],
            vec!["alice-public", "bob-public"],
        ),
        // Patterns match what the caller may read in one account
        (
            Alice,
            vec![bare("%")],
            vec!["alice-private", "alice-public"],
        ),
        (Bob, vec![alias(Alice, "%")], vec!["alice-public"]),
        (Bob, vec![bare("%")], vec!["bob-public"]),
        (Bob, vec![alias(Alice, "missing%")], vec![]),
        (Alice, vec![], vec![]),
    ] {
        let selector = ResourceSelector::of_type(test_resource_type());
        let case = format!("{actor:?} {targets:?}");
        assert_eq!(
            search(h, actor, selector, targets).await.unwrap(),
            expected,
            "{case}"
        );
    }

    // A type without targets has nothing to find
    let variable_sets = ResourceSelector::of_type(VARIABLE_SET_CANONICAL_SELECTOR.parse().unwrap());
    assert_eq!(
        search(h, Alice, variable_sets, vec![alias(Alice, PUBLIC)])
            .await
            .unwrap(),
        Vec::<String>::new()
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// RF-217
#[test_log::test(tokio::test)]
async fn raw_graphql_search_looks_targets_up_by_name_and_pattern() {
    let h = RemoteGraphqlFacadeHarness::new_with_opts(
        LocalFacadeHarnessOpts::with_guarded_test_resources(),
    )
    .await;
    create_targeting(&h, TestAccount::Alice, "alice-public", PUBLIC).await;
    create_targeting(&h, TestAccount::Alice, "alice-private", PRIVATE).await;

    for (targets, expected) in [
        (vec!["alice/public-dataset"], json!({"totalCount": 1})),
        (vec!["alice/%"], json!({"totalCount": 1})),
        (vec!["alice/missing%"], json!({"totalCount": 0})),
        // One the caller may not read is reported as a missing one is
        (
            vec!["alice/public-dataset", "alice/private-dataset"],
            json!({"message": "Dataset not found: alice/private-dataset"}),
        ),
        (
            vec!["alice/public-dataset", "alice/missing"],
            json!({"message": "Dataset not found: alice/missing"}),
        ),
    ] {
        let found = search_raw(&h, TestAccount::Bob, &targets).await;
        assert_eq!(found, expected, "{targets:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// RF-218
contract_test!(
    guard_decides_a_search_by_target_in_another_account,
    super::test_guard_decides_a_search_by_target_in_another_account,
    opts = super::LocalFacadeHarnessOpts::with_guarded_test_resources()
);

pub async fn test_guard_decides_a_search_by_target_in_another_account(
    h: &impl FacadeContractHarness,
) {
    create_targeting(h, TestAccount::Alice, "alice-public", PUBLIC).await;
    let in_alices_account = |selector| ResourceSelector {
        account: Some(ResourceOwnerRef::from(h.account_name(TestAccount::Alice))),
        ..selector
    };
    let guarded = ResourceSelector::of_type(test_resource_type());
    let readable = TestTargetDatasets::by_alias(TestAccount::Alice, PUBLIC);

    let unreadable = TestTargetDatasets::by_id(TestAccount::Alice, PRIVATE);

    // A selector without a type stands for the types that have targets
    for selector in [
        guarded.clone(),
        in_alices_account(guarded.clone()),
        ResourceSelector::default(),
        in_alices_account(ResourceSelector::default()),
    ] {
        assert_eq!(
            search(
                h,
                TestAccount::Bob,
                selector.clone(),
                vec![readable.clone()]
            )
            .await
            .unwrap(),
            ["alice-public"],
            "{selector:?}"
        );
    }

    for (selector, targets) in [
        // The default rule, for a type without a guard
        (
            ResourceSelector::of_type(VARIABLE_SET_CANONICAL_SELECTOR.parse().unwrap()),
            vec![readable.clone()],
        ),
        // A target the caller may not read opens nothing, nor does it beside
        // one they may
        (in_alices_account(guarded.clone()), vec![unreadable.clone()]),
        (
            in_alices_account(guarded.clone()),
            vec![readable.clone(), unreadable.clone()],
        ),
        (
            ResourceSelector::default(),
            vec![readable.clone(), unreadable.clone()],
        ),
        (guarded, vec![readable, unreadable]),
    ] {
        let err = search(h, TestAccount::Bob, selector, targets)
            .await
            .unwrap_err();
        assert_access_denied(&err);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Helpers
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Creates a resource that works on the owner's dataset
async fn create_targeting(
    h: &impl FacadeContractHarness,
    owner: TestAccount,
    name: &str,
    dataset: &str,
) {
    let did = TestTargetDatasets::dataset_id(owner, dataset);
    create_test_resource(h, owner, name, &format!("target:{}", did.as_did_str())).await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Names found by both kinds of search, which must agree
async fn search(
    h: &impl FacadeContractHarness,
    actor: TestAccount,
    selector: ResourceSelector,
    targets: Vec<odf::DatasetRefPattern>,
) -> Result<Vec<String>, ListResourcesError> {
    let request = SearchResourcesRequest {
        targets: Some(h.search_targets(actor, targets).await?),
        visibility: ResourceVisibility::Active,
        ..SearchResourcesRequest::new(vec![selector], PaginationOpts::from_max_results(100))
    };
    let facade = h.facade_for(actor);

    let handles = facade.search_handles(request.clone()).await?;
    let summaries = facade.search(request).await?;
    assert_eq!(handles.total_count, Some(handles.items.len()));
    assert_eq!(summaries.total_count, handles.total_count);

    let names = sorted_handle_names(handles.items);
    assert_eq!(sorted_summary_names(summaries.items), names);
    Ok(names)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The total count a GraphQL search by targets finds, or its problem
async fn search_raw(
    h: &RemoteGraphqlFacadeHarness,
    actor: TestAccount,
    targets: &[&str],
) -> serde_json::Value {
    let response = h
        .execute_raw_graphql(
            actor,
            async_graphql::Request::new(indoc::indoc!(
                r#"
                query ($query: SearchResourcesInput!) {
                  resources {
                    handlesBySelectors(query: $query) {
                      ... on ResourceHandleConnection { totalCount }
                      ... on ResourceTargetLookupProblem { message }
                    }
                  }
                }
                "#
            ))
            .variables(async_graphql::Variables::from_json(
                json!({"query": {"targets": targets}}),
            )),
        )
        .await;
    assert_eq!(response.errors, []);
    response.data.into_json().unwrap()["resources"]["handlesBySelectors"].take()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

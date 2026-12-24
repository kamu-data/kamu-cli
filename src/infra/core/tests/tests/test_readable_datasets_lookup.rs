// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use internal_error::InternalError;
use kamu::testing::BaseRepoHarness;
use kamu::{ReadableDatasets, ReadableDatasetsLookup};
use kamu_accounts::{AccountHandle, CurrentAccountSubject, DEFAULT_ACCOUNT_NAME, Principal};
use kamu_core::TenancyConfig;
use kamu_datasets::MockDatasetPermissionChecker;
use pretty_assertions::{assert_eq, assert_matches};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_readable_datasets_lookup_multi_tenant() {
    let harness = ReadableDatasetsLookupHarness::new(TenancyConfig::MultiTenant);
    for alias in [
        "alice/private.foo",
        "alice/public.foo",
        "bob/private.foo",
        "bob/public.bar",
        "bob/public.foo",
    ] {
        harness.create_root_dataset(&alias.parse().unwrap()).await;
    }
    let alice = ReadableDatasetsLookupHarness::user("alice");
    let nothing: &[&str] = &[];

    for (principal, patterns, expected) in [
        (
            &alice,
            vec!["alice/private.foo"],
            &["alice/private.foo"][..],
        ),
        (&alice, vec!["bob/public.foo"], &["bob/public.foo"]),
        // A pattern covers one account
        (
            &alice,
            vec!["%.foo"],
            &["alice/private.foo", "alice/public.foo"],
        ),
        (&alice, vec!["bob/%"], &["bob/public.bar", "bob/public.foo"]),
        (
            &alice,
            vec!["bob/%.bar", "alice/public.foo"],
            &["alice/public.foo", "bob/public.bar"],
        ),
        // Each once
        (
            &alice,
            vec!["alice/public.foo", "%.foo", "alice/public.foo"],
            &["alice/private.foo", "alice/public.foo"],
        ),
        (&alice, vec!["bob/private%"], nothing),
        (&alice, vec!["missing/%"], nothing),
        (&alice, vec![], nothing),
        // The node has no account for a bare pattern to cover
        (&Principal::Node, vec!["%"], nothing),
        (
            &Principal::Anonymous,
            vec!["alice/%"],
            &["alice/public.foo"],
        ),
    ] {
        let found = harness.find_aliases(principal, &patterns).await.unwrap();
        assert_eq!(found, expected, "{principal:?} {patterns:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_readable_datasets_lookup_single_tenant() {
    let harness = ReadableDatasetsLookupHarness::new(TenancyConfig::SingleTenant);
    harness
        .create_root_dataset(&"public.foo".parse().unwrap())
        .await;
    harness
        .create_root_dataset(&"public.bar".parse().unwrap())
        .await;
    let user = ReadableDatasetsLookupHarness::user(DEFAULT_ACCOUNT_NAME.as_str());

    for (pattern, expected) in [
        ("public.foo", vec!["public.foo"]),
        ("public.%", vec!["public.bar", "public.foo"]),
        ("missing%", vec![]),
    ] {
        assert_eq!(
            harness.find_aliases(&user, &[pattern]).await.unwrap(),
            expected,
            "{pattern}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_readable_datasets_lookup_hides_unreadable_ones() {
    let harness = ReadableDatasetsLookupHarness::new(TenancyConfig::MultiTenant);
    let hidden = harness
        .create_root_dataset(&"bob/private.foo".parse().unwrap())
        .await
        .handle
        .did;
    let missing = odf::DatasetID::new_seeded_ed25519(b"missing");
    let alice = ReadableDatasetsLookupHarness::user("alice");

    for id in [hidden, missing] {
        let found = harness.find(&alice, &[&id.to_string()]).await.unwrap();
        assert_eq!(found.handles, []);
        assert_eq!(found.unreadable.ids, [id]);
        assert_matches!(found.unreadable.ensure_found(), Ok(()));
    }

    for alias in ["bob/private.foo", "bob/missing"] {
        let found = harness.find(&alice, &[alias]).await.unwrap();
        assert_eq!(found.handles, []);
        assert_matches!(
            found.unreadable.ensure_found(),
            Err(err) if err.dataset_ref == alias.parse().unwrap()
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseRepoHarness, base_repo_harness)]
struct ReadableDatasetsLookupHarness {
    base_repo_harness: BaseRepoHarness,
}

impl ReadableDatasetsLookupHarness {
    fn new(tenancy_config: TenancyConfig) -> Self {
        let base_repo_harness = BaseRepoHarness::builder()
            .tenancy_config(tenancy_config)
            .build();
        Self { base_repo_harness }
    }

    fn user(account_name: &str) -> Principal {
        let subject = CurrentAccountSubject::new_test_with(&account_name);
        Principal::User(AccountHandle::clone(subject.account_handle()))
    }

    /// Anyone may read the `public.` datasets, others only their owner
    async fn find(
        &self,
        principal: &Principal,
        patterns: &[&str],
    ) -> Result<ReadableDatasets, InternalError> {
        let mut permission_checker = MockDatasetPermissionChecker::new();
        permission_checker
            .expect_filter_datasets_allowing()
            .returning(|principal, mut handles, _| {
                handles.retain(|handle| {
                    handle.name.starts_with("public.")
                        || matches!(principal, Principal::User(user)
                            if handle.account.name == user.name)
                });
                Ok(handles)
            });

        ReadableDatasetsLookup::new(
            self.catalog().get_one().unwrap(),
            Arc::new(permission_checker),
            Arc::new(principal.clone()),
            *self.catalog().get_one::<TenancyConfig>().unwrap(),
        )
        .find(
            &patterns
                .iter()
                .map(|pattern| pattern.parse().unwrap())
                .collect::<Vec<_>>(),
        )
        .await
    }

    /// The sorted aliases of the datasets found
    async fn find_aliases(
        &self,
        principal: &Principal,
        patterns: &[&str],
    ) -> Result<Vec<String>, InternalError> {
        let tenancy_config = self.catalog().get_one::<TenancyConfig>().unwrap();
        let mut aliases = self
            .find(principal, patterns)
            .await?
            .handles
            .into_iter()
            .map(|handle| tenancy_config.display_alias(&handle).to_string())
            .collect::<Vec<_>>();
        aliases.sort();
        Ok(aliases)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

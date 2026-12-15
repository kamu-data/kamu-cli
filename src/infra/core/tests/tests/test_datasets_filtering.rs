// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::str::FromStr;

use futures::TryStreamExt;
use internal_error::InternalError;
use kamu::testing::BaseRepoHarness;
use kamu::utils::datasets_filtering::{
    ReadableDatasets,
    find_readable_datasets,
    get_local_datasets_stream,
    matches_local_ref_pattern,
    matches_remote_ref_pattern,
};
use kamu_accounts::{AccountHandle, CurrentAccountSubject, DEFAULT_ACCOUNT_NAME, Principal};
use kamu_core::TenancyConfig;
use kamu_datasets::MockDatasetPermissionChecker;
use pretty_assertions::{assert_eq, assert_matches};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_matches_local_ref_pattern() {
    let dataset_id_str =
        "did:odf:fed012126262ba49e1ba8392c26f7a39e1ba8d756c7469786d3365200c68402ff65dc";
    let default_dataset_id = odf::DatasetID::from_did_str(dataset_id_str).unwrap();
    let expression = "%odf%";
    let pattern = odf::DatasetRefAnyPattern::from_str(expression).unwrap();

    let dataset_name = "net.example.com";
    let dataset_handle = odf::DatasetHandle {
        id: default_dataset_id.clone(),
        alias: odf::DatasetAlias {
            account_name: None,
            dataset_name: odf::DatasetName::new_unchecked(dataset_name),
        },
        kind: odf::DatasetKind::Root,
    };

    assert!(!matches_local_ref_pattern(&pattern, &dataset_handle));

    let dataset_name = "net.example.odf";
    let dataset_handle = odf::DatasetHandle {
        id: default_dataset_id.clone(),
        alias: odf::DatasetAlias {
            account_name: None,
            dataset_name: odf::DatasetName::from_str(dataset_name).unwrap(),
        },
        kind: odf::DatasetKind::Root,
    };

    assert!(matches_local_ref_pattern(&pattern, &dataset_handle));

    let dataset_name = "net.example.odf";
    let dataset_account = "account1";
    let dataset_handle = odf::DatasetHandle {
        id: default_dataset_id.clone(),
        alias: odf::DatasetAlias {
            account_name: Some(odf::AccountName::from_str(dataset_account).unwrap()),
            dataset_name: odf::DatasetName::from_str(dataset_name).unwrap(),
        },
        kind: odf::DatasetKind::Root,
    };

    assert!(matches_local_ref_pattern(&pattern, &dataset_handle));

    let dataset_account = "account";
    let dataset_name_pattern = "net%";
    let dataset_name = "net.example.com";

    let expression = format!("{dataset_account}/{dataset_name_pattern}");
    let pattern = odf::DatasetRefAnyPattern::from_str(expression.as_str()).unwrap();
    let dataset_handle = odf::DatasetHandle {
        id: default_dataset_id.clone(),
        alias: odf::DatasetAlias {
            account_name: Some(odf::AccountName::from_str(dataset_account).unwrap()),
            dataset_name: odf::DatasetName::from_str(dataset_name).unwrap(),
        },
        kind: odf::DatasetKind::Root,
    };

    assert!(matches_local_ref_pattern(&pattern, &dataset_handle));

    let dataset_account = "account2";
    let dataset_handle = odf::DatasetHandle {
        id: default_dataset_id.clone(),
        alias: odf::DatasetAlias {
            account_name: Some(odf::AccountName::from_str(dataset_account).unwrap()),
            dataset_name: odf::DatasetName::from_str(dataset_name).unwrap(),
        },
        kind: odf::DatasetKind::Root,
    };

    assert!(!matches_local_ref_pattern(&pattern, &dataset_handle));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_matches_remote_ref_pattern() {
    let repo_name = "repository";
    let dataset_name = "net.example.com";
    let dataset_alias_remote = odf::DatasetAliasRemote {
        repo_name: odf::RepoName::from_str(repo_name).unwrap(),
        account_name: None,
        dataset_name: odf::DatasetName::from_str(dataset_name).unwrap(),
    };

    let expression = "repository1/net.example%";
    let pattern = odf::DatasetRefAnyPattern::from_str(expression).unwrap();

    assert!(!matches_remote_ref_pattern(&pattern, &dataset_alias_remote));

    let expression = format!("{repo_name}/net.example%");
    let pattern = odf::DatasetRefAnyPattern::from_str(expression.as_str()).unwrap();

    assert!(matches_remote_ref_pattern(&pattern, &dataset_alias_remote));

    let expression = format!("{repo_name}/account/net.example%");
    let pattern = odf::DatasetRefAnyPattern::from_str(expression.as_str()).unwrap();

    assert!(!matches_remote_ref_pattern(&pattern, &dataset_alias_remote));

    let account_name = "account";
    let dataset_alias_remote = odf::DatasetAliasRemote {
        repo_name: odf::RepoName::from_str(repo_name).unwrap(),
        account_name: Some(odf::AccountName::from_str(account_name).unwrap()),
        dataset_name: odf::DatasetName::from_str(dataset_name).unwrap(),
    };

    assert!(matches_remote_ref_pattern(&pattern, &dataset_alias_remote));

    let expression = format!("{repo_name}/account1/net.example%");
    let pattern = odf::DatasetRefAnyPattern::from_str(expression.as_str()).unwrap();

    assert!(!matches_remote_ref_pattern(&pattern, &dataset_alias_remote));
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_get_local_datasets_stream_single_tenant() {
    let harness = DatasetFilteringHarness::new(TenancyConfig::SingleTenant);

    let alias_foo = BaseRepoHarness::alias("foo");
    let alias_bar = BaseRepoHarness::alias("bar");
    let alias_baz = BaseRepoHarness::alias("baz");

    let foo = harness.create_root_dataset(&alias_foo).await;
    let bar = harness.create_root_dataset(&alias_bar).await;
    let baz = harness.create_root_dataset(&alias_baz).await;

    let pattern = odf::DatasetRefAnyPattern::from_str("f%").unwrap();
    let res: Vec<_> = get_local_datasets_stream(
        harness.dataset_registry(),
        vec![pattern],
        &DEFAULT_ACCOUNT_NAME,
    )
    .try_collect()
    .await
    .unwrap();

    assert_eq!(res, vec![foo.dataset_handle.as_any_ref()]);

    let pattern = odf::DatasetRefAnyPattern::from_str("b%").unwrap();
    let mut res: Vec<_> = get_local_datasets_stream(
        harness.dataset_registry(),
        vec![pattern],
        &DEFAULT_ACCOUNT_NAME,
    )
    .try_collect()
    .await
    .unwrap();
    DatasetFilteringHarness::sort_datasets_by_dataset_name(&mut res);

    assert_eq!(
        res,
        vec![
            bar.dataset_handle.as_any_ref(),
            baz.dataset_handle.as_any_ref()
        ]
    );

    let pattern = odf::DatasetRefAnyPattern::from_str("s%").unwrap();
    let res: Vec<_> = get_local_datasets_stream(
        harness.dataset_registry(),
        vec![pattern.clone()],
        &DEFAULT_ACCOUNT_NAME,
    )
    .try_collect()
    .await
    .unwrap();

    assert_eq!(res, vec![]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_get_local_datasets_stream_multi_tenant() {
    let harness = DatasetFilteringHarness::new(TenancyConfig::MultiTenant);

    let account_1 = odf::AccountName::new_unchecked("account1");
    let account_2 = odf::AccountName::new_unchecked("account2");

    let alias_foo = odf::DatasetAlias::new(
        Some(account_1.clone()),
        odf::DatasetName::new_unchecked("foo"),
    );
    let alias_bar = odf::DatasetAlias::new(
        Some(account_2.clone()),
        odf::DatasetName::new_unchecked("bar"),
    );
    let alias_baz = odf::DatasetAlias::new(
        Some(account_1.clone()),
        odf::DatasetName::new_unchecked("baz"),
    );

    let foo = harness.create_root_dataset(&alias_foo).await;
    let bar = harness.create_root_dataset(&alias_bar).await;
    let baz = harness.create_root_dataset(&alias_baz).await;

    let pattern = odf::DatasetRefAnyPattern::from_str("account1/f%").unwrap();
    let res: Vec<_> =
        get_local_datasets_stream(harness.dataset_registry(), vec![pattern], &account_1)
            .try_collect()
            .await
            .unwrap();

    assert_eq!(res, vec![foo.dataset_handle.as_any_ref()]);

    let pattern = odf::DatasetRefAnyPattern::from_str("account2/b%").unwrap();
    let res: Vec<_> =
        get_local_datasets_stream(harness.dataset_registry(), vec![pattern], &account_2)
            .try_collect()
            .await
            .unwrap();

    assert_eq!(res, vec![bar.dataset_handle.as_any_ref()]);

    let pattern = odf::DatasetRefAnyPattern::from_str("account1/b%").unwrap();
    let res: Vec<_> =
        get_local_datasets_stream(harness.dataset_registry(), vec![pattern], &account_1)
            .try_collect()
            .await
            .unwrap();

    assert_eq!(res, vec![baz.dataset_handle.as_any_ref()]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_find_readable_datasets_multi_tenant() {
    let harness = DatasetFilteringHarness::new(TenancyConfig::MultiTenant);
    for alias in [
        "alice/private.foo",
        "alice/public.foo",
        "bob/private.foo",
        "bob/public.bar",
        "bob/public.foo",
    ] {
        harness.create_root_dataset(&alias.parse().unwrap()).await;
    }
    let alice = DatasetFilteringHarness::user("alice");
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
        let found = harness.find_readable(principal, &patterns).await.unwrap();
        assert_eq!(found, expected, "{principal:?} {patterns:?}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_find_readable_datasets_single_tenant() {
    let harness = DatasetFilteringHarness::new(TenancyConfig::SingleTenant);
    harness
        .create_root_dataset(&"public.foo".parse().unwrap())
        .await;
    harness
        .create_root_dataset(&"public.bar".parse().unwrap())
        .await;
    let user = DatasetFilteringHarness::user(DEFAULT_ACCOUNT_NAME.as_str());

    for (pattern, expected) in [
        ("public.foo", vec!["public.foo"]),
        ("public.%", vec!["public.bar", "public.foo"]),
        ("missing%", vec![]),
    ] {
        assert_eq!(
            harness.find_readable(&user, &[pattern]).await.unwrap(),
            expected,
            "{pattern}"
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_find_readable_datasets_hides_unreadable_ones() {
    let harness = DatasetFilteringHarness::new(TenancyConfig::MultiTenant);
    let hidden = harness
        .create_root_dataset(&"bob/private.foo".parse().unwrap())
        .await
        .dataset_handle
        .id;
    let missing = odf::DatasetID::new_seeded_ed25519(b"missing");
    let alice = DatasetFilteringHarness::user("alice");

    for id in [hidden, missing] {
        let found = harness
            .find_datasets(&alice, &[&id.to_string()])
            .await
            .unwrap();
        assert_eq!(found.handles, []);
        assert_eq!(found.unreadable.ids, [id]);
        assert_matches!(found.unreadable.ensure_found(), Ok(()));
    }

    for alias in ["bob/private.foo", "bob/missing"] {
        let found = harness.find_datasets(&alice, &[alias]).await.unwrap();
        assert_eq!(found.handles, []);
        assert_matches!(
            found.unreadable.ensure_found(),
            Err(err) if err.dataset_ref == alias.parse().unwrap()
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseRepoHarness, base_repo_harness)]
struct DatasetFilteringHarness {
    base_repo_harness: BaseRepoHarness,
}

impl DatasetFilteringHarness {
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
    async fn find_datasets(
        &self,
        principal: &Principal,
        patterns: &[&str],
    ) -> Result<ReadableDatasets, InternalError> {
        let mut permission_checker = MockDatasetPermissionChecker::new();
        permission_checker
            .expect_filter_datasets_allowing()
            .returning(|principal, mut handles, _| {
                handles.retain(|handle| {
                    handle.alias.dataset_name.starts_with("public.")
                        || matches!(principal, Principal::User(user)
                            if handle.alias.account_name.as_ref() == Some(&user.name))
                });
                Ok(handles)
            });

        find_readable_datasets(
            self.dataset_registry(),
            &permission_checker,
            principal,
            *self.catalog().get_one::<TenancyConfig>().unwrap(),
            &patterns
                .iter()
                .map(|pattern| pattern.parse().unwrap())
                .collect::<Vec<_>>(),
        )
        .await
    }

    /// The sorted aliases of the datasets found
    async fn find_readable(
        &self,
        principal: &Principal,
        patterns: &[&str],
    ) -> Result<Vec<String>, InternalError> {
        let mut aliases = self
            .find_datasets(principal, patterns)
            .await?
            .handles
            .into_iter()
            .map(|handle| handle.alias.to_string())
            .collect::<Vec<_>>();
        aliases.sort();
        Ok(aliases)
    }

    fn sort_datasets_by_dataset_name(datasets: &mut [odf::DatasetRefAny]) {
        datasets.sort_by(|a, b| {
            a.as_local_ref(|_| false)
                .unwrap()
                .alias()
                .unwrap()
                .dataset_name
                .cmp(
                    &b.as_local_ref(|_| false)
                        .unwrap()
                        .alias()
                        .unwrap()
                        .dataset_name,
                )
        });
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

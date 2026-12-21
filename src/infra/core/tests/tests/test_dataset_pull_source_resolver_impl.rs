// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;
use std::sync::Arc;

use kamu::testing::BaseRepoHarness;
use kamu::*;
use kamu_accounts::CurrentAccountSubject;
use kamu_core::*;
use url::Url;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_dataset_without_pull_alias_has_no_source() {
    let harness = PullSourceHarness::new();
    let foo = harness.create_root("foo").await;
    harness
        .add_remote_alias(&foo, "repo/foo", RemoteAliasKind::Push)
        .await;

    assert_eq!(harness.find_pull_alias(&foo).await.unwrap(), None);
    assert_eq!(harness.resolve_pull_source(&foo).await.unwrap(), None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_url_pull_alias_is_the_source() {
    let harness = PullSourceHarness::new();
    let foo = harness.create_root("foo").await;
    harness
        .add_remote_alias(&foo, "https://example.com/foo", RemoteAliasKind::Pull)
        .await;

    assert_eq!(
        harness.find_pull_alias(&foo).await.unwrap(),
        Some(BaseRepoHarness::remote_ref("https://example.com/foo"))
    );
    assert_eq!(
        harness.resolve_pull_source(&foo).await.unwrap(),
        Some(DatasetPullSource {
            remote_ref: BaseRepoHarness::remote_ref("https://example.com/foo"),
            url: Url::parse("https://example.com/foo/").unwrap(),
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_repository_pull_alias_resolves_to_the_repository_url() {
    let harness = PullSourceHarness::new();
    harness.add_repository("repo", "https://example.com/repo/");
    let foo = harness.create_root("foo").await;
    harness
        .add_remote_alias(&foo, "repo/bar", RemoteAliasKind::Pull)
        .await;

    assert_eq!(
        harness.resolve_pull_source(&foo).await.unwrap(),
        Some(DatasetPullSource {
            remote_ref: BaseRepoHarness::remote_ref("repo/bar"),
            url: Url::parse("https://example.com/repo/bar/").unwrap(),
        })
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_pull_alias_in_unknown_repository_is_reported() {
    let harness = PullSourceHarness::new();
    let foo = harness.create_root("foo").await;
    harness
        .add_remote_alias(&foo, "missing/foo", RemoteAliasKind::Pull)
        .await;

    assert_matches!(
        harness.resolve_pull_source(&foo).await,
        Err(ResolvePullSourceError::RepositoryNotFound(_))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A flow builds its task inside a transaction, where no server may be asked
#[tokio::test]
async fn test_url_of_a_remote_resolves_without_calls_unless_the_account_is_unknown() {
    let harness = PullSourceHarness::new();
    harness.add_repository("folder", "https://example.com/folder/");
    harness.add_repository("node", "odf+https://node.example.com/");

    for (remote_ref, expected) in [
        ("https://example.com/foo", Some("https://example.com/foo/")),
        ("folder/bar", Some("https://example.com/folder/bar/")),
        (
            "node/alice/bar",
            Some("odf+https://node.example.com/alice/bar/"),
        ),
        ("node/bar", None),
    ] {
        assert_eq!(
            harness.resolve_url_without_calls(remote_ref).unwrap(),
            expected.map(|url| Url::parse(url).unwrap()),
            "{remote_ref}"
        );
    }
    assert_matches!(
        harness.resolve_url_without_calls("missing/foo"),
        Err(ResolveRemoteSourceError::RepositoryNotFound(_))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_several_pull_aliases_are_ambiguous() {
    let harness = PullSourceHarness::new();
    let foo = harness.create_root("foo").await;
    harness
        .add_remote_alias(&foo, "https://example.com/a", RemoteAliasKind::Pull)
        .await;
    harness
        .add_remote_alias(&foo, "https://example.com/b", RemoteAliasKind::Pull)
        .await;

    assert_matches!(
        harness.find_pull_alias(&foo).await,
        Err(FindPullAliasError::AmbiguousSource(_))
    );
    assert_matches!(
        harness.resolve_pull_source(&foo).await,
        Err(ResolvePullSourceError::AmbiguousSource(_))
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_any_pull_alias_is_a_pull_source() {
    let harness = PullSourceHarness::new();
    let unaliased = harness.create_root("unaliased").await;
    let pushed = harness.create_root("pushed").await;
    harness
        .add_remote_alias(&pushed, "https://example.com/pushed", RemoteAliasKind::Push)
        .await;
    let pulled = harness.create_root("pulled").await;
    harness
        .add_remote_alias(&pulled, "https://example.com/pulled", RemoteAliasKind::Pull)
        .await;
    let ambiguous = harness.create_root("ambiguous").await;
    harness
        .add_remote_alias(&ambiguous, "https://example.com/a", RemoteAliasKind::Pull)
        .await;
    harness
        .add_remote_alias(&ambiguous, "https://example.com/b", RemoteAliasKind::Pull)
        .await;

    assert!(!harness.has_pull_source(&unaliased).await);
    assert!(!harness.has_pull_source(&pushed).await);
    assert!(harness.has_pull_source(&pulled).await);
    assert!(harness.has_pull_source(&ambiguous).await);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_dataset_is_found_by_its_pull_alias() {
    let harness = PullSourceHarness::new();
    harness.create_root("foo").await;
    let bar = harness.create_root("bar").await;
    let baz = harness.create_root("baz").await;
    harness
        .add_remote_alias(&bar, "repo/bar", RemoteAliasKind::Pull)
        .await;
    harness
        .add_remote_alias(&baz, "repo/other", RemoteAliasKind::Pull)
        .await;

    assert_eq!(
        harness.find_dataset_by_pull_alias("repo/bar").await,
        Some(bar)
    );
    assert_eq!(
        harness.find_dataset_by_pull_alias("repo/other").await,
        Some(baz)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_no_dataset_is_found_by_unknown_or_push_alias() {
    let harness = PullSourceHarness::new();
    let foo = harness.create_root("foo").await;
    harness
        .add_remote_alias(&foo, "repo/foo", RemoteAliasKind::Push)
        .await;

    assert_eq!(harness.find_dataset_by_pull_alias("repo/foo").await, None);
    assert_eq!(harness.find_dataset_by_pull_alias("repo/bar").await, None);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[tokio::test]
async fn test_dataset_of_another_account_is_not_found_by_its_pull_alias() {
    let harness = PullSourceHarness::multi_tenant("bob");
    let alice_foo = harness.create_root_owned_by("alice", "foo").await;
    harness
        .add_remote_alias(
            &alice_foo,
            "odf+https://example.com/foo",
            RemoteAliasKind::Pull,
        )
        .await;
    let bob_bar = harness.create_root_owned_by("bob", "bar").await;
    harness
        .add_remote_alias(
            &bob_bar,
            "odf+https://example.com/bar",
            RemoteAliasKind::Pull,
        )
        .await;

    assert_eq!(
        harness
            .find_dataset_by_pull_alias("odf+https://example.com/foo")
            .await,
        None
    );
    assert_eq!(
        harness
            .find_dataset_by_pull_alias("odf+https://example.com/bar")
            .await,
        Some(bob_bar)
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[oop::extend(BaseRepoHarness, base_repo_harness)]
struct PullSourceHarness {
    base_repo_harness: BaseRepoHarness,
    remote_repo_registry: Arc<dyn RemoteRepositoryRegistry>,
    remote_dataset_url_resolver: Arc<dyn RemoteDatasetUrlResolver>,
    pull_source_resolver: Arc<dyn DatasetPullSourceResolver>,
}

impl PullSourceHarness {
    fn new() -> Self {
        Self::with_base(
            BaseRepoHarness::builder()
                .tenancy_config(TenancyConfig::SingleTenant)
                .build(),
        )
    }

    fn multi_tenant(account_name: &str) -> Self {
        Self::with_base(
            BaseRepoHarness::builder()
                .tenancy_config(TenancyConfig::MultiTenant)
                .current_account_subject(CurrentAccountSubject::new_test_with(&account_name))
                .build(),
        )
    }

    fn with_base(base_repo_harness: BaseRepoHarness) -> Self {
        let repos_dir = base_repo_harness.temp_dir_path().join("repos");
        std::fs::create_dir(&repos_dir).unwrap();

        let catalog = dill::CatalogBuilder::new_chained(base_repo_harness.catalog())
            .add::<RemoteRepositoryRegistryImpl>()
            .add_value(RemoteReposDir::new(repos_dir))
            .add::<RemoteAliasesRegistryImpl>()
            .add::<RemoteAliasResolverImpl>()
            .add::<RemoteDatasetUrlResolverImpl>()
            .add::<odf::dataset::DummyOdfServerAccessTokenResolver>()
            .add::<DatasetPullSourceResolverImpl>()
            .build();

        Self {
            base_repo_harness,
            remote_repo_registry: catalog.get_one().unwrap(),
            remote_dataset_url_resolver: catalog.get_one().unwrap(),
            pull_source_resolver: catalog.get_one().unwrap(),
        }
    }

    async fn create_root_owned_by(&self, account_name: &str, name: &str) -> odf::DatasetHandle {
        self.base_repo_harness
            .create_root_dataset(&odf::DatasetAlias::new(
                Some(odf::AccountName::new_unchecked(account_name)),
                odf::DatasetName::new_unchecked(name),
            ))
            .await
            .handle
    }

    fn add_repository(&self, name: &str, url: &str) {
        self.remote_repo_registry
            .add_repository(
                &odf::RepoName::new_unchecked(name),
                Url::parse(url).unwrap(),
            )
            .unwrap();
    }

    async fn has_pull_source(&self, target: &odf::DatasetHandle) -> bool {
        self.pull_source_resolver
            .has_pull_source(target)
            .await
            .unwrap()
    }

    async fn find_pull_alias(
        &self,
        target: &odf::DatasetHandle,
    ) -> Result<Option<odf::DatasetRefRemote>, FindPullAliasError> {
        self.pull_source_resolver.find_pull_alias(target).await
    }

    async fn resolve_pull_source(
        &self,
        target: &odf::DatasetHandle,
    ) -> Result<Option<DatasetPullSource>, ResolvePullSourceError> {
        self.pull_source_resolver.resolve_pull_source(target).await
    }

    fn resolve_url_without_calls(
        &self,
        remote_ref: &str,
    ) -> Result<Option<Url>, ResolveRemoteSourceError> {
        self.remote_dataset_url_resolver
            .resolve_dataset_url_without_calls(&BaseRepoHarness::remote_ref(remote_ref))
    }

    async fn find_dataset_by_pull_alias(&self, alias: &str) -> Option<odf::DatasetHandle> {
        self.pull_source_resolver
            .find_dataset_by_pull_alias(&BaseRepoHarness::remote_ref(alias))
            .await
            .unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

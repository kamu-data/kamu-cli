// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;

use database_common::testing::{
    RacingTransactionOutcome,
    in_committed_transaction,
    race_transactions,
};
use dill::Catalog;
use itertools::{assert_equal, sorted};
use kamu_accounts::AccountRepository;
use kamu_datasets::*;

use crate::helpers::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_crud_single_dependency(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;
    let entry_foo = new_dataset_entry_with(&account, "foo", odf::DatasetKind::Root);
    let entry_bar = new_dataset_entry_with(&account, "bar", odf::DatasetKind::Derivative);

    for entry in [&entry_foo, &entry_bar] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    assert_matches!(
        dataset_dependency_repo.stores_any_dependencies().await,
        Ok(false)
    );

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_bar.handle.did, &[&entry_foo.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    assert_matches!(
        dataset_dependency_repo.stores_any_dependencies().await,
        Ok(true)
    );

    use futures::TryStreamExt;
    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_eq!(
        dependencies,
        vec![DatasetDependencies {
            downstream_dataset_id: entry_bar.handle.did,
            upstream_dataset_ids: vec![entry_foo.handle.did]
        }]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_several_unrelated_dependencies(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;
    let entry_alpha = new_dataset_entry_with(&account, "alpha", odf::DatasetKind::Root);
    let entry_beta = new_dataset_entry_with(&account, "beta", odf::DatasetKind::Derivative);

    let entry_phi = new_dataset_entry_with(&account, "phi", odf::DatasetKind::Root);
    let entry_ksi = new_dataset_entry_with(&account, "ksi", odf::DatasetKind::Derivative);

    for entry in [&entry_alpha, &entry_beta, &entry_phi, &entry_ksi] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_beta.handle.did, &[&entry_alpha.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_ksi.handle.did, &[&entry_phi.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    use futures::TryStreamExt;
    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_equal(
        sorted(dependencies),
        sorted(vec![
            DatasetDependencies {
                downstream_dataset_id: entry_beta.handle.did,
                upstream_dataset_ids: vec![entry_alpha.handle.did],
            },
            DatasetDependencies {
                downstream_dataset_id: entry_ksi.handle.did,
                upstream_dataset_ids: vec![entry_phi.handle.did],
            },
        ]),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_dependency_chain(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;
    let entry_foo = new_dataset_entry_with(&account, "foo", odf::DatasetKind::Root);
    let entry_bar = new_dataset_entry_with(&account, "bar", odf::DatasetKind::Derivative);
    let entry_baz = new_dataset_entry_with(&account, "baz", odf::DatasetKind::Derivative);

    for entry in [&entry_foo, &entry_bar, &entry_baz] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_bar.handle.did, &[&entry_foo.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_baz.handle.did, &[&entry_bar.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    use futures::TryStreamExt;
    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_equal(
        sorted(dependencies),
        sorted(vec![
            DatasetDependencies {
                downstream_dataset_id: entry_bar.handle.did.clone(),
                upstream_dataset_ids: vec![entry_foo.handle.did],
            },
            DatasetDependencies {
                downstream_dataset_id: entry_baz.handle.did,
                upstream_dataset_ids: vec![entry_bar.handle.did],
            },
        ]),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_dependency_fanins(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;

    let entry_a = new_dataset_entry_with(&account, "a", odf::DatasetKind::Root);
    let entry_b = new_dataset_entry_with(&account, "b", odf::DatasetKind::Root);
    let entry_c = new_dataset_entry_with(&account, "c", odf::DatasetKind::Root);
    let entry_d = new_dataset_entry_with(&account, "d", odf::DatasetKind::Root);
    let entry_e = new_dataset_entry_with(&account, "e", odf::DatasetKind::Root);
    let entry_abc = new_dataset_entry_with(&account, "abc", odf::DatasetKind::Derivative);
    let entry_de = new_dataset_entry_with(&account, "de", odf::DatasetKind::Derivative);
    let entry_abc_de = new_dataset_entry_with(&account, "abc-de", odf::DatasetKind::Derivative);

    for entry in [
        &entry_a,
        &entry_b,
        &entry_c,
        &entry_d,
        &entry_e,
        &entry_abc,
        &entry_de,
        &entry_abc_de,
    ] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(
            &entry_abc.handle.did,
            &[
                &entry_a.handle.did,
                &entry_b.handle.did,
                &entry_c.handle.did,
            ],
        )
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(
            &entry_de.handle.did,
            &[&entry_d.handle.did, &entry_e.handle.did],
        )
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(
            &entry_abc_de.handle.did,
            &[&entry_abc.handle.did, &entry_de.handle.did],
        )
        .await;
    assert_matches!(res, Ok(()));

    use futures::TryStreamExt;
    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_equal(
        sorted(dependencies),
        sorted(vec![
            DatasetDependencies {
                downstream_dataset_id: entry_abc.handle.did.clone(),
                upstream_dataset_ids: sorted(vec![
                    entry_a.handle.did,
                    entry_b.handle.did,
                    entry_c.handle.did,
                ])
                .collect(),
            },
            DatasetDependencies {
                downstream_dataset_id: entry_de.handle.did.clone(),
                upstream_dataset_ids: sorted(vec![entry_d.handle.did, entry_e.handle.did])
                    .collect(),
            },
            DatasetDependencies {
                downstream_dataset_id: entry_abc_de.handle.did,
                upstream_dataset_ids: sorted(vec![entry_abc.handle.did, entry_de.handle.did])
                    .collect(),
            },
        ]),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_dependency_fanouts(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;

    let entry_a = new_dataset_entry_with(&account, "a", odf::DatasetKind::Root);
    let entry_a1 = new_dataset_entry_with(&account, "a1", odf::DatasetKind::Derivative);
    let entry_a2 = new_dataset_entry_with(&account, "a2", odf::DatasetKind::Derivative);
    let entry_a1_1 = new_dataset_entry_with(&account, "a1_1", odf::DatasetKind::Derivative);
    let entry_a1_2 = new_dataset_entry_with(&account, "a1_2", odf::DatasetKind::Derivative);
    let entry_a2_1 = new_dataset_entry_with(&account, "a2_1", odf::DatasetKind::Derivative);
    let entry_a2_2 = new_dataset_entry_with(&account, "a2_2", odf::DatasetKind::Derivative);

    for entry in [
        &entry_a,
        &entry_a1,
        &entry_a2,
        &entry_a1_1,
        &entry_a1_2,
        &entry_a2_1,
        &entry_a2_2,
    ] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_a1.handle.did, &[&entry_a.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_a2.handle.did, &[&entry_a.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_a1_1.handle.did, &[&entry_a1.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_a1_2.handle.did, &[&entry_a1.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_a2_1.handle.did, &[&entry_a2.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_a2_2.handle.did, &[&entry_a2.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    use futures::TryStreamExt;
    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_equal(
        sorted(dependencies),
        sorted(vec![
            DatasetDependencies {
                downstream_dataset_id: entry_a1.handle.did.clone(),
                upstream_dataset_ids: vec![entry_a.handle.did.clone()],
            },
            DatasetDependencies {
                downstream_dataset_id: entry_a2.handle.did.clone(),
                upstream_dataset_ids: vec![entry_a.handle.did],
            },
            DatasetDependencies {
                downstream_dataset_id: entry_a1_1.handle.did,
                upstream_dataset_ids: vec![entry_a1.handle.did.clone()],
            },
            DatasetDependencies {
                downstream_dataset_id: entry_a1_2.handle.did,
                upstream_dataset_ids: vec![entry_a1.handle.did],
            },
            DatasetDependencies {
                downstream_dataset_id: entry_a2_1.handle.did,
                upstream_dataset_ids: vec![entry_a2.handle.did.clone()],
            },
            DatasetDependencies {
                downstream_dataset_id: entry_a2_2.handle.did,
                upstream_dataset_ids: vec![entry_a2.handle.did],
            },
        ]),
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_add_duplicate_dependency(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;

    let entry_foo = new_dataset_entry_with(&account, "foo", odf::DatasetKind::Root);
    let entry_bar = new_dataset_entry_with(&account, "bar", odf::DatasetKind::Derivative);

    for entry in [&entry_foo, &entry_bar] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_bar.handle.did, &[&entry_foo.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_bar.handle.did, &[&entry_foo.handle.did])
        .await;
    assert_matches!(
        res,
        Err(AddDependenciesError::Duplicate(
            AddDependencyDuplicateError {
                downstream_dataset_id
            }
        )) if downstream_dataset_id == entry_bar.handle.did
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_add_dependency_twice_in_one_request(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;

    let entry_foo = new_dataset_entry_with(&account, "foo", odf::DatasetKind::Root);
    let entry_bar = new_dataset_entry_with(&account, "bar", odf::DatasetKind::Derivative);

    for entry in [&entry_foo, &entry_bar] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(
            &entry_bar.handle.did,
            &[&entry_foo.handle.did, &entry_foo.handle.did],
        )
        .await;
    assert_matches!(
        res,
        Err(AddDependenciesError::Duplicate(
            AddDependencyDuplicateError {
                downstream_dataset_id
            }
        )) if downstream_dataset_id == entry_bar.handle.did
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_remove_dependency(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;

    let entry_foo = new_dataset_entry_with(&account, "foo", odf::DatasetKind::Root);
    let entry_bar = new_dataset_entry_with(&account, "bar", odf::DatasetKind::Root);
    let entry_baz = new_dataset_entry_with(&account, "baz", odf::DatasetKind::Derivative);

    for entry in [&entry_foo, &entry_bar, &entry_baz] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(
            &entry_baz.handle.did,
            &[&entry_foo.handle.did, &entry_bar.handle.did],
        )
        .await;
    assert_matches!(res, Ok(()));

    use futures::TryStreamExt;
    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_equal(
        dependencies,
        vec![DatasetDependencies {
            downstream_dataset_id: entry_baz.handle.did.clone(),
            upstream_dataset_ids: sorted(vec![
                entry_foo.handle.did.clone(),
                entry_bar.handle.did.clone(),
            ])
            .collect(),
        }],
    );

    let res = dataset_dependency_repo
        .remove_upstream_dependencies(&entry_baz.handle.did, &[&entry_foo.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_equal(
        dependencies,
        vec![DatasetDependencies {
            downstream_dataset_id: entry_baz.handle.did.clone(),
            upstream_dataset_ids: vec![entry_bar.handle.did.clone()],
        }],
    );

    let res = dataset_dependency_repo
        .remove_upstream_dependencies(&entry_baz.handle.did, &[&entry_bar.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_eq!(dependencies, []);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_remove_missing_dependency(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;

    let entry_foo = new_dataset_entry_with(&account, "foo", odf::DatasetKind::Root);
    let entry_bar = new_dataset_entry_with(&account, "bar", odf::DatasetKind::Derivative);
    let entry_baz = new_dataset_entry_with(&account, "baz", odf::DatasetKind::Derivative);

    for entry in [&entry_foo, &entry_bar, &entry_baz] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_bar.handle.did, &[&entry_foo.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .remove_upstream_dependencies(&entry_baz.handle.did, &[&entry_foo.handle.did])
        .await;
    assert_matches!(res, Err(RemoveDependenciesError::NotFound(RemoveDependencyMissingError {
        downstream_dataset_id
    })) if downstream_dataset_id == entry_baz.handle.did);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_remove_all_dataset_dependencies(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;

    let entry_foo = new_dataset_entry_with(&account, "foo", odf::DatasetKind::Root);
    let entry_bar = new_dataset_entry_with(&account, "bar", odf::DatasetKind::Derivative);
    let entry_baz = new_dataset_entry_with(&account, "baz", odf::DatasetKind::Derivative);

    for entry in [&entry_foo, &entry_bar, &entry_baz] {
        dataset_entry_repo.save_dataset_entry(entry).await.unwrap();
    }

    let res = dataset_dependency_repo
        .add_upstream_dependencies(&entry_bar.handle.did, &[&entry_foo.handle.did])
        .await;
    assert_matches!(res, Ok(()));

    let res = dataset_dependency_repo
        .add_upstream_dependencies(
            &entry_baz.handle.did,
            &[&entry_foo.handle.did, &entry_bar.handle.did],
        )
        .await;
    assert_matches!(res, Ok(()));

    use futures::TryStreamExt;
    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_equal(
        sorted(dependencies),
        sorted(vec![
            DatasetDependencies {
                downstream_dataset_id: entry_bar.handle.did.clone(),
                upstream_dataset_ids: vec![entry_foo.handle.did.clone()],
            },
            DatasetDependencies {
                downstream_dataset_id: entry_baz.handle.did.clone(),
                upstream_dataset_ids: sorted(vec![
                    entry_foo.handle.did.clone(),
                    entry_bar.handle.did.clone(),
                ])
                .collect(),
            },
        ]),
    );

    /////

    let res = dataset_entry_repo
        .delete_dataset_entry(&entry_foo.handle.did)
        .await;
    assert_matches!(res, Ok(()));

    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_equal(
        dependencies,
        vec![DatasetDependencies {
            downstream_dataset_id: entry_baz.handle.did.clone(),
            upstream_dataset_ids: vec![entry_bar.handle.did.clone()],
        }],
    );

    /////

    let res = dataset_entry_repo
        .delete_dataset_entry(&entry_baz.handle.did)
        .await;
    assert_matches!(res, Ok(()));

    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_eq!(dependencies, []);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_remove_orphan_dependencies(catalog: &Catalog) {
    let account_repo = catalog.get_one::<dyn AccountRepository>().unwrap();
    let dataset_entry_repo = catalog.get_one::<dyn DatasetEntryRepository>().unwrap();
    let dataset_dependency_repo = catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap();

    let account = new_account(&account_repo).await;

    let entry_foo = new_dataset_entry_with(&account, "foo", odf::DatasetKind::Root);
    dataset_entry_repo
        .save_dataset_entry(&entry_foo)
        .await
        .unwrap();

    let res = dataset_entry_repo
        .delete_dataset_entry(&entry_foo.handle.did)
        .await;
    assert_matches!(res, Ok(()));

    use futures::TryStreamExt;
    let dependencies: Vec<_> = dataset_dependency_repo
        .list_all_dependencies()
        .try_collect()
        .await
        .unwrap();

    assert_eq!(dependencies, []);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Two transactions add the same edge: the one that commits first adds it, the
/// other never commits
pub async fn test_add_same_dependency_in_concurrent_transactions(catalog: &Catalog) {
    let (_, entries) = init_committed_entries(
        catalog,
        &[
            ("foo", odf::DatasetKind::Root),
            ("bar", odf::DatasetKind::Derivative),
        ],
    )
    .await;
    let (foo, bar) = (entries[0].handle.did.clone(), entries[1].handle.did.clone());

    let outcome = race_dependency_additions(catalog, &bar, &foo, &foo).await;

    assert_matches!(
        outcome,
        RacingTransactionOutcome::FailedAtWrite(AddDependenciesError::Duplicate(_))
            | RacingTransactionOutcome::FailedAtCommit(_)
    );
    pretty_assertions::assert_eq!(
        committed_dependencies(catalog).await,
        vec![DatasetDependencies {
            downstream_dataset_id: bar,
            upstream_dataset_ids: vec![foo],
        }]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Two transactions add different upstreams of one dataset: both commit
pub async fn test_add_different_dependencies_in_concurrent_transactions(catalog: &Catalog) {
    let (_, entries) = init_committed_entries(
        catalog,
        &[
            ("foo", odf::DatasetKind::Root),
            ("baz", odf::DatasetKind::Root),
            ("bar", odf::DatasetKind::Derivative),
        ],
    )
    .await;
    let (foo, baz, bar) = (
        entries[0].handle.did.clone(),
        entries[1].handle.did.clone(),
        entries[2].handle.did.clone(),
    );

    let outcome = race_dependency_additions(catalog, &bar, &foo, &baz).await;

    assert_matches!(outcome, RacingTransactionOutcome::Committed);
    pretty_assertions::assert_eq!(
        committed_dependencies(catalog).await,
        vec![DatasetDependencies {
            downstream_dataset_id: bar,
            upstream_dataset_ids: sorted([foo, baz]).collect(),
        }]
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

async fn race_dependency_additions(
    catalog: &Catalog,
    downstream: &odf::DatasetID,
    first_upstream: &odf::DatasetID,
    second_upstream: &odf::DatasetID,
) -> RacingTransactionOutcome<AddDependenciesError> {
    let second_downstream = downstream.clone();
    let second_upstream = second_upstream.clone();

    race_transactions(
        catalog,
        |catalog| async move {
            add_dependency(&catalog, downstream, first_upstream)
                .await
                .unwrap();
        },
        move |catalog| async move {
            add_dependency(&catalog, &second_downstream, &second_upstream).await
        },
    )
    .await
}

async fn add_dependency(
    catalog: &Catalog,
    downstream: &odf::DatasetID,
    upstream: &odf::DatasetID,
) -> Result<(), AddDependenciesError> {
    catalog
        .get_one::<dyn DatasetDependencyRepository>()
        .unwrap()
        .add_upstream_dependencies(downstream, &[upstream])
        .await
}

/// Each downstream with its upstreams in ID order
async fn committed_dependencies(catalog: &Catalog) -> Vec<DatasetDependencies> {
    use futures::TryStreamExt;

    in_committed_transaction(catalog, |catalog| async move {
        let dependencies: Vec<DatasetDependencies> = catalog
            .get_one::<dyn DatasetDependencyRepository>()
            .unwrap()
            .list_all_dependencies()
            .try_collect()
            .await
            .unwrap();

        dependencies
            .into_iter()
            .map(|d| DatasetDependencies {
                downstream_dataset_id: d.downstream_dataset_id,
                upstream_dataset_ids: sorted(d.upstream_dataset_ids).collect(),
            })
            .collect()
    })
    .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

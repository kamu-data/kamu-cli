// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::assert_matches;

use chrono::{SubsecRound, TimeDelta, Utc};
use database_common::testing::{in_committed_transaction, in_rolled_back_transaction};
use dill::Catalog;
use kamu_configuration::{
    ReplaceProjectionEntriesError,
    SecretSetEntry,
    SecretSetProjectionRepository,
    SecretSetResource,
    SecretSetSpec,
};
use kamu_resources::{
    ResourceHeaders,
    ResourceHeadersExt,
    ResourceID,
    ResourcePurgeDeadline,
    ResourceRepository,
    ResourceSchemaProvider,
    ResourceSnapshot,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn make_entry(key: &str, value: &[u8]) -> SecretSetEntry {
    let now = Utc::now();

    SecretSetEntry {
        entry_id: uuid::Uuid::new_v4(),
        account_id: odf::AccountID::new_seeded_ed25519(b"test-account"),
        key: key.to_string(),
        value: value.to_vec(),
        secret_nonce: vec![0u8; 12],
        created_at: now,
        updated_at: now,
    }
}

async fn make_secret_set_resource(catalog: &Catalog) -> ResourceID {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let secret_set_id = ResourceID::new(uuid::Uuid::new_v4());

    let account_handle = odf::ResourceOwnerHandle::new_user_seeded("test-account");

    repo.create_resource(&ResourceSnapshot {
        id: secret_set_id,
        schema: SecretSetResource::type_uri().cheap_clone(),
        headers: ResourceHeaders::simple(
            Utc::now(),
            secret_set_id,
            account_handle,
            &secret_set_id.to_string(),
        ),
        spec: serde_json::to_value(SecretSetSpec::new(odf::metadata::config::SecretSetSpec {
            secrets: odf::metadata::config::Secrets {
                entries: [(
                    "PLACEHOLDER".to_string(),
                    odf::metadata::config::Secret {
                        value: "placeholder".to_string(),
                        content_encoding: None,
                    },
                )]
                .into(),
            },
        }))
        .unwrap(),
        status: None,
        last_event_id: None,
    })
    .await
    .unwrap();

    secret_set_id
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Claims the resources for a purge and purges them, as the purger does
async fn purge_resources(catalog: &Catalog, ids: &[ResourceID]) {
    let repo = catalog.get_one::<dyn ResourceRepository>().unwrap();
    let now = Utc::now();
    let deadlines = ids
        .iter()
        .map(|id| ResourcePurgeDeadline {
            id: *id,
            purge_at: now - TimeDelta::hours(1),
        })
        .collect::<Vec<_>>();
    repo.set_purge_deadlines(&deadlines).await.unwrap();

    let claimed = repo.claim_resources_for_purge(ids, now).await.unwrap();
    assert_eq!(claimed.len(), ids.len());
    repo.purge_resources(&claimed).await.unwrap();
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The entries of a generation, read in a transaction of their own
async fn committed_entries(
    catalog: &Catalog,
    resource_id: ResourceID,
    resource_generation: u64,
) -> Vec<SecretSetEntry> {
    in_committed_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn SecretSetProjectionRepository>()
            .unwrap()
            .get_entries(&resource_id, resource_generation)
            .await
            .unwrap()
    })
    .await
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_entries_empty_initially(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    let entries = repo.get_entries(&resource_id, 0).await.unwrap();
    assert_eq!(entries, []);

    let entry = repo.find_entry(&resource_id, 0, "key").await.unwrap();
    assert!(entry.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_replace_and_get_entries(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    let entries = vec![
        make_entry("ALPHA", b"val-a"),
        make_entry("BETA", b"val-b"),
        make_entry("GAMMA", b"val-c"),
    ];

    repo.replace_entries(&resource_id, 1, &entries)
        .await
        .unwrap();

    let stored = repo.get_entries(&resource_id, 1).await.unwrap();
    assert_eq!(3, stored.len());

    let keys: Vec<&str> = stored.iter().map(|e| e.key.as_str()).collect();
    assert!(keys.contains(&"ALPHA"));
    assert!(keys.contains(&"BETA"));
    assert!(keys.contains(&"GAMMA"));

    assert_eq!(
        stored.iter().find(|e| e.key == "ALPHA").unwrap().value,
        b"val-a"
    );
    assert_eq!(
        stored.iter().find(|e| e.key == "BETA").unwrap().value,
        b"val-b"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_find_entry_by_key(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    repo.replace_entries(
        &resource_id,
        1,
        &[
            make_entry("DB_HOST", b"localhost"),
            make_entry("DB_PORT", b"5432"),
        ],
    )
    .await
    .unwrap();

    let found = repo.find_entry(&resource_id, 1, "DB_HOST").await.unwrap();
    assert!(found.is_some());
    assert_eq!(found.unwrap().value, b"localhost");

    let missing = repo
        .find_entry(&resource_id, 1, "nonexistent")
        .await
        .unwrap();
    assert!(missing.is_none());
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_entries_isolated_by_resource(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_a = make_secret_set_resource(catalog).await;
    let resource_b = make_secret_set_resource(catalog).await;

    repo.replace_entries(&resource_a, 1, &[make_entry("KEY", b"from-a")])
        .await
        .unwrap();
    repo.replace_entries(&resource_b, 1, &[make_entry("KEY", b"from-b")])
        .await
        .unwrap();

    let entries_a = repo.get_entries(&resource_a, 1).await.unwrap();
    assert_eq!(1, entries_a.len());
    assert_eq!(entries_a[0].value, b"from-a");

    let entries_b = repo.get_entries(&resource_b, 1).await.unwrap();
    assert_eq!(1, entries_b.len());
    assert_eq!(entries_b[0].value, b"from-b");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_entries_isolated_by_generation(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    repo.replace_entries(&resource_id, 1, &[make_entry("KEY", b"gen1")])
        .await
        .unwrap();
    repo.replace_entries(&resource_id, 2, &[make_entry("KEY", b"gen2")])
        .await
        .unwrap();

    let gen1 = repo.get_entries(&resource_id, 1).await.unwrap();
    assert_eq!(1, gen1.len());
    assert_eq!(gen1[0].value, b"gen1");

    let gen2 = repo.get_entries(&resource_id, 2).await.unwrap();
    assert_eq!(1, gen2.len());
    assert_eq!(gen2[0].value, b"gen2");

    // Generation 3 has no entries
    let gen3 = repo.get_entries(&resource_id, 3).await.unwrap();
    assert_eq!(gen3, []);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_get_latest_entries_before_generation(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    repo.replace_entries(&resource_id, 1, &[make_entry("KEY", b"gen1")])
        .await
        .unwrap();
    repo.replace_entries(&resource_id, 3, &[make_entry("KEY", b"gen3")])
        .await
        .unwrap();

    let latest_before_3 = repo
        .get_latest_entries_before_generation(&resource_id, 3)
        .await
        .unwrap();
    assert_eq!(1, latest_before_3.len());
    assert_eq!(latest_before_3[0].value, b"gen1");

    let latest_before_4 = repo
        .get_latest_entries_before_generation(&resource_id, 4)
        .await
        .unwrap();
    assert_eq!(1, latest_before_4.len());
    assert_eq!(latest_before_4[0].value, b"gen3");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_replace_entries_concurrent_modification(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    repo.replace_entries(&resource_id, 1, &[make_entry("KEY", b"value")])
        .await
        .unwrap();

    // Replacing the same (resource_id, generation) again must fail
    let result = repo
        .replace_entries(&resource_id, 1, &[make_entry("KEY", b"other")])
        .await;
    assert_matches!(
        result,
        Err(ReplaceProjectionEntriesError::ConcurrentModification(_)),
        "expected ConcurrentModification, got {result:?}"
    );
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_cleanup_entries_before_generation(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    repo.replace_entries(&resource_id, 1, &[make_entry("K", b"gen1")])
        .await
        .unwrap();
    repo.replace_entries(&resource_id, 2, &[make_entry("K", b"gen2")])
        .await
        .unwrap();
    repo.replace_entries(&resource_id, 3, &[make_entry("K", b"gen3")])
        .await
        .unwrap();

    // Cleanup entries with generation < 3 (i.e. gens 1 and 2 are removed)
    repo.cleanup_entries_before_generation(&resource_id, 3)
        .await
        .unwrap();

    assert_eq!(repo.get_entries(&resource_id, 1).await.unwrap(), []);
    assert_eq!(repo.get_entries(&resource_id, 2).await.unwrap(), []);

    let surviving = repo.get_entries(&resource_id, 3).await.unwrap();
    assert_eq!(1, surviving.len());
    assert_eq!(surviving[0].value, b"gen3");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_cleanup_does_not_affect_other_resources(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_a = make_secret_set_resource(catalog).await;
    let resource_b = make_secret_set_resource(catalog).await;

    repo.replace_entries(&resource_a, 1, &[make_entry("K", b"a-gen1")])
        .await
        .unwrap();
    repo.replace_entries(&resource_b, 1, &[make_entry("K", b"b-gen1")])
        .await
        .unwrap();

    // Cleanup resource_a's old generations – must not touch resource_b
    repo.cleanup_entries_before_generation(&resource_a, 2)
        .await
        .unwrap();

    assert_eq!(repo.get_entries(&resource_a, 1).await.unwrap(), []);

    let b_entries = repo.get_entries(&resource_b, 1).await.unwrap();
    assert_eq!(1, b_entries.len());
    assert_eq!(b_entries[0].value, b"b-gen1");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_replace_preserves_stable_identity_and_creation_time(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    let original = SecretSetEntry {
        entry_id: uuid::Uuid::new_v4(),
        account_id: odf::AccountID::new_seeded_ed25519(b"test-account"),
        key: "shared".to_string(),
        value: b"v1".to_vec(),
        secret_nonce: vec![1u8; 12],
        created_at: Utc::now().round_subsecs(6),
        updated_at: Utc::now().round_subsecs(6),
    };

    repo.replace_entries(&resource_id, 1, std::slice::from_ref(&original))
        .await
        .unwrap();

    let replacement = SecretSetEntry {
        value: b"v2".to_vec(),
        secret_nonce: vec![2u8; 12],
        updated_at: Utc::now().round_subsecs(6),
        ..original.clone()
    };

    repo.replace_entries(&resource_id, 2, std::slice::from_ref(&replacement))
        .await
        .unwrap();

    let stored = repo
        .find_entry(&resource_id, 2, "shared")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.entry_id, original.entry_id);
    assert_eq!(stored.created_at, original.created_at);
    assert_eq!(stored.updated_at, replacement.updated_at);
    assert_eq!(stored.value, b"v2");
    assert_eq!(stored.secret_nonce, vec![2u8; 12]);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_get_latest_entries(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_id = make_secret_set_resource(catalog).await;

    repo.replace_entries(&resource_id, 1, &[make_entry("KEY", b"gen1")])
        .await
        .unwrap();
    repo.replace_entries(&resource_id, 3, &[make_entry("KEY", b"gen3")])
        .await
        .unwrap();

    // Empty resource returns empty vec
    let empty_resource = make_secret_set_resource(catalog).await;
    let empty_latest = repo.get_latest_entries(&empty_resource).await.unwrap();
    assert_eq!(empty_latest, []);
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_delete_all_entries(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let resource_a = make_secret_set_resource(catalog).await;
    let resource_b = make_secret_set_resource(catalog).await;
    let resource_c = make_secret_set_resource(catalog).await;

    repo.replace_entries(&resource_a, 1, &[make_entry("K1", b"a-gen1")])
        .await
        .unwrap();
    repo.replace_entries(&resource_a, 2, &[make_entry("K1", b"a-gen2")])
        .await
        .unwrap();
    repo.replace_entries(&resource_a, 3, &[make_entry("K1", b"a-gen3")])
        .await
        .unwrap();
    repo.replace_entries(&resource_b, 1, &[make_entry("K1", b"b-gen1")])
        .await
        .unwrap();
    repo.replace_entries(&resource_c, 1, &[make_entry("K1", b"c-gen1")])
        .await
        .unwrap();

    // Delete both resource_a and resource_b in a single call
    repo.delete_all_entries(&[resource_a, resource_b])
        .await
        .unwrap();

    assert_eq!(repo.get_entries(&resource_a, 1).await.unwrap(), []);
    assert_eq!(repo.get_entries(&resource_a, 2).await.unwrap(), []);
    assert_eq!(repo.get_entries(&resource_a, 3).await.unwrap(), []);
    assert_eq!(repo.get_entries(&resource_b, 1).await.unwrap(), []);

    let c_entries = repo.get_entries(&resource_c, 1).await.unwrap();
    assert_eq!(1, c_entries.len());
    assert_eq!(c_entries[0].value, b"c-gen1");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_purging_the_resource_removes_its_entries(catalog: &Catalog) {
    let repo = catalog
        .get_one::<dyn SecretSetProjectionRepository>()
        .unwrap();
    let purged = make_secret_set_resource(catalog).await;
    let kept = make_secret_set_resource(catalog).await;

    repo.replace_entries(&purged, 0, &[make_entry("K1", b"gen0")])
        .await
        .unwrap();
    repo.replace_entries(&purged, 1, &[make_entry("K1", b"gen1")])
        .await
        .unwrap();
    repo.replace_entries(&kept, 0, &[make_entry("K1", b"kept")])
        .await
        .unwrap();

    assert_eq!(repo.get_latest_entries(&purged).await.unwrap().len(), 1);

    purge_resources(catalog, &[purged]).await;

    assert_eq!(repo.get_entries(&purged, 0).await.unwrap(), []);
    assert_eq!(repo.get_entries(&purged, 1).await.unwrap(), []);
    assert_eq!(repo.get_latest_entries(&purged).await.unwrap(), []);

    let kept_entries = repo.get_latest_entries(&kept).await.unwrap();
    assert_eq!(1, kept_entries.len());
    assert_eq!(kept_entries[0].value, b"kept");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_rolled_back_delete_all_entries_keeps_entries(catalog: &Catalog) {
    let resource_id = in_committed_transaction(catalog, |catalog| async move {
        let resource_id = make_secret_set_resource(&catalog).await;
        catalog
            .get_one::<dyn SecretSetProjectionRepository>()
            .unwrap()
            .replace_entries(&resource_id, 1, &[make_entry("K1", b"gen1")])
            .await
            .unwrap();
        resource_id
    })
    .await;

    in_rolled_back_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn SecretSetProjectionRepository>()
            .unwrap()
            .delete_all_entries(&[resource_id])
            .await
            .unwrap();
    })
    .await;

    let entries = committed_entries(catalog, resource_id, 1).await;
    assert_eq!(1, entries.len());
    assert_eq!(entries[0].value, b"gen1");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_rolled_back_replace_entries_leaves_generation_free(catalog: &Catalog) {
    let resource_id = in_committed_transaction(catalog, |catalog| async move {
        make_secret_set_resource(&catalog).await
    })
    .await;

    in_rolled_back_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn SecretSetProjectionRepository>()
            .unwrap()
            .replace_entries(&resource_id, 1, &[make_entry("K1", b"rolled-back")])
            .await
            .unwrap();
    })
    .await;

    assert_eq!(committed_entries(catalog, resource_id, 1).await, []);

    in_committed_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn SecretSetProjectionRepository>()
            .unwrap()
            .replace_entries(&resource_id, 1, &[make_entry("K1", b"committed")])
            .await
            .unwrap();
    })
    .await;

    let entries = committed_entries(catalog, resource_id, 1).await;
    assert_eq!(1, entries.len());
    assert_eq!(entries[0].value, b"committed");
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub async fn test_rolled_back_cleanup_keeps_older_generations(catalog: &Catalog) {
    let resource_id = in_committed_transaction(catalog, |catalog| async move {
        let resource_id = make_secret_set_resource(&catalog).await;
        let repo = catalog
            .get_one::<dyn SecretSetProjectionRepository>()
            .unwrap();
        for (generation, value) in [(1, b"gen1"), (2, b"gen2"), (3, b"gen3")] {
            repo.replace_entries(&resource_id, generation, &[make_entry("K1", value)])
                .await
                .unwrap();
        }
        resource_id
    })
    .await;

    in_rolled_back_transaction(catalog, |catalog| async move {
        catalog
            .get_one::<dyn SecretSetProjectionRepository>()
            .unwrap()
            .cleanup_entries_before_generation(&resource_id, 3)
            .await
            .unwrap();
    })
    .await;

    for (generation, value) in [(1, b"gen1"), (2, b"gen2"), (3, b"gen3")] {
        let entries = committed_entries(catalog, resource_id, generation).await;
        assert_eq!(1, entries.len(), "generation {generation}");
        assert_eq!(entries[0].value, value, "generation {generation}");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

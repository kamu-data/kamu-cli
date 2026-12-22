// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use chrono::Utc;
use dill::CatalogBuilder;
use kamu_accounts::{AccountHandle, Principal};
use kamu_accounts_services::{AccountServiceImpl, ResourceAccountAccessAdapter};
use kamu_auth_rebac::{AccountPropertyName, RebacService};
use kamu_auth_rebac_inmem::InMemoryRebacRepository;
use kamu_auth_rebac_services::{
    DefaultAccountProperties,
    DefaultDatasetProperties,
    RebacServiceImpl,
};
use kamu_configuration::{
    ConfigValueResolver,
    GetConfigValueError,
    ResolveValueHandleError,
    SecretSetResource,
    VariableSetResource,
};
use kamu_configuration_services::ConfigValueResolverImpl;
use kamu_configuration_services::testing::BaseConfigurationServiceHarness;
use kamu_resources::{
    ResourceHeaders,
    ResourceHeadersExt,
    ResourceID,
    ResourceSchemaProvider,
    ResourceSnapshot,
    TypeUri,
};
use kamu_resources_services::testing::TestResource;
use pretty_assertions::{assert_eq, assert_matches};
use secrecy::ExposeSecret;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const ADMIN: &str = ConfigValueResolverHarness::ADMIN;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_values_of_both_kinds_of_sets_are_read() {
    let harness = ConfigValueResolverHarness::new().await;
    harness
        .apply_variable_set(&harness.alice, "vars", [("REGION", "us-west-2")])
        .await;
    let secrets_id = harness
        .apply_secret_set(&harness.alice, "remotes", [("TOKEN", "s3cr3t")])
        .await;

    let secrets_uri = SecretSetResource::type_uri().as_str();
    let variables_uri = VariableSetResource::type_uri().as_str();
    for (value_ref, expected_value) in [
        (
            ConfigValueResolverHarness::named("VariableSet", "vars", "REGION"),
            "us-west-2",
        ),
        (
            ConfigValueResolverHarness::named(variables_uri, "vars", "REGION"),
            "us-west-2",
        ),
        (
            ConfigValueResolverHarness::named("SecretSet", "remotes", "TOKEN"),
            "s3cr3t",
        ),
        (
            ConfigValueResolverHarness::named(secrets_uri, "remotes", "TOKEN"),
            "s3cr3t",
        ),
        (
            odf::metadata::config::ValueRef {
                id: Some(secrets_id),
                path: Some("TOKEN".to_string()),
                ..odf::metadata::config::ValueRef::default()
            },
            "s3cr3t",
        ),
    ] {
        let handle = harness.resolve("alice", &value_ref).await.unwrap();
        assert_eq!(handle.account, harness.alice);
        assert_eq!(harness.get("alice", &handle).await.unwrap(), expected_value);
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_value_is_current_and_missing_when_removed() {
    let harness = ConfigValueResolverHarness::new().await;
    let secrets_id = harness
        .apply_secret_set(&harness.alice, "remotes", [("TOKEN", "old")])
        .await;
    let handle = harness
        .resolve(
            "alice",
            &ConfigValueResolverHarness::named("SecretSet", "remotes", "TOKEN"),
        )
        .await
        .unwrap();

    harness
        .apply_secret_set(&harness.alice, "remotes", [("TOKEN", "new")])
        .await;
    assert_eq!(harness.get("alice", &handle).await.unwrap(), "new");

    harness
        .apply_secret_set(&harness.alice, "remotes", [("OTHER", "x")])
        .await;
    harness
        .assert_value_missing(
            "alice",
            &handle,
            "Value 'TOKEN' of SecretSet 'remotes' not found",
        )
        .await;

    harness
        .request_secret_sets_deletion_unsettled(&harness.alice.did, vec![secrets_id])
        .await;
    harness
        .assert_value_missing("alice", &handle, "SecretSet 'remotes' not found")
        .await;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_set_of_another_account_is_missing() {
    let harness = ConfigValueResolverHarness::new().await;
    let secrets_id = harness
        .apply_secret_set(&harness.alice, "remotes", [("TOKEN", "s3cr3t")])
        .await;
    let by_name = ConfigValueResolverHarness::named("SecretSet", "remotes", "TOKEN");
    let by_id = odf::metadata::config::ValueRef {
        id: Some(secrets_id),
        ..by_name.clone()
    };

    // The default account is the one of the set
    for value_ref in [&by_name, &by_id] {
        assert_matches!(
            harness.resolve("bob", value_ref).await,
            Err(ResolveValueHandleError::NotFound(_))
        );
    }

    let handle = harness.resolve("alice", &by_name).await.unwrap();
    harness
        .assert_value_missing("bob", &handle, "SecretSet 'remotes' not found")
        .await;

    // Administrators use the sets of every account
    for value_ref in [&by_name, &by_id] {
        let handle = harness.resolve(ADMIN, value_ref).await.unwrap();
        assert_eq!(handle.account, harness.alice);
        assert_eq!(harness.get(ADMIN, &handle).await.unwrap(), "s3cr3t");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_account_of_the_reference_overrides_the_default_one() {
    let harness = ConfigValueResolverHarness::new().await;
    harness
        .apply_secret_set(&harness.alice, "remotes", [("TOKEN", "of-alice")])
        .await;
    harness
        .apply_secret_set(&harness.bob, "remotes", [("TOKEN", "of-bob")])
        .await;

    let full_account_ref = odf::metadata::auth::ResourceOwnerRef::from(harness.bob.clone());
    let by_did = odf::metadata::auth::ResourceOwnerRef {
        name: None,
        ..full_account_ref.clone()
    };
    let by_name = odf::metadata::auth::ResourceOwnerRef {
        did: None,
        ..full_account_ref
    };
    for account_ref in [by_did, by_name] {
        let value_ref = odf::metadata::config::ValueRef {
            account: Some(account_ref),
            ..ConfigValueResolverHarness::named("SecretSet", "remotes", "TOKEN")
        };
        let handle = harness.resolve("bob", &value_ref).await.unwrap();
        assert_eq!(harness.get("bob", &handle).await.unwrap(), "of-bob");
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test_log::test(tokio::test)]
async fn test_references_that_name_no_set() {
    let harness = ConfigValueResolverHarness::new().await;
    let variables_id = harness
        .apply_variable_set(&harness.alice, "vars", [("REGION", "us-west-2")])
        .await;
    let other_resource_id = harness
        .seed_resource(&harness.alice, TestResource::type_uri(), "other")
        .await;
    let valid = ConfigValueResolverHarness::named("VariableSet", "vars", "REGION");
    let unknown_account =
        odf::metadata::auth::ResourceOwnerRef::from(odf::ResourceOwnerHandle::new_test("nobody"));

    for invalid in [
        odf::metadata::config::ValueRef {
            path: None,
            ..valid.clone()
        },
        odf::metadata::config::ValueRef {
            name: None,
            ..valid.clone()
        },
        odf::metadata::config::ValueRef {
            r#type: None,
            ..valid.clone()
        },
        ConfigValueResolverHarness::named("Storage", "vars", "REGION"),
    ] {
        assert_matches!(
            harness.resolve("alice", &invalid).await,
            Err(ResolveValueHandleError::InvalidRef(_))
        );
    }

    for missing in [
        ConfigValueResolverHarness::named("VariableSet", "others", "REGION"),
        // Another type than the set with the ID has
        odf::metadata::config::ValueRef {
            id: Some(variables_id),
            ..ConfigValueResolverHarness::named("SecretSet", "vars", "REGION")
        },
        // A resource that is not a set
        odf::metadata::config::ValueRef {
            id: Some(other_resource_id),
            path: Some("REGION".to_string()),
            ..odf::metadata::config::ValueRef::default()
        },
        // An account that does not exist
        odf::metadata::config::ValueRef {
            account: Some(odf::metadata::auth::ResourceOwnerRef {
                did: None,
                ..unknown_account.clone()
            }),
            ..valid.clone()
        },
        odf::metadata::config::ValueRef {
            account: Some(odf::metadata::auth::ResourceOwnerRef {
                name: None,
                ..unknown_account
            }),
            ..valid.clone()
        },
    ] {
        assert_matches!(
            harness.resolve("alice", &missing).await,
            Err(ResolveValueHandleError::NotFound(_))
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Harness
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// References without an account are looked up in the one of `alice`. The
/// accounts a principal may use follow the rule of the node, under which
/// [`Self::ADMIN`] is an administrator
#[oop::extend(BaseConfigurationServiceHarness, base)]
struct ConfigValueResolverHarness {
    base: BaseConfigurationServiceHarness,
    resolver: Arc<dyn ConfigValueResolver>,
    alice: odf::ResourceOwnerHandle,
    bob: odf::ResourceOwnerHandle,
}

impl ConfigValueResolverHarness {
    const ADMIN: &str = "admin";

    async fn new() -> Self {
        let base = BaseConfigurationServiceHarness::new();
        let catalog = CatalogBuilder::new_chained(base.catalog())
            .add::<AccountServiceImpl>()
            .add::<RebacServiceImpl>()
            .add::<InMemoryRebacRepository>()
            .add_value(DefaultAccountProperties::default())
            .add_value(DefaultDatasetProperties::default())
            .build();
        let rebac_service: Arc<dyn RebacService> = catalog.get_one().unwrap();
        let resolver = ConfigValueResolverImpl::new(
            catalog.get_one().unwrap(),
            catalog.get_one().unwrap(),
            Arc::new(ResourceAccountAccessAdapter::new(rebac_service.clone())),
            catalog.get_one().unwrap(),
        );

        let admin = base.ensure_test_account(Self::ADMIN).await;
        let (name, value) = AccountPropertyName::is_admin(true);
        rebac_service
            .set_account_property(&admin.did, name, &value)
            .await
            .unwrap();

        Self {
            resolver: Arc::new(resolver),
            alice: base.ensure_test_account("alice").await,
            bob: base.ensure_test_account("bob").await,
            base,
        }
    }

    /// A resource of `schema` with an empty spec
    async fn seed_resource(
        &self,
        account: &odf::ResourceOwnerHandle,
        schema: &TypeUri,
        name: &str,
    ) -> ResourceID {
        let repo = self.resource_repo();
        let id = repo.new_resource_id().await.unwrap();
        repo.create_resource(&ResourceSnapshot {
            id,
            schema: schema.clone(),
            headers: ResourceHeaders::simple(Utc::now(), id, account.clone(), name),
            spec: serde_json::json!({}),
            status: None,
            last_event_id: None,
        })
        .await
        .unwrap();
        id
    }

    /// A reference to the value at `path` of the set of type `type_ref` named
    /// `name`
    fn named(type_ref: &str, name: &str, path: &str) -> odf::metadata::config::ValueRef {
        odf::metadata::config::ValueRef {
            r#type: Some(type_ref.parse().unwrap()),
            name: Some(name.parse().unwrap()),
            path: Some(path.to_string()),
            ..odf::metadata::config::ValueRef::default()
        }
    }

    fn principal(account_name: &str) -> odf::metadata::auth::PrincipalHandle {
        let account = odf::ResourceOwnerHandle::new_test(account_name);
        Principal::User(AccountHandle {
            id: account.id,
            did: account.did,
            name: account.name,
        })
        .handle()
        .unwrap()
    }

    async fn resolve(
        &self,
        principal: &str,
        value_ref: &odf::metadata::config::ValueRef,
    ) -> Result<odf::metadata::config::ValueHandle, ResolveValueHandleError> {
        self.resolver
            .resolve_value_handle(&Self::principal(principal), value_ref, &self.alice.did)
            .await
    }

    async fn get(
        &self,
        principal: &str,
        handle: &odf::metadata::config::ValueHandle,
    ) -> Result<String, GetConfigValueError> {
        self.resolver
            .get_value(&Self::principal(principal), handle)
            .await
            .map(|value| value.expose_secret().to_string())
    }

    async fn assert_value_missing(
        &self,
        principal: &str,
        handle: &odf::metadata::config::ValueHandle,
        message: &str,
    ) {
        assert_matches!(
            self.get(principal, handle).await,
            Err(GetConfigValueError::NotFound(e)) if e.to_string() == message
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

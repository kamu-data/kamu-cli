// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::LazyLock;

#[cfg(any(feature = "testing", test))]
use chrono::TimeZone;
use chrono::{DateTime, Utc};
use email_utils::Email;
use serde::{Deserialize, Serialize};
use url::Url;

#[cfg(any(feature = "testing", test))]
use crate::AccountHandle;
use crate::Password;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// TODO: have some length restrictions (0 < .. < limit)
pub type AccountDisplayName = String;
// TODO: have some length restrictions (0 < .. < limit)
pub type ProviderIdentityKey = String;

pub const DEFAULT_ACCOUNT_NAME_STR: &str = "kamu";
pub const DEFAULT_PASSWORD_STR: &str = "kamu.dev";

pub static DEFAULT_ACCOUNT_NAME: LazyLock<odf::AccountName> =
    LazyLock::new(|| odf::AccountName::new_unchecked(DEFAULT_ACCOUNT_NAME_STR));
pub static DEFAULT_ACCOUNT_RESOURCE_ID: LazyLock<odf::ResourceID> =
    LazyLock::new(|| Account::seed_resource_id_from_name(DEFAULT_ACCOUNT_NAME_STR));
pub static DEFAULT_ACCOUNT_PASSWORD: LazyLock<Password> =
    LazyLock::new(|| Password::try_new(DEFAULT_PASSWORD_STR).unwrap());
pub static DUMMY_EMAIL_ADDRESS: LazyLock<Email> =
    LazyLock::new(|| Email::parse("kamu@example.com").unwrap());
#[cfg(any(feature = "testing", test))]
static DUMMY_REGISTRATION_TIME: LazyLock<DateTime<Utc>> =
    LazyLock::new(|| Utc.with_ymd_and_hms(2024, 4, 1, 12, 0, 0).unwrap());

#[cfg(any(feature = "testing", test))]
pub static TEST_ACCOUNT_ID: LazyLock<odf::AccountID> =
    LazyLock::new(|| odf::metadata::testing::account_id(&DEFAULT_ACCOUNT_NAME_STR));

#[cfg(any(feature = "testing", test))]
pub static DEFAULT_ACCOUNT_HANDLE: LazyLock<AccountHandle> = LazyLock::new(|| AccountHandle {
    r#type: odf::meta::auth::User::type_uri().cheap_clone(),
    id: *DEFAULT_ACCOUNT_RESOURCE_ID,
    did: TEST_ACCOUNT_ID.clone(),
    name: DEFAULT_ACCOUNT_NAME.clone(),
});

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// TODO: Concerns: Provider mechanism is meant to be as a plug-in extension
//                 point, so there shouldn't be an enum listing
//                 all implementations because some of them can be not
//                 owned by us. This is why Account::provider is a string
//                 and not an enum after all
//                 (c) https://github.com/kamu-data/kamu-cli/pull/1674#discussion_r3746118759
#[derive(strum::EnumString, strum::Display, strum::IntoStaticStr, Copy, Clone)]
pub enum AccountProvider {
    #[strum(serialize = "password")]
    Password,
    #[strum(serialize = "oauth_github")]
    OAuthGitHub,
    #[strum(serialize = "web3_wallet")]
    Web3Wallet,
}

impl AccountProvider {
    pub fn is_password(provider: &str) -> bool {
        provider == <&'static str>::from(AccountProvider::Password)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Account {
    pub id: odf::AccountID,
    /// Artificial, stable id of the account *resource*. Persisted in the
    /// `accounts` table and threaded into `AccountHandle`. Long-term, `Account`
    /// will become a projection of the account resource identified by this id.
    pub resource_id: odf::ResourceID,
    pub account_name: odf::AccountName,
    pub email: Email,
    pub display_name: AccountDisplayName,
    pub account_type: AccountType,
    pub avatar_url: Option<Url>,
    pub registered_at: DateTime<Utc>,
    pub provider: String,
    pub provider_identity_key: ProviderIdentityKey,
}

impl Account {
    /// Mints a fresh random account-resource id. Use for genuinely new
    /// accounts created at runtime (e.g. via `CreateAccountUseCase`); updates
    /// must preserve the existing `resource_id`. Predefined/config-driven
    /// accounts use [`Account::seed_resource_id_from_name`] instead, since
    /// they must be stable across re-registration.
    ///
    /// TODO: interim measure. Once `Account` becomes a projection of an account
    /// resource, this id will be allocated by the resources framework as part
    /// of account-resource creation/reconciliation, not minted here.
    pub fn generate_resource_id() -> odf::ResourceID {
        odf::ResourceID::new(uuid::Uuid::new_v4())
    }

    /// Derives a deterministic account-resource id from an account name. Used
    /// for accounts whose identity is config-driven rather than minted at
    /// runtime — predefined accounts, the default
    /// account, and dummy pre-workspace subjects — so the same name always
    /// resolves to the same `resource_id` across restarts/re-registration and
    /// test runs. Runtime-created accounts get a random id via
    /// [`Account::generate_resource_id`].
    ///
    /// TODO: interim measure, same as [`Account::generate_resource_id`] — goes
    /// away once account resources are reconciled for real.
    pub fn seed_resource_id_from_name(name: &str) -> odf::ResourceID {
        odf::ResourceID::new(uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            name.as_bytes(),
        ))
    }
}

impl From<&Account> for odf::meta::auth::ResourceOwnerHandle {
    fn from(val: &Account) -> Self {
        let Account {
            id,
            resource_id,
            account_name,
            email: _,
            display_name: _,
            account_type: _,
            avatar_url: _,
            registered_at: _,
            provider: _,
            provider_identity_key: _,
        } = val;
        Self {
            r#type: odf::meta::auth::User::type_uri().cheap_clone(),
            id: resource_id.cheap_clone(),
            did: id.cheap_clone(),
            name: account_name.cheap_clone(),
        }
    }
}

impl From<Account> for odf::meta::auth::ResourceOwnerHandle {
    fn from(val: Account) -> Self {
        let Account {
            id,
            resource_id,
            account_name,
            email: _,
            display_name: _,
            account_type: _,
            avatar_url: _,
            registered_at: _,
            provider: _,
            provider_identity_key: _,
        } = val;
        Self {
            r#type: odf::meta::auth::User::type_uri().cheap_clone(),
            id: resource_id,
            did: id,
            name: account_name,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[cfg_attr(
    feature = "sqlx",
    derive(sqlx::Type),
    sqlx(type_name = "account_type", rename_all = "lowercase")
)]
pub enum AccountType {
    User,
    Organization,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(any(feature = "testing", test))]
impl Account {
    pub fn dummy() -> Self {
        Self::test(TEST_ACCOUNT_ID.clone(), DEFAULT_ACCOUNT_NAME_STR)
    }

    pub fn test(id: odf::AccountID, name: &str) -> Self {
        Self {
            id,
            resource_id: Account::seed_resource_id_from_name(name),
            account_name: odf::AccountName::new_unchecked(name),
            account_type: AccountType::User,
            display_name: name.to_string(),
            avatar_url: None,
            email: Email::parse(format!("{name}@example.com").as_str()).unwrap(),
            registered_at: DUMMY_REGISTRATION_TIME.to_utc(),
            provider: AccountProvider::Password.to_string(),
            provider_identity_key: String::from(name),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(feature = "sqlx")]
#[reusable::reusable(account_row_model)]
#[derive(Debug, Clone, sqlx::FromRow, PartialEq, Eq)]
pub struct AccountRowModel {
    pub id: odf::AccountID,
    pub resource_id: odf::ResourceID,
    pub account_name: String,
    pub email: String,
    pub display_name: String,
    pub account_type: AccountType,
    pub avatar_url: Option<String>,
    pub registered_at: DateTime<Utc>,
    pub provider: String,
    pub provider_identity_key: String,
}

#[cfg(feature = "sqlx")]
#[reusable::reuse(account_row_model)]
#[derive(Debug, Clone, sqlx::FromRow, PartialEq, Eq)]
pub struct AccountWithTokenRowModel {
    pub token_hash: Vec<u8>,
}

#[cfg(feature = "sqlx")]
impl From<AccountRowModel> for Account {
    fn from(value: AccountRowModel) -> Self {
        Account {
            id: value.id,
            resource_id: value.resource_id,
            account_name: odf::AccountName::new_unchecked(&value.account_name),
            email: Email::parse(&value.email).unwrap(),
            display_name: value.display_name,
            account_type: value.account_type,
            avatar_url: value.avatar_url.map(|url| Url::parse(&url).unwrap()),
            registered_at: value.registered_at,
            provider: value.provider,
            provider_identity_key: value.provider_identity_key,
        }
    }
}

#[cfg(feature = "sqlx")]
impl From<AccountWithTokenRowModel> for Account {
    fn from(value: AccountWithTokenRowModel) -> Self {
        Account {
            id: value.id,
            resource_id: value.resource_id,
            account_name: odf::AccountName::new_unchecked(&value.account_name),
            email: Email::parse(&value.email).unwrap(),
            display_name: value.display_name,
            account_type: value.account_type,
            avatar_url: value.avatar_url.map(|url| Url::parse(&url).unwrap()),
            registered_at: value.registered_at,
            provider: value.provider,
            provider_identity_key: value.provider_identity_key,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

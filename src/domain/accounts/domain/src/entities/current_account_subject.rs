// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

#[cfg(any(feature = "testing", test))]
use crate::TEST_ACCOUNT_ID;
use crate::{AccountHandle, DEFAULT_ACCOUNT_NAME, Principal};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub enum CurrentAccountSubject {
    Logged(AccountHandle),
    Anonymous(AnonymousAccountReason),
}

#[derive(Debug, Copy, Clone)]
pub enum AnonymousAccountReason {
    NoAuthenticationProvided,
    AuthenticationInvalid,
    AuthenticationExpired,
}

impl CurrentAccountSubject {
    pub fn anonymous(reason: AnonymousAccountReason) -> Self {
        Self::Anonymous(reason)
    }

    pub fn logged_from_account(account: &crate::Account) -> Self {
        Self::Logged(account.into())
    }

    #[cfg(any(feature = "testing", test))]
    pub fn anonymous_no_authentication_provided() -> Self {
        Self::Anonymous(AnonymousAccountReason::NoAuthenticationProvided)
    }

    pub fn logged(
        resource_id: odf::ResourceID,
        account_id: odf::AccountID,
        account_name: odf::AccountName,
    ) -> Self {
        Self::Logged(AccountHandle {
            r#type: odf::meta::auth::User::type_uri().cheap_clone(),
            id: resource_id,
            did: account_id,
            name: account_name,
        })
    }

    #[cfg(any(feature = "testing", test))]
    pub fn new_test() -> Self {
        Self::logged(
            *crate::DEFAULT_ACCOUNT_RESOURCE_ID,
            TEST_ACCOUNT_ID.clone(),
            DEFAULT_ACCOUNT_NAME.clone(),
        )
    }

    #[cfg(any(feature = "testing", test))]
    pub fn new_test_with(account_name: &impl AsRef<str>) -> Self {
        Self::logged(
            crate::Account::seed_resource_id_from_name(account_name.as_ref()),
            odf::metadata::testing::account_id(account_name),
            odf::AccountName::new_unchecked(account_name),
        )
    }

    pub fn account_id(&self) -> &odf::AccountID {
        match self {
            CurrentAccountSubject::Anonymous(_) => {
                panic!("Anonymous account misused");
            }
            CurrentAccountSubject::Logged(l) => &l.did,
        }
    }

    pub fn get_maybe_logged_account_id(&self) -> Option<&odf::AccountID> {
        match self {
            CurrentAccountSubject::Anonymous(_) => None,
            CurrentAccountSubject::Logged(l) => Some(&l.did),
        }
    }

    pub fn account_name(&self) -> &odf::AccountName {
        match self {
            CurrentAccountSubject::Anonymous(_) => {
                panic!("Anonymous account misused");
            }
            CurrentAccountSubject::Logged(l) => &l.name,
        }
    }

    pub fn maybe_account_name(&self) -> Option<&odf::AccountName> {
        match self {
            CurrentAccountSubject::Logged(l) => Some(&l.name),
            CurrentAccountSubject::Anonymous(_) => None,
        }
    }

    pub fn account_name_or_default(&self) -> &odf::AccountName {
        match self {
            CurrentAccountSubject::Logged(l) => &l.name,
            CurrentAccountSubject::Anonymous(_) => &DEFAULT_ACCOUNT_NAME,
        }
    }

    pub fn resolve_account_name_by_dataset_alias(
        &self,
        dataset_alias: &odf::DatasetAlias,
    ) -> odf::AccountName {
        if dataset_alias.is_multi_tenant() {
            // Safety: In multi-tenant, we have a name.
            dataset_alias.account_name.as_ref().unwrap().clone()
        } else {
            self.account_name_or_default().clone()
        }
    }

    pub fn account_handle(&self) -> &AccountHandle {
        match self {
            CurrentAccountSubject::Anonymous(_) => {
                panic!("Anonymous account misused");
            }
            CurrentAccountSubject::Logged(l) => l,
        }
    }

    /// Registers the caller of a request or command together with the
    /// [`Principal`] it authenticates
    pub fn register(self, catalog_builder: &mut dill::CatalogBuilder) {
        catalog_builder.add_value(Principal::from(&self));
        catalog_builder.add_value(self);
    }

    /// Registers the caller like [`Self::register`], but with `principal` as
    /// the authenticated [`Principal`] when given
    #[cfg(any(feature = "testing", test))]
    pub fn register_acting_as(
        self,
        principal: Option<Principal>,
        catalog_builder: &mut dill::CatalogBuilder,
    ) {
        match principal {
            Some(principal) => {
                catalog_builder.add_value(principal);
                catalog_builder.add_value(self);
            }
            None => self.register(catalog_builder),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

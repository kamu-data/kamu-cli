// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::LazyLock;

use crate::{Account, AccountHandle, CurrentAccountSubject};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reserved name of the local node (RFC-020, Appendix C)
const NODE_PRINCIPAL_NAME: &str = "node";

static NODE_PRINCIPAL_RESOURCE_ID: LazyLock<odf::ResourceID> =
    LazyLock::new(|| Account::seed_resource_id_from_name(NODE_PRINCIPAL_NAME));

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The identity acting (RFC-020, "Principals"): whose permissions are checked,
/// whose account a bare dataset alias names, and who owns what it creates.
///
/// Derived from the authenticated caller for a request or a command;
/// background work runs as [`Principal::Node`], with no caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Principal {
    /// An authenticated account of a person
    User(AccountHandle),
    /// The local node, acting in system work; passes every dataset and account
    /// permission check, but holds no account's signing key
    Node,
    /// An unauthenticated request
    Anonymous,
}

impl Principal {
    /// The ODF handle of the principal; [`Principal::Anonymous`] carries no
    /// identity, so it has none
    pub fn handle(&self) -> Result<odf::metadata::auth::PrincipalHandle, AnonymousPrincipalError> {
        match self {
            Self::User(account_handle) => Ok(odf::metadata::auth::PrincipalHandle {
                r#type: odf::metadata::auth::User::type_uri().clone(),
                account: None,
                id: account_handle.id,
                did: Some(account_handle.did.clone().into()),
                name: account_handle.name.clone().into(),
            }),
            Self::Node => Ok(odf::metadata::auth::PrincipalHandle {
                r#type: odf::metadata::auth::Node::type_uri().clone(),
                account: None,
                id: *NODE_PRINCIPAL_RESOURCE_ID,
                did: None,
                name: odf::metadata::resources::ResourceName::new_unchecked(NODE_PRINCIPAL_NAME),
            }),
            Self::Anonymous => Err(AnonymousPrincipalError),
        }
    }

    /// The account name of a [`Principal::User`]
    pub fn maybe_account_name(&self) -> Option<&odf::AccountName> {
        match self {
            Self::User(account_handle) => Some(&account_handle.name),
            Self::Node | Self::Anonymous => None,
        }
    }

    #[cfg(any(feature = "testing", test))]
    pub fn new_test() -> Self {
        Self::from(&CurrentAccountSubject::new_test())
    }

    #[cfg(any(feature = "testing", test))]
    pub fn new_test_with(account_name: &impl AsRef<str>) -> Self {
        Self::from(&CurrentAccountSubject::new_test_with(account_name))
    }
}

impl From<&CurrentAccountSubject> for Principal {
    fn from(subject: &CurrentAccountSubject) -> Self {
        match subject {
            CurrentAccountSubject::Logged(handle) => Self::User(handle.clone()),
            CurrentAccountSubject::Anonymous(_) => Self::Anonymous,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(thiserror::Error, Debug)]
#[error("An anonymous principal has no identity")]
pub struct AnonymousPrincipalError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The inverse of [`Principal::handle`]: a stored handle back to the principal
/// it names
impl TryFrom<&odf::metadata::auth::PrincipalHandle> for Principal {
    type Error = UnsupportedPrincipalError;

    fn try_from(handle: &odf::metadata::auth::PrincipalHandle) -> Result<Self, Self::Error> {
        if handle.is_node() {
            return Ok(Self::Node);
        }
        let Some(did) = handle.user_account_did() else {
            return Err(UnsupportedPrincipalError {
                principal_type: handle.r#type.to_string(),
            });
        };
        Ok(Self::User(AccountHandle {
            id: handle.id,
            did,
            name: odf::AccountName::new_unchecked(handle.name.as_str()),
        }))
    }
}

#[derive(thiserror::Error, Debug)]
#[error("Principals of type '{principal_type}' are not supported")]
pub struct UnsupportedPrincipalError {
    pub principal_type: String,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::{assert_eq, assert_matches};

    use super::*;
    use crate::AnonymousAccountReason;

    #[test]
    fn test_principal_from_subject() {
        let subject = CurrentAccountSubject::new_test_with(&"alice");

        assert_eq!(
            Principal::from(&subject),
            Principal::User(subject.account_handle().clone())
        );
        assert_eq!(
            Principal::from(&CurrentAccountSubject::anonymous(
                AnonymousAccountReason::AuthenticationExpired
            )),
            Principal::Anonymous
        );
    }

    #[test]
    fn test_principal_handle() {
        let subject = CurrentAccountSubject::new_test_with(&"alice");
        let account_handle = subject.account_handle();

        let user = Principal::from(&subject).handle().unwrap();
        assert_eq!(user.r#type, *odf::metadata::auth::User::type_uri());
        assert_eq!(user.id, account_handle.id);
        assert_eq!(user.did, Some(account_handle.did.clone().into()));
        assert_eq!(user.name.as_str(), "alice");

        let node = Principal::Node.handle().unwrap();
        assert_eq!(node.r#type, *odf::metadata::auth::Node::type_uri());
        assert_eq!(node.id, Account::seed_resource_id_from_name("node"));
        assert_eq!(node.did, None);
        assert_eq!(node.name.as_str(), "node");

        assert_matches!(Principal::Anonymous.handle(), Err(AnonymousPrincipalError));
    }

    #[test]
    fn test_principal_from_handle_round_trips() {
        let user = Principal::from(&CurrentAccountSubject::new_test_with(&"alice"));

        for principal in [user, Principal::Node] {
            let handle = principal.handle().unwrap();
            assert_eq!(Principal::try_from(&handle).unwrap(), principal);
        }
    }

    #[test]
    fn test_principal_from_handle_of_another_type_fails() {
        let mut handle = Principal::Node.handle().unwrap();
        handle.r#type = odf::metadata::auth::ServiceAccount::type_uri().clone();

        assert_matches!(
            Principal::try_from(&handle),
            Err(UnsupportedPrincipalError { .. })
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

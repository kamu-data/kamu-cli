// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::auth::{AccountDid, AccountName};
use crate::datasets::legacy::{DatasetAlias, DatasetName};
use crate::datasets::{DatasetHandle, DatasetKind};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// DEPRECATED: Use `DatasetHandle::new_seeded()` instead
pub fn handle(
    account: &impl AsRef<str>,
    dataset_name: &impl AsRef<str>,
    dataset_kind: DatasetKind,
) -> DatasetHandle {
    DatasetHandle::new_seeded(
        crate::auth::ResourceOwnerHandle::new_user_seeded(account.as_ref()),
        dataset_name,
        dataset_kind,
    )
}

pub fn alias(account: &impl AsRef<str>, dataset_name: &impl AsRef<str>) -> DatasetAlias {
    DatasetAlias::new(
        Some(AccountName::new_unchecked(account.as_ref())),
        DatasetName::new_unchecked(dataset_name.as_ref()),
    )
}

pub fn account_id(name: &impl AsRef<str>) -> AccountDid {
    AccountDid::new_seeded_ed25519(name.as_ref().as_bytes())
}

pub fn account_name(value: &impl AsRef<str>) -> AccountName {
    AccountName::new_unchecked(value.as_ref())
}

pub fn account_id_by_maybe_name(
    maybe_name: &Option<AccountName>,
    default_name: &str,
) -> AccountDid {
    if let Some(name) = maybe_name {
        account_id(name)
    } else {
        account_id(&default_name)
    }
}

pub fn account_name_by_maybe_name(
    maybe_name: &Option<AccountName>,
    default_name: &str,
) -> AccountName {
    if let Some(name) = maybe_name {
        name.clone()
    } else {
        AccountName::new_unchecked(default_name)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

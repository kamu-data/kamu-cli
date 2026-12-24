// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use kamu_resources::{ResourceID, ResourceRef, ResourceSelectorName, TypeUri};

use crate::resources::{ResourceTarget, is_resource_id};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub(crate) struct DeleteResourceTarget {
    pub(crate) canonical_selector: ResourceSelectorName,
    pub(crate) schema: TypeUri,
    pub(crate) id: ResourceID,
    pub(crate) name: String,
    /// Set when the resource was named by ID, which finds it in any account
    pub(crate) account_to_confirm: Option<String>,
}

impl DeleteResourceTarget {
    pub(crate) fn from_resource_target(target: ResourceTarget) -> Self {
        let is_named_by_id = target
            .selector_input
            .rsplit('/')
            .next()
            .is_some_and(is_resource_id);
        Self {
            account_to_confirm: is_named_by_id.then(|| target.handle.account.name.to_string()),
            canonical_selector: target.canonical_selector,
            schema: target.handle.r#type,
            id: target.handle.id,
            name: target.handle.name.to_string(),
        }
    }

    pub(crate) fn display_name(&self) -> String {
        format!("{}/{}", self.canonical_selector, self.name)
    }

    /// `None` if there are no targets
    pub(crate) fn join_display_names<'a>(
        targets: impl IntoIterator<Item = &'a Self>,
    ) -> Option<String> {
        let names = targets
            .into_iter()
            .map(Self::display_name)
            .collect::<Vec<_>>();
        (!names.is_empty()).then(|| names.join(", "))
    }

    /// `false` for a resource named by ID, which may be in any account
    pub(crate) fn is_in_own_account(&self) -> bool {
        self.account_to_confirm.is_none()
    }

    pub(crate) fn resource_ref(&self) -> ResourceRef {
        ResourceRef {
            account: None,
            r#type: Some(self.schema.clone().into()),
            id: Some(self.id),
            did: None,
            name: None,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

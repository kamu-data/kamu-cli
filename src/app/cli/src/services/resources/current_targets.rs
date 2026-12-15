// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::HashSet;

use kamu_resources_facade::{ListResourcesError, ResourceSearchTargets, SearchResourcesRequest};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The datasets that the targets of a search match at the moment
#[derive(Debug)]
pub struct CurrentTargets {
    readable: ReadableTargets,
    /// Given by ID, which may name a deleted dataset of the principal's own
    unreadable_ids: Vec<odf::DatasetID>,
    /// Given by name, and either gone or hidden from the principal
    missing: Vec<odf::DatasetRef>,
}

#[derive(Debug)]
pub(crate) enum ReadableTargets {
    Local(Vec<odf::DatasetHandle>),
    /// Datasets of a remote node
    Remote(Vec<odf::DatasetID>),
}

impl CurrentTargets {
    pub(crate) fn new(
        readable: ReadableTargets,
        unresolved: impl IntoIterator<Item = odf::DatasetRef>,
    ) -> Self {
        let mut unreadable_ids = Vec::new();
        let mut missing = Vec::new();
        for dataset_ref in unresolved {
            match dataset_ref.id() {
                Some(id) => unreadable_ids.push(id.clone()),
                None => missing.push(dataset_ref),
            }
        }
        Self {
            readable,
            unreadable_ids,
            missing,
        }
    }

    pub fn missing(&self) -> &[odf::DatasetRef] {
        &self.missing
    }

    /// Fails if a target given by name was not found
    pub fn ensure_found(&self) -> Result<(), ListResourcesError> {
        match self.missing.first() {
            Some(dataset_ref) => Err(odf::DatasetNotFoundError {
                dataset_ref: dataset_ref.clone(),
            }
            .into()),
            None => Ok(()),
        }
    }

    pub fn readable_ids(&self) -> HashSet<odf::DatasetID> {
        match &self.readable {
            ReadableTargets::Local(handles) => {
                handles.iter().map(|handle| handle.id.clone()).collect()
            }
            ReadableTargets::Remote(ids) => ids.iter().cloned().collect(),
        }
    }

    /// The searches that together find what `request` asks for. With targets that
    /// match nothing it is one that finds nothing, but still validates the
    /// request
    pub fn searches(
        current_targets: Option<&Self>,
        request: &SearchResourcesRequest,
    ) -> Vec<SearchResourcesRequest> {
        let Some(current_targets) = current_targets else {
            return vec![request.clone()];
        };
        let searches = current_targets.narrow(request, |_| true);
        if !searches.is_empty() {
            return searches;
        }
        vec![SearchResourcesRequest {
            targets: Some(match &current_targets.readable {
                ReadableTargets::Local(_) => ResourceSearchTargets::Resolved {
                    readable: Vec::new(),
                    unreadable_ids: Vec::new(),
                },
                ReadableTargets::Remote(_) => ResourceSearchTargets::Remote(Vec::new()),
            }),
            ..request.clone()
        }]
    }

    /// Narrows a search to the selected targets, if any. It takes up to two
    /// searches: one that has unreadable targets is let into the principal's own
    /// account only, so it could not find the resources of the others
    pub fn narrow(
        &self,
        request: &SearchResourcesRequest,
        is_selected: impl Fn(&odf::DatasetID) -> bool,
    ) -> Vec<SearchResourcesRequest> {
        let unreadable_ids = self
            .unreadable_ids
            .iter()
            .filter(|id| is_selected(id))
            .cloned()
            .collect::<Vec<_>>();

        let mut selected = Vec::new();
        match &self.readable {
            ReadableTargets::Local(handles) => {
                let readable = handles
                    .iter()
                    .filter(|handle| is_selected(&handle.id))
                    .cloned()
                    .collect::<Vec<_>>();
                if !readable.is_empty() {
                    selected.push(ResourceSearchTargets::Resolved {
                        readable,
                        unreadable_ids: Vec::new(),
                    });
                }
                if !unreadable_ids.is_empty() {
                    selected.push(ResourceSearchTargets::Resolved {
                        readable: Vec::new(),
                        unreadable_ids,
                    });
                }
            }
            ReadableTargets::Remote(ids) => {
                let readable_ids = ids.iter().filter(|id| is_selected(id)).cloned().collect();
                for ids in [readable_ids, unreadable_ids] {
                    if !ids.is_empty() {
                        selected.push(ResourceSearchTargets::Remote(
                            ids.iter()
                                .map(|id| odf::DatasetRefPattern::Ref(id.as_local_ref()))
                                .collect(),
                        ));
                    }
                }
            }
        }
        selected
            .into_iter()
            .map(|targets| SearchResourcesRequest {
                targets: Some(targets),
                ..request.clone()
            })
            .collect()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

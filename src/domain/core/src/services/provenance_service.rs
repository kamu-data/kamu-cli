// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use kamu_datasets::DatasetPermissionError;
use thiserror::Error;

use crate::TenancyConfig;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[async_trait::async_trait]
pub trait ProvenanceService: Sync + Send {
    /// Passes the visitor through the dependency graph of a dataset, as far as
    /// the current principal may read it.
    /// Some predefined visitors are available.
    async fn get_dataset_lineage(
        &self,
        dataset_ref: &odf::DatasetRef,
        visitor: &mut dyn LineageVisitor,
        options: LineageOptions,
    ) -> Result<(), GetLineageError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub trait LineageVisitor: Send {
    fn begin(&mut self);
    fn enter(&mut self, dataset: &NodeInfo<'_>) -> bool;
    fn exit(&mut self, dataset: &NodeInfo<'_>);
    fn done(&mut self) -> Result<(), InternalError>;
}

#[derive(Debug, Clone)]
pub enum NodeInfo<'a> {
    Local {
        handle: odf::DatasetHandle,
        dependencies: &'a [ResolvedTransformInput],
    },
    Remote {
        id: odf::DatasetID,
        alias: odf::DatasetAlias,
    },
}

impl NodeInfo<'_> {
    pub fn id(&self) -> &odf::DatasetID {
        match self {
            NodeInfo::Local { handle, .. } => &handle.did,
            NodeInfo::Remote { id, .. } => id,
        }
    }

    pub fn alias(&self) -> odf::DatasetAlias {
        match self {
            NodeInfo::Local { handle, .. } => handle.alias().into(),
            NodeInfo::Remote { alias, .. } => alias.clone(),
        }
    }

    /// Alias as shown to users, see [`TenancyConfig::display_alias`]
    pub fn display_alias(&self, tenancy_config: TenancyConfig) -> odf::DatasetAlias {
        match self {
            NodeInfo::Local { handle, .. } => tenancy_config.display_alias(handle),
            NodeInfo::Remote { alias, .. } => alias.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedTransformInput {
    /// Resolved input handle
    pub handle: odf::DatasetHandle,
    /// An alias of this input to be used in queries.
    pub name: odf::DatasetName,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub struct LineageOptions {}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub enum GetLineageError {
    #[error(transparent)]
    NotFound(#[from] odf::DatasetNotFoundError),

    #[error(transparent)]
    Access(
        #[from]
        #[backtrace]
        odf::AccessError,
    ),

    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

impl From<odf::DatasetRefUnresolvedError> for GetLineageError {
    fn from(v: odf::DatasetRefUnresolvedError) -> Self {
        match v {
            odf::DatasetRefUnresolvedError::NotFound(e) => Self::NotFound(e),
            odf::DatasetRefUnresolvedError::Internal(e) => Self::Internal(e),
        }
    }
}

impl From<DatasetPermissionError> for GetLineageError {
    fn from(v: DatasetPermissionError) -> Self {
        v.into_error()
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use kamu::DotVisitor;
use kamu::domain::*;
use kamu_datasets::DatasetRegistry;

use super::{CLIError, Command};
use crate::WorkspaceLayout;
use crate::output::{
    CsvVisitor,
    HtmlBrowseVisitor,
    HtmlVisitor,
    OutputConfig,
    ShellVisitor,
    WriteAdapter,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum LineageOutputFormat {
    Shell,
    Dot,
    Csv,
    Html,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn Command)]
pub struct InspectLineageCommand {
    output_config: Arc<OutputConfig>,
    dataset_registry: Arc<dyn DatasetRegistry>,
    provenance_svc: Arc<dyn ProvenanceService>,
    workspace_layout: Arc<WorkspaceLayout>,
    tenancy_config: TenancyConfig,

    #[dill::component(explicit)]
    dataset_refs: Vec<odf::DatasetRef>,

    #[dill::component(explicit)]
    browse: bool,

    #[dill::component(explicit)]
    output_format: Option<LineageOutputFormat>,
}

impl InspectLineageCommand {
    fn get_visitor(&self) -> Box<dyn LineageVisitor> {
        match self.output_format {
            None => {
                if self.output_config.is_tty {
                    if self.browse {
                        Box::new(HtmlBrowseVisitor::new(
                            self.workspace_layout.run_info_dir.join("lineage.html"),
                            self.tenancy_config,
                        ))
                    } else {
                        Box::new(ShellVisitor::new(self.tenancy_config))
                    }
                } else {
                    Box::new(CsvVisitor::new(self.tenancy_config))
                }
            }
            Some(LineageOutputFormat::Shell) => Box::new(ShellVisitor::new(self.tenancy_config)),
            Some(LineageOutputFormat::Dot) => Box::new(DotVisitor::new(
                WriteAdapter(std::io::stdout()),
                self.tenancy_config,
            )),
            Some(LineageOutputFormat::Csv) => Box::new(CsvVisitor::new(self.tenancy_config)),
            Some(LineageOutputFormat::Html) => Box::new(HtmlVisitor::new(
                WriteAdapter(std::io::stdout()),
                self.tenancy_config,
            )),
        }
    }
}

// TODO: Support temporality and evolution
#[async_trait::async_trait(?Send)]
impl Command for InspectLineageCommand {
    async fn run(&self) -> Result<(), CLIError> {
        use futures::{StreamExt, TryStreamExt};
        let mut dataset_handles: Vec<_> = if self.dataset_refs.is_empty() {
            self.dataset_registry
                .all_dataset_handles()
                .try_collect()
                .await?
        } else {
            futures::stream::iter(&self.dataset_refs)
                .then(|r| self.dataset_registry.resolve_dataset_handle_by_ref(r))
                .try_collect()
                .await
                .map_err(CLIError::failure)?
        };

        dataset_handles.sort_by(odf::DatasetHandle::cmp_by_alias);

        let mut visitor = self.get_visitor();
        visitor.begin();
        for dataset_handle in dataset_handles {
            self.provenance_svc
                .get_dataset_lineage(
                    &dataset_handle.as_local_ref(),
                    visitor.as_mut(),
                    LineageOptions {},
                )
                .await
                .map_err(CLIError::failure)?;
        }
        visitor.done().map_err(CLIError::failure)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::TryStreamExt;
use kamu::domain::TenancyConfig;
use kamu_auth_rebac::RebacDatasetRegistryFacade;
use kamu_datasets::{DatasetPermission, DatasetRegistry};

use super::{CLIError, Command};
use crate::output::{
    AsciiRenderer,
    JsonLayout,
    JsonRenderer,
    MetadataRenderer,
    OutputConfig,
    PagedAsciiRenderer,
    PagedYamlRenderer,
    YamlRenderer,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum MetadataLogOutputFormat {
    Shell,
    Yaml,

    /// Array of blocks, each in the YAML manifest shape plus its `blockHash`
    #[clap(name = "json")]
    Json,

    /// One JSON block object per line - easily splittable format
    #[clap(name = "ndjson")]
    NdJson,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn Command)]
pub struct LogCommand {
    output_config: Arc<OutputConfig>,
    dataset_registry: Arc<dyn DatasetRegistry>,
    rebac_dataset_registry_facade: Arc<dyn RebacDatasetRegistryFacade>,
    tenancy_config: TenancyConfig,

    #[dill::component(explicit)]
    dataset_ref: odf::DatasetRef,

    #[dill::component(explicit)]
    output_format: Option<MetadataLogOutputFormat>,

    #[dill::component(explicit)]
    filter: Option<String>,

    #[dill::component(explicit)]
    limit: usize,
}

impl LogCommand {
    fn filter_block(&self, block: &odf::MetadataBlock) -> bool {
        // Keep in sync with CLI parser
        // TODO: replace with bitfield enum
        if let Some(f) = &self.filter {
            match &block.event {
                odf::MetadataEvent::AddData(_) | odf::MetadataEvent::ExecuteTransform(_)
                    if f.contains("data") || f.contains("watermark") =>
                {
                    true
                }
                odf::MetadataEvent::Seed(_)
                | odf::MetadataEvent::SetPollingSource(_)
                | odf::MetadataEvent::SetTransform(_)
                | odf::MetadataEvent::SetVocab(_)
                    if f.contains("source") =>
                {
                    true
                }
                odf::MetadataEvent::AddData(_)
                | odf::MetadataEvent::ExecuteTransform(_)
                | odf::MetadataEvent::Seed(_)
                | odf::MetadataEvent::SetPollingSource(_)
                | odf::MetadataEvent::SetTransform(_)
                | odf::MetadataEvent::SetVocab(_)
                | odf::MetadataEvent::SetAttachments(_)
                | odf::MetadataEvent::SetInfo(_)
                | odf::MetadataEvent::SetLicense(_)
                | odf::MetadataEvent::SetDataSchema(_)
                | odf::MetadataEvent::AddPushSource(_)
                | odf::MetadataEvent::DisablePushSource(_)
                | odf::MetadataEvent::DisablePollingSource(_) => false,
            }
        } else {
            true
        }
    }
}

#[async_trait::async_trait(?Send)]
impl Command for LogCommand {
    async fn run(&self) -> Result<(), CLIError> {
        // TODO: Private Datasets: request not all
        //       Private Datasets: Checking dataset accessibility in `kamu` subcommands
        //       (multi-tenant workspace)
        //       https://github.com/kamu-data/kamu-cli/issues/1055
        let id_to_alias_lookup: BTreeMap<_, _> = self
            .dataset_registry
            .all_dataset_handles()
            .map_ok(|h| (h.did.clone(), self.tenancy_config.display_alias(&h)))
            .try_collect()
            .await?;

        let mut renderer: Box<dyn MetadataRenderer> = match (
            self.output_format,
            self.output_config.is_tty && self.output_config.verbosity_level == 0,
        ) {
            (None | Some(MetadataLogOutputFormat::Shell), true) => Box::new(
                PagedAsciiRenderer::new(id_to_alias_lookup, self.limit, self.tenancy_config),
            ),
            (None | Some(MetadataLogOutputFormat::Shell), false) => {
                Box::new(AsciiRenderer::new(id_to_alias_lookup, self.limit))
            }
            (Some(MetadataLogOutputFormat::Yaml), true) => {
                Box::new(PagedYamlRenderer::new(self.limit, self.tenancy_config))
            }
            (Some(MetadataLogOutputFormat::Yaml), false) => Box::new(YamlRenderer::new(self.limit)),
            (Some(MetadataLogOutputFormat::Json), _) => {
                Box::new(JsonRenderer::new(self.limit, JsonLayout::Array))
            }
            (Some(MetadataLogOutputFormat::NdJson), _) => {
                Box::new(JsonRenderer::new(self.limit, JsonLayout::Lines))
            }
        };

        let resolved_dataset = self
            .rebac_dataset_registry_facade
            .resolve_dataset_by_ref(&self.dataset_ref, DatasetPermission::Read)
            .await?;

        use odf::dataset::{MetadataChainExt, TryStreamExtExt};

        let blocks = Box::pin(
            resolved_dataset
                .as_metadata_chain()
                .iter_blocks()
                .filter_ok(|(_, b)| self.filter_block(b)),
        );

        renderer.show(resolved_dataset.get_handle(), blocks).await?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

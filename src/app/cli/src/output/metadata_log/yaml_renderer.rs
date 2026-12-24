// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::io::{self, Write};
use std::str;

use futures::{StreamExt, TryStreamExt};
use kamu::domain::TenancyConfig;

use super::MetadataRenderer;
use crate::{CLIError, WritePager};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct YamlRenderer {
    limit: usize,
}

impl YamlRenderer {
    pub fn new(limit: usize) -> Self {
        Self { limit }
    }

    async fn render_blocks(
        &self,
        output: &mut impl Write,
        blocks: odf::dataset::DynMetadataStream<'_>,
    ) -> Result<(), CLIError> {
        let mut blocks = blocks.take(self.limit);

        // TODO: We buffer output per block as writing directly to minus::Pager seems to
        // have a lot of overhead. In future we should improve its async paging support.
        let mut buf = Vec::new();

        while let Some((hash, block)) = blocks.try_next().await? {
            buf.clear();
            writeln!(buf, "---")?;
            writeln!(buf, "# Block: {hash}")?;
            Self::render_block(&mut buf, &hash, &block)?;
            writeln!(buf)?;

            output.write_all(&buf)?;
        }
        Ok(())
    }

    fn render_block(
        output: &mut impl Write,
        _hash: &odf::Multihash,
        block: &odf::MetadataBlock,
    ) -> Result<(), io::Error> {
        use odf::metadata::serde::MetadataBlockSerializer;
        use odf::metadata::serde::yaml::YamlMetadataBlockSerializer;

        let buf = YamlMetadataBlockSerializer.write_manifest(block).unwrap();

        writeln!(output, "{}", str::from_utf8(&buf).unwrap())
    }
}

#[async_trait::async_trait]
impl MetadataRenderer for YamlRenderer {
    async fn show<'a>(
        &'a mut self,
        _dataset_handle: &odf::DatasetHandle,
        blocks: odf::dataset::DynMetadataStream<'a>,
    ) -> Result<(), CLIError> {
        self.render_blocks(&mut io::stdout(), blocks).await?;
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct PagedYamlRenderer {
    limit: usize,
    tenancy_config: TenancyConfig,
}

impl PagedYamlRenderer {
    pub fn new(limit: usize, tenancy_config: TenancyConfig) -> Self {
        Self {
            limit,
            tenancy_config,
        }
    }
}

#[async_trait::async_trait]
impl MetadataRenderer for PagedYamlRenderer {
    async fn show<'a>(
        &'a mut self,
        dataset_handle: &odf::DatasetHandle,
        blocks: odf::dataset::DynMetadataStream<'a>,
    ) -> Result<(), CLIError> {
        let mut pager = minus::Pager::new();
        pager
            .set_prompt(
                self.tenancy_config
                    .display_alias(dataset_handle)
                    .to_string(),
            )
            .unwrap();

        {
            let mut write = WritePager(&mut pager);

            let renderer = YamlRenderer::new(self.limit);
            renderer.render_blocks(&mut write, blocks).await?;
            minus::page_all(pager).unwrap();
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

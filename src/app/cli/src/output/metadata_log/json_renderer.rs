// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::io::{self, Write};

use futures::{StreamExt, TryStreamExt};

use super::MetadataRenderer;
use crate::CLIError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy)]
pub(crate) enum JsonLayout {
    Array,
    Lines,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The YAML block manifest with the block hash that YAML keeps in a comment
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct JsonBlockRecord {
    block_hash: odf::Multihash,
    #[serde(flatten)]
    manifest: odf::serde::yaml::legacy::Manifest<odf::serde::yaml::datasets::MetadataBlock>,
}

impl JsonBlockRecord {
    pub fn new(block_hash: odf::Multihash, block: odf::MetadataBlock) -> Self {
        Self {
            block_hash,
            manifest: odf::serde::yaml::legacy::Manifest::from(block),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct JsonRenderer {
    limit: usize,
    layout: JsonLayout,
}

impl JsonRenderer {
    pub fn new(limit: usize, layout: JsonLayout) -> Self {
        Self { limit, layout }
    }

    async fn render_blocks(
        &self,
        output: &mut impl Write,
        blocks: odf::dataset::DynMetadataStream<'_>,
    ) -> Result<(), CLIError> {
        let mut blocks = blocks.take(self.limit);
        let mut buf = Vec::new();
        let mut is_first = true;

        match self.layout {
            JsonLayout::Array => output.write_all(b"[")?,
            JsonLayout::Lines => {}
        }

        while let Some((hash, block)) = blocks.try_next().await? {
            buf.clear();

            match self.layout {
                JsonLayout::Array if !is_first => buf.push(b','),
                JsonLayout::Array | JsonLayout::Lines => {}
            }

            serde_json::to_writer(&mut buf, &JsonBlockRecord::new(hash, block))
                .map_err(CLIError::critical)?;

            match self.layout {
                JsonLayout::Array => {}
                JsonLayout::Lines => buf.push(b'\n'),
            }

            output.write_all(&buf)?;
            is_first = false;
        }

        match self.layout {
            JsonLayout::Array => output.write_all(b"]\n")?,
            JsonLayout::Lines => {}
        }

        output.flush()?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl MetadataRenderer for JsonRenderer {
    async fn show<'a>(
        &'a mut self,
        _dataset_handle: &odf::DatasetHandle,
        blocks: odf::dataset::DynMetadataStream<'a>,
    ) -> Result<(), CLIError> {
        // Scripts often stop reading early (`| head`), and Rust ignores SIGPIPE, so
        // the write would fail with `BrokenPipe` - `pipecheck` lets the signal
        // terminate the process instead
        self.render_blocks(&mut pipecheck::wrap(io::stdout()), blocks)
            .await
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

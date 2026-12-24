// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use file_utils::MediaType;
use kamu::domain::*;
use kamu_datasets::{DatasetRegistry, ResolvedDataset};

use super::{CLIError, Command};
use crate::output::{OutputConfig, PushIngestProgress};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Command
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn Command)]
pub struct IngestCommand {
    output_config: Arc<OutputConfig>,
    tenancy_config: TenancyConfig,
    data_format_reg: Arc<dyn DataFormatRegistry>,
    dataset_registry: Arc<dyn DatasetRegistry>,
    pull_source_resolver: Arc<dyn DatasetPullSourceResolver>,
    push_ingest_data_use_case: Arc<dyn PushIngestDataUseCase>,

    #[dill::component(explicit)]
    dataset_ref: odf::DatasetRef,

    #[dill::component(explicit)]
    files_refs: Vec<String>,

    #[dill::component(explicit)]
    source_name: Option<String>,

    #[dill::component(explicit)]
    event_time: Option<String>,

    #[dill::component(explicit)]
    stdin: bool,

    #[dill::component(explicit)]
    recursive: bool,

    #[dill::component(explicit)]
    input_format: Option<String>,
}

impl IngestCommand {
    fn path_to_url(path: &str) -> Result<url::Url, CLIError> {
        let p = PathBuf::from(path)
            .canonicalize()
            .map_err(|e| CLIError::usage_error(format!("Invalid path {path}: {e}")))?;
        url::Url::from_file_path(p)
            .map_err(|_| CLIError::usage_error(format!("Invalid path {path}")))
    }

    async fn ensure_valid_push_target(
        &self,
        dataset_handle: &odf::DatasetHandle,
    ) -> Result<ResolvedDataset, CLIError> {
        if self
            .pull_source_resolver
            .has_pull_source(dataset_handle)
            .await?
        {
            return Err(CLIError::usage_error(
                "Ingesting data into a dataset that is pulled from a remote will cause histories \
                 to diverge. See its pull aliases with `kamu repo alias list`",
            ));
        }

        let resolved_dataset = self
            .dataset_registry
            .get_dataset_by_handle(dataset_handle)
            .await;

        if resolved_dataset.get_kind() != odf::DatasetKind::Root {
            return Err(CLIError::usage_error(
                "Ingesting data available for root datasets only",
            ));
        }
        Ok(resolved_dataset)
    }

    fn get_media_type(&self) -> Result<Option<MediaType>, CLIError> {
        let Some(short_name) = &self.input_format else {
            return Ok(None);
        };

        let short_name_lower = short_name.to_lowercase();

        for fmt in self.data_format_reg.list_formats() {
            if fmt.short_name.to_lowercase() == short_name_lower {
                return Ok(Some(fmt.media_type.to_owned()));
            }
        }

        Err(CLIError::usage_error(format!(
            "Unsupported format {short_name}"
        )))
    }
}

#[async_trait::async_trait(?Send)]
impl Command for IngestCommand {
    async fn run(&self) -> Result<(), CLIError> {
        match (self.stdin, !self.files_refs.is_empty()) {
            (false, false) | (true, true) => Err(CLIError::usage_error(
                "Specify a list of files or pass --stdin",
            )),
            _ => Ok(()),
        }?;

        // TODO: `kamu ingest`: implement `--recursive` mode
        //        https://github.com/kamu-data/kamu-cli/issues/886
        if self.recursive {
            unimplemented!("Sorry, recursive ingest is not yet implemented")
        }

        let dataset_handle = self
            .dataset_registry
            .resolve_dataset_handle_by_ref(&self.dataset_ref)
            .await
            .map_err(CLIError::failure)?;

        let target_dataset = self.ensure_valid_push_target(&dataset_handle).await?;

        let urls = if self.stdin {
            vec![url::Url::parse("file:///dev/fd/0").unwrap()]
        } else {
            self.files_refs
                .iter()
                .map(|path| Self::path_to_url(path))
                .collect::<Result<Vec<_>, _>>()?
        };

        let listener = if !self.output_config.is_tty
            || self.output_config.quiet
            || self.output_config.verbosity_level != 0
            || self.stdin
        {
            None
        } else {
            Some(Arc::new(PushIngestProgress::new(
                &dataset_handle,
                self.tenancy_config,
                Arc::new(indicatif::MultiProgress::new()),
            )) as Arc<dyn PushIngestListener>)
        };

        let source_event_time: Option<DateTime<Utc>> = self
            .event_time
            .as_ref()
            .map(|s| DateTime::parse_from_rfc3339(s))
            .transpose()
            .map_err(CLIError::usage_error_from)?
            .map(Into::into);

        let mut updated = 0;
        for url in urls {
            let ingest_result = self
                .push_ingest_data_use_case
                .execute(
                    target_dataset.clone(),
                    DataSource::Url(url),
                    PushIngestDataUseCaseOptions {
                        source_name: self.source_name.clone(),
                        source_event_time,
                        is_ingest_from_upload: false,
                        media_type: self.get_media_type()?,
                        expected_head: None,
                        skip_quota_check: false,
                    },
                    listener.clone(),
                )
                .await
                .map_err(CLIError::failure)?;

            match ingest_result {
                PushIngestResult::UpToDate => (),
                PushIngestResult::Updated { .. } => updated += 1,
            }
        }

        if !self.output_config.quiet {
            if updated != 0 {
                eprintln!("{}", console::style("Dataset updated").green().bold());
            } else {
                eprintln!("{}", console::style("Dataset up-to-date").yellow().bold());
            }
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

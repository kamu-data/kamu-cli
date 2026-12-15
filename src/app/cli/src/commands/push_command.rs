// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use console::style as s;
use database_common_macros::transactional_method1;
use futures::TryStreamExt;
use kamu::domain::*;
use kamu::utils::datasets_filtering::filter_datasets_by_local_pattern;
use kamu_datasets::DatasetRegistry;
use odf::DatasetRefUnresolvedError;

use super::{BatchError, CLIError, Command};
use crate::output::{OutputConfig, PrettyPushProgress};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Command
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn Command)]
pub struct PushCommand {
    tenancy_config: TenancyConfig,
    push_dataset_use_case: Arc<dyn PushDatasetUseCase>,
    catalog: dill::Catalog,

    #[dill::component(explicit)]
    refs: Vec<odf::DatasetRefPattern>,

    #[dill::component(explicit)]
    all: bool,

    #[dill::component(explicit)]
    recursive: bool,

    #[dill::component(explicit)]
    add_aliases: bool,

    #[dill::component(explicit)]
    force: bool,

    #[dill::component(explicit)]
    to: Option<odf::DatasetPushTarget>,

    #[dill::component(explicit)]
    new_dataset_visibility: Option<odf::DatasetVisibility>,

    #[dill::component(explicit)]
    output_config: Arc<OutputConfig>,
}

impl PushCommand {
    async fn do_push(
        &self,
        listener: Option<Arc<dyn SyncMultiListener>>,
    ) -> Result<Vec<PushResponse>, CLIError> {
        let dataset_handles = self.get_filtered_datasets().await?;

        self.push_dataset_use_case
            .execute_multi(
                dataset_handles,
                PushMultiOptions {
                    all: self.all,
                    recursive: self.recursive,
                    add_aliases: self.add_aliases,
                    sync_options: self.sync_options(),
                    remote_target: self.to.clone(),
                },
                listener,
            )
            .await
            .map_err(CLIError::failure)
    }

    /// The pushed dataset and its destination as shown to users
    fn describe_response(&self, response: &PushResponse) -> String {
        let local_alias = response
            .local_handle
            .as_ref()
            .map(|handle| self.tenancy_config.display_alias(handle));
        match (local_alias, &response.target) {
            (Some(local_alias), None) => local_alias.to_string(),
            (None, Some(target)) => target.to_string(),
            (Some(local_alias), Some(target)) => format!("{local_alias} to {target}"),
            (None, None) => "???".to_string(),
        }
    }

    fn sync_options(&self) -> SyncOptions {
        SyncOptions {
            force: self.force,
            dataset_visibility: self
                .new_dataset_visibility
                .unwrap_or(odf::DatasetVisibility::Private),
            ..SyncOptions::default()
        }
    }

    async fn push_with_progress(&self) -> Result<Vec<PushResponse>, CLIError> {
        let progress = PrettyPushProgress::new(self.tenancy_config);
        let listener = Arc::new(progress.clone());
        self.do_push(Some(listener.clone())).await
    }

    #[transactional_method1(dataset_registry: Arc<dyn DatasetRegistry>)]
    async fn get_filtered_datasets(
        &self,
    ) -> Result<Vec<odf::DatasetHandle>, DatasetRefUnresolvedError> {
        if !self.all {
            filter_datasets_by_local_pattern(dataset_registry.as_ref(), self.refs.clone())
                .try_collect()
                .await
        } else {
            Ok(vec![])
        }
    }
}

#[async_trait::async_trait(?Send)]
impl Command for PushCommand {
    async fn validate_args(&self) -> Result<(), CLIError> {
        if self.refs.is_empty() && !self.all {
            return Err(CLIError::usage_error("Specify a dataset or pass --all"));
        }

        if self.refs.len() > 1 && self.to.is_some() {
            return Err(CLIError::usage_error(
                "Cannot specify multiple datasets when using --to",
            ));
        }

        Ok(())
    }

    async fn run(&self) -> Result<(), CLIError> {
        let push_results = if self.output_config.is_tty
            && self.output_config.verbosity_level == 0
            && !self.output_config.quiet
        {
            self.push_with_progress().await
        } else {
            self.do_push(None).await
        }?;

        let mut updated = 0;
        let mut up_to_date = 0;
        let mut errors = 0;

        for res in &push_results {
            match &res.result {
                Ok(sync_result) => match sync_result {
                    SyncResult::UpToDate => up_to_date += 1,
                    SyncResult::Updated { .. } => updated += 1,
                },
                Err(_) => errors += 1,
            }
        }

        if !self.output_config.quiet {
            if updated != 0 {
                eprintln!(
                    "{}",
                    s(format!("{updated} dataset(s) pushed")).green().bold()
                );
            }
            if up_to_date != 0 {
                if self.new_dataset_visibility.is_some() {
                    eprintln!(
                        "{}",
                        s("Dataset(s) have already been pushed -- the visibility marker ignored")
                            .yellow()
                            .bold()
                    );
                }

                eprintln!(
                    "{}",
                    s(format!("{up_to_date} dataset(s) up-to-date"))
                        .yellow()
                        .bold()
                );
            }
        }

        if errors != 0 {
            Err(BatchError::new(
                format!("Failed to push {errors} dataset(s)"),
                push_results
                    .into_iter()
                    .filter(|res| res.result.is_err())
                    .map(|res| {
                        let push_err = format!("Failed to push {}", self.describe_response(&res));
                        let err = res.result.err().unwrap();
                        (err, push_err)
                    }),
            )
            .into())
        } else {
            Ok(())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

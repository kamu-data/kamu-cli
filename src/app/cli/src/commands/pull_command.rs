// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::sync::Arc;

use database_common_macros::transactional_method2;
use futures::TryStreamExt;
use kamu::domain::*;
use kamu::utils::datasets_filtering::filter_datasets_by_any_pattern;
use kamu_accounts::CurrentAccountSubject;
use kamu_datasets::{DatasetPermission, DatasetPermissionMissingError, DatasetRegistry};
use odf::{DatasetRefAny, DatasetRefUnresolvedError};

use super::{BatchError, CLIError, Command};
use crate::output::{OutputConfig, PrettyPullProgress};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Command
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn Command)]
pub struct PullCommand {
    output_config: Arc<OutputConfig>,
    pull_dataset_use_case: Arc<dyn PullDatasetUseCase>,
    catalog: dill::Catalog,
    tenancy_config: TenancyConfig,
    current_account_subject: Arc<CurrentAccountSubject>,

    #[dill::component(explicit)]
    refs: Vec<odf::DatasetRefAnyPattern>,

    #[dill::component(explicit)]
    all: bool,

    #[dill::component(explicit)]
    recursive: bool,

    #[dill::component(explicit)]
    fetch_uncacheable: bool,

    #[dill::component(explicit)]
    as_name: Option<odf::DatasetName>,

    #[dill::component(explicit)]
    add_aliases: bool,

    #[dill::component(explicit)]
    force: bool,

    #[dill::component(explicit)]
    reset_derivatives_on_diverged_input: bool,

    #[dill::component(explicit)]
    new_dataset_visibility: odf::DatasetVisibility,
}

impl PullCommand {
    async fn sync_from(
        &self,
        listener: Option<Arc<dyn PullMultiListener>>,
        local_name: &odf::DatasetName,
    ) -> Result<Vec<PullResponse>, CLIError> {
        let remote_ref = match self.refs[0].as_dataset_ref_any() {
            Some(dataset_ref_any) => dataset_ref_any.as_remote_ref(|_| true).map_err(|_| {
                CLIError::usage_error("When using --as reference should point to a remote dataset")
            })?,
            None => {
                return Err(CLIError::usage_error(
                    "When using --as reference should not point to wildcard pattern",
                ));
            }
        };

        self.pull_dataset_use_case
            .execute_multi(
                vec![PullRequest::remote(
                    remote_ref,
                    Some(odf::DatasetAlias::new(
                        match self.tenancy_config {
                            TenancyConfig::MultiTenant => {
                                Some(self.current_account_subject.account_name().clone())
                            }
                            TenancyConfig::SingleTenant => None,
                        },
                        local_name.clone(),
                    )),
                )],
                PullOptions {
                    add_aliases: self.add_aliases,
                    sync_options: SyncOptions {
                        dataset_visibility: self.new_dataset_visibility,
                        force: self.force,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                listener,
            )
            .await
            .map_err(CLIError::failure)
    }

    async fn pull_multi(
        &self,
        listener: Option<Arc<dyn PullMultiListener>>,
        current_account_name: &odf::AccountName,
    ) -> Result<Vec<PullResponse>, CLIError> {
        let dataset_any_refs = self.get_filtered_datasets(current_account_name).await?;

        let options = PullOptions {
            recursive: self.recursive,
            add_aliases: self.add_aliases,
            ingest_options: PollingIngestOptions {
                fetch_uncacheable: self.fetch_uncacheable,
                schema_inference: SchemaInferenceOpts::default(),
            },
            exhaust_sources: true,
            transform_options: TransformOptions {
                reset_derivatives_on_diverged_input: self.reset_derivatives_on_diverged_input,
            },
            sync_options: SyncOptions {
                force: self.force,
                dataset_visibility: self.new_dataset_visibility,
                ..SyncOptions::default()
            },
        };

        if self.all {
            self.pull_dataset_use_case
                .execute_all_owned(options, listener)
                .await
                .map_err(CLIError::failure)
        } else {
            let requests = dataset_any_refs
                .into_iter()
                .map(|r| {
                    PullRequest::from_any_ref(&r, |_| {
                        self.tenancy_config == TenancyConfig::SingleTenant
                    })
                })
                .collect();

            self.pull_dataset_use_case
                .execute_multi(requests, options, listener)
                .await
                .map_err(CLIError::failure)
        }
    }

    async fn pull_with_progress(&self) -> Result<Vec<PullResponse>, CLIError> {
        let pull_progress = PrettyPullProgress::new(self.fetch_uncacheable, self.tenancy_config);
        let listener = Arc::new(pull_progress.clone());
        self.pull(Some(listener)).await
    }

    async fn pull(
        &self,
        listener: Option<Arc<dyn PullMultiListener>>,
    ) -> Result<Vec<PullResponse>, CLIError> {
        if let Some(local_name) = &self.as_name {
            self.sync_from(listener, local_name).await
        } else {
            let current_account_name = self.current_account_subject.account_name();
            self.pull_multi(listener, current_account_name).await
        }
    }

    fn describe_response(&self, pr: &PullResponse) -> String {
        let local_ref = pr.maybe_local_ref.as_ref().map(Cow::Borrowed).or(pr
            .maybe_original_request
            .as_ref()
            .and_then(PullRequest::local_ref));
        let remote_ref = pr.maybe_remote_ref.as_ref().or(pr
            .maybe_original_request
            .as_ref()
            .and_then(|r| r.remote_ref()));
        let local_ref = local_ref.map(|r| self.tenancy_config.display_ref(&r));
        match (local_ref, remote_ref) {
            (Some(local_ref), Some(remote_ref)) => {
                format!("sync {local_ref} from {remote_ref}")
            }
            (None, Some(remote_ref)) => format!("sync dataset from {remote_ref}"),
            (Some(local_ref), None) => format!("pull {local_ref}"),
            _ => "???".to_string(),
        }
    }

    #[transactional_method2(dataset_registry: Arc<dyn DatasetRegistry>, search_svc: Arc<dyn SearchServiceRemote>)]
    async fn get_filtered_datasets(
        &self,
        current_account_name: &odf::AccountName,
    ) -> Result<Vec<DatasetRefAny>, DatasetRefUnresolvedError> {
        if !self.all {
            filter_datasets_by_any_pattern(
                dataset_registry.as_ref(),
                search_svc,
                self.refs.clone(),
                current_account_name,
                self.tenancy_config,
            )
            .try_collect()
            .await
        } else {
            Ok(vec![])
        }
    }
}

#[async_trait::async_trait(?Send)]
impl Command for PullCommand {
    async fn run(&self) -> Result<(), CLIError> {
        match (self.refs.len(), self.recursive, self.all, &self.as_name) {
            (0, _, false, _) => Err(CLIError::usage_error("Specify a dataset or pass --all")),
            (0, false, true, None) => Ok(()),
            (1, false, false, _) if self.refs.len() == 1 => Ok(()),
            (refs, _, false, None) if refs > 0 => Ok(()),
            _ => Err(CLIError::usage_error(
                "Invalid combination of arguments".to_owned(),
            )),
        }?;

        let pull_results = if self.output_config.is_tty
            && self.output_config.verbosity_level == 0
            && !self.output_config.quiet
        {
            self.pull_with_progress().await?
        } else {
            self.pull(None).await?
        };

        let mut updated = 0;
        let mut up_to_date = 0;
        let mut errors = 0;

        for res in &pull_results {
            match &res.result {
                Ok(r) => match r {
                    PullResult::UpToDate(_) => up_to_date += 1,
                    PullResult::Updated { .. } => updated += 1,
                },
                Err(_) => errors += 1,
            }
        }

        if updated != 0 && !self.output_config.quiet {
            eprintln!(
                "{}",
                console::style(format!("{updated} dataset(s) updated"))
                    .green()
                    .bold()
            );
        }
        if up_to_date != 0 && !self.output_config.quiet {
            eprintln!(
                "{}",
                console::style(format!("{up_to_date} dataset(s) up-to-date"))
                    .yellow()
                    .bold()
            );
        }
        if errors != 0 {
            Err(BatchError::new(
                format!("Failed to update {errors} dataset(s)"),
                pull_results
                    .into_iter()
                    .filter(|res| res.result.is_err())
                    .map(|res| {
                        let ctx = format!("Failed to {}", self.describe_response(&res));
                        let err = res.result.err().map(sanitize_pull_error).unwrap();

                        (err, ctx)
                    }),
            )
            .into())
        } else {
            Ok(())
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Reports a dataset the account may not read as not found, so its existence
/// stays hidden. A dataset it can read but not update keeps the permission
/// error
fn sanitize_pull_error(original_pull_error: PullError) -> PullError {
    if let PullError::Access(odf::AccessError::Unauthorized(forbidden_error)) = &original_pull_error
        && let Some(permissions_error) =
            forbidden_error.downcast_ref::<DatasetPermissionMissingError>()
    {
        match permissions_error.permission {
            DatasetPermission::Read => {
                let dataset_ref = permissions_error.dataset_ref.clone();
                return PullError::NotFound(odf::DatasetNotFoundError { dataset_ref });
            }
            DatasetPermission::Write | DatasetPermission::Maintain | DatasetPermission::Own => {}
        }
    }

    original_pull_error
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

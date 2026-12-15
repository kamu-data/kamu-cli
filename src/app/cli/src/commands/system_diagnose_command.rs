// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use console::style;
use container_runtime::ContainerRuntime;
use kamu::domain::{TenancyConfig, VerifyJob};

use super::{CLIError, Command};
use crate::WorkspaceService;
use crate::diagnostics::{
    CheckContainerRuntimeImagePull,
    CheckContainerRuntimeIsInstalled,
    CheckContainerRuntimeRootlessRun,
    CheckContainerRuntimeVolumeMount,
    CheckWorkspaceConsistent,
    DiagnosticCheck,
};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

const SUCCESS_MESSAGE: &str = "ok";
const FAILED_MESSAGE: &str = "failed";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[dill::component]
#[dill::interface(dyn Command)]
pub struct SystemDiagnoseCommand {
    catalog: dill::Catalog,
    verify_job: Arc<dyn VerifyJob>,
    container_runtime: Arc<ContainerRuntime>,
    workspace_svc: Arc<WorkspaceService>,
    tenancy_config: TenancyConfig,
}

impl SystemDiagnoseCommand {
    fn run_info_dir(&self) -> Option<PathBuf> {
        if !self.workspace_svc.is_in_workspace() {
            return None;
        }
        Some(self.workspace_svc.layout().unwrap().run_info_dir.clone())
    }
}

#[async_trait::async_trait(?Send)]
impl Command for SystemDiagnoseCommand {
    async fn run(&self) -> Result<(), CLIError> {
        let mut out = std::io::stdout();

        let mut diagnostic_checks: Vec<Box<dyn DiagnosticCheck>> = vec![
            Box::new(CheckContainerRuntimeIsInstalled {
                container_runtime: self.container_runtime.clone(),
                run_info_dir: self.run_info_dir(),
            }),
            Box::new(CheckContainerRuntimeImagePull {
                container_runtime: self.container_runtime.clone(),
            }),
            Box::new(CheckContainerRuntimeRootlessRun {
                container_runtime: self.container_runtime.clone(),
                run_info_dir: self.run_info_dir(),
            }),
            Box::new(CheckContainerRuntimeVolumeMount {
                container_runtime: self.container_runtime.clone(),
                run_info_dir: self.run_info_dir(),
            }),
        ];
        // Add checks which required workspace initialization
        if self.workspace_svc.is_in_workspace() {
            diagnostic_checks.push(Box::new(CheckWorkspaceConsistent {
                catalog: self.catalog.clone(),
                verify_job: self.verify_job.clone(),
                tenancy_config: self.tenancy_config,
            }));
        }
        let mut is_err = false;

        for diagnostic_check in &diagnostic_checks {
            write!(out, "{}... ", diagnostic_check.name())?;
            match diagnostic_check.run().await {
                Ok(_) => writeln!(out, "{}", style(SUCCESS_MESSAGE).green())?,
                Err(err) => {
                    is_err = true;
                    writeln!(out, "{}", style(FAILED_MESSAGE).red())?;
                    writeln!(out, "{}", style(err.to_string()).red())?;
                }
            }
        }

        if !self.workspace_svc.is_in_workspace() {
            writeln!(out, "{}", style("Directory is not kamu workspace").yellow())?;
            writeln!(
                out,
                "{}",
                style("Run `kamu init` command to initialize a new workspace").yellow()
            )?;
        }
        if !is_err {
            writeln!(out, "{}", style("Kamu environment is healthy").green())?;
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

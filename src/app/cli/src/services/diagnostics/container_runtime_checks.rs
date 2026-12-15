// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::env;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;

use container_runtime::{ContainerRuntime, RunArgs};
use file_utils::OwnedFile;
use internal_error::ResultIntoInternal;
use kamu::utils::docker_images::BUSYBOX;
use random_strings::get_random_name;

use super::{CommandExecError, DiagnosticCheck, DiagnosticCheckError};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct CheckContainerRuntimeIsInstalled {
    pub container_runtime: Arc<ContainerRuntime>,
    pub run_info_dir: Option<PathBuf>,
}

#[async_trait::async_trait]
impl DiagnosticCheck for CheckContainerRuntimeIsInstalled {
    fn name(&self) -> String {
        format!("{} installed", self.container_runtime.config.runtime)
    }

    fn stderr_file_path(&self, run_info_dir: &Path) -> PathBuf {
        run_info_dir.join("kamu.diagnose-stderr-installed.log")
    }

    async fn run(&self) -> Result<(), DiagnosticCheckError> {
        let mut command = self.container_runtime.info();
        let mut err_output = vec![];
        if let Some(run_info_dir) = self.run_info_dir.as_ref() {
            command.stderr(File::create(self.stderr_file_path(run_info_dir))?);
            err_output.push(self.stderr_file_path(run_info_dir));
        }
        let command_res = command.output().await.int_err()?;
        handle_output_result(command_res, err_output)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct CheckContainerRuntimeImagePull {
    pub container_runtime: Arc<ContainerRuntime>,
}

#[async_trait::async_trait]
impl DiagnosticCheck for CheckContainerRuntimeImagePull {
    fn name(&self) -> String {
        format!("{} can pull images", self.container_runtime.config.runtime)
    }

    fn stderr_file_path(&self, _: &Path) -> PathBuf {
        unimplemented!()
    }

    async fn run(&self) -> Result<(), DiagnosticCheckError> {
        self.container_runtime
            .pull_image(BUSYBOX, None)
            .await
            .int_err()?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct CheckContainerRuntimeRootlessRun {
    pub container_runtime: Arc<ContainerRuntime>,
    pub run_info_dir: Option<PathBuf>,
}

#[async_trait::async_trait]
impl DiagnosticCheck for CheckContainerRuntimeRootlessRun {
    fn name(&self) -> String {
        format!(
            "{} rootless run check",
            self.container_runtime.config.runtime
        )
    }

    fn stderr_file_path(&self, run_info_dir: &Path) -> PathBuf {
        run_info_dir.join("kamu.diagnose-stderr-rootless.log")
    }

    async fn run(&self) -> Result<(), DiagnosticCheckError> {
        let run_args = RunArgs {
            image: BUSYBOX.to_string(),
            container_name: Some(get_random_name(Some("kamu-check-rootless-run-"), 10)),
            ..RunArgs::default()
        };

        let mut command = self.container_runtime.run_cmd(run_args);
        let mut err_output = vec![];
        if let Some(run_info_dir) = self.run_info_dir.as_ref() {
            command.stderr(File::create(self.stderr_file_path(run_info_dir))?);
            err_output.push(self.stderr_file_path(run_info_dir));
        }
        let command_res = command.output().await.int_err()?;
        handle_output_result(command_res, err_output)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

pub(crate) struct CheckContainerRuntimeVolumeMount {
    pub container_runtime: Arc<ContainerRuntime>,
    pub run_info_dir: Option<PathBuf>,
}

#[async_trait::async_trait]
impl DiagnosticCheck for CheckContainerRuntimeVolumeMount {
    fn name(&self) -> String {
        format!(
            "{} volume mounts work",
            self.container_runtime.config.runtime
        )
    }

    fn stderr_file_path(&self, run_info_dir: &Path) -> PathBuf {
        run_info_dir.join("kamu.diagnose-stderr-volume.log")
    }

    async fn run(&self) -> Result<(), DiagnosticCheckError> {
        let dir_to_mount = env::current_dir()?;
        let file_path = dir_to_mount.join("tmp.txt");
        let _ = File::create(file_path.clone())?;
        let _ = OwnedFile::new(file_path);
        let run_args = RunArgs {
            image: BUSYBOX.to_string(),
            container_name: Some(get_random_name(Some("kamu-check-volume-mount-"), 10)),
            ..RunArgs::default()
        };

        let mut command = self.container_runtime.run_cmd(run_args);
        let mut err_output = vec![];
        if let Some(run_info_dir) = self.run_info_dir.as_ref() {
            command.stderr(File::create(self.stderr_file_path(run_info_dir))?);
            err_output.push(self.stderr_file_path(run_info_dir));
        }
        let command_res = command.output().await.int_err()?;
        handle_output_result(command_res, err_output)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn handle_output_result(
    result: Output,
    stderr_file_path: Vec<PathBuf>,
) -> Result<(), DiagnosticCheckError> {
    if result.status.success() {
        Ok(())
    } else {
        let err_msg = String::from_utf8(result.stderr).map_err(|e| {
            DiagnosticCheckError::Failed(CommandExecError::new(
                stderr_file_path.clone(),
                "Cannot parse command execution error".to_string(),
                e.to_string(),
            ))
        })?;

        Err(DiagnosticCheckError::Failed(CommandExecError::new(
            stderr_file_path,
            "Container runtime command unavailable".to_string(),
            err_msg,
        )))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

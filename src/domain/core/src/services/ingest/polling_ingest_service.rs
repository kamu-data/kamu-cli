// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::backtrace::Backtrace;
use std::path::PathBuf;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use container_runtime::ImagePullError;
use internal_error::{BoxedError, InternalError};
use kamu_datasets::{FindDatasetEnvVarError, ResolvedDataset};
use thiserror::Error;

use crate::engine::{EngineError, ProcessError, normalize_logs};
use crate::*;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Service
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg_attr(feature = "testing", mockall::automock)]
#[async_trait::async_trait]
pub trait PollingIngestService: Send + Sync {
    /// Runs one iteration of a plan from [`PollingIngestPlanner`] and appends
    /// the new blocks without moving `HEAD`; the caller commits `HEAD` from
    /// `old_head` to `new_head` and reports the outcome. The listener gets
    /// `begin` and progress. `operation_id` names the attempt's working
    /// directory, which only a failed attempt keeps.
    async fn ingest(
        &self,
        target: ResolvedDataset,
        plan: PollingIngestPlan,
        options: PollingIngestOptions,
        env_vars: &IngestEnvVars,
        operation_id: &str,
        maybe_listener: Option<Arc<dyn PollingIngestListener>>,
    ) -> Result<PollingIngestResult, PollingIngestError>;
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Default)]
pub struct PollingIngestOptions {
    /// Fetch latest data from uncacheable data sources
    pub fetch_uncacheable: bool,
    /// Records after which a source that can resume stops and leaves the rest
    /// for the next iteration, instead of the configured number
    pub target_records_per_slice: Option<u64>,
    /// Schema inference configuration
    pub schema_inference: SchemaInferenceOpts,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub struct SchemaInferenceOpts {
    /// Whether to auto-rename a column if it conflicts with one of the system
    /// columns
    pub rename_on_conflict_with_system_column: bool,
    /// Whether to attempt to coerce the event time column into a timestamp
    pub coerce_event_time_column_type: bool,
}

impl Default for SchemaInferenceOpts {
    fn default() -> Self {
        Self {
            rename_on_conflict_with_system_column: true,
            coerce_event_time_column_type: true,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone)]
pub enum PollingIngestResult {
    UpToDate {
        /// The dataset has data but its source records no state to compare
        /// with, so a change cannot be detected without fetching
        uncacheable: bool,
    },
    Updated {
        old_head: odf::Multihash,
        new_head: odf::Multihash,
        /// The source has more data than this iteration fetched
        has_more: bool,
        uncacheable: bool,
        /// Blocks, records and watermark between `old_head` and `new_head`
        increment: odf::dataset::MetadataChainIncrementInterval,
        /// Source state recorded by the new blocks
        new_source_state: Option<odf::metadata::SourceState>,
        /// Writer state after the new blocks, to plan the next iteration from
        /// once `HEAD` is committed
        metadata_state: Box<DataWriterMetadataState>,
    },
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Listener
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumCount)]
pub enum PollingIngestStage {
    CheckCache,
    Fetch,
    Prepare,
    Read,
    Preprocess,
    Commit,
}

/// Progress of a polling ingest. The ingest service reports `begin` and the
/// progress of each iteration; the pull reports `success` once an iteration
/// is committed, and ends with `error` or `no_polling_source` otherwise
pub trait PollingIngestListener: Send + Sync {
    fn begin(&self) {}
    fn on_cache_hit(&self, _created_at: &DateTime<Utc>) {}
    fn on_stage_progress(&self, _stage: PollingIngestStage, _progress: u64, _out_of: TotalSteps) {}
    fn success(&self, _result: &PollingIngestResult) {}
    fn error(&self, _error: &PullError) {}
    /// The dataset defines no polling source, so there is nothing to ingest
    fn no_polling_source(&self) {}

    fn get_pull_image_listener(self: Arc<Self>) -> Option<Arc<dyn PullImageListener>> {
        None
    }

    fn get_engine_provisioning_listener(
        self: Arc<Self>,
    ) -> Option<Arc<dyn EngineProvisioningListener>> {
        None
    }
}

pub enum TotalSteps {
    Unknown,
    Exact(u64),
}

pub struct NullPollingIngestListener;
impl PollingIngestListener for NullPollingIngestListener {}

pub trait PollingIngestMultiListener: Send + Sync {
    fn begin_ingest(
        &self,
        _dataset: &odf::DatasetHandle,
    ) -> Option<Arc<dyn PollingIngestListener>> {
        None
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
// Errors
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug)]
#[error("Environment variable {name} not set")]
pub struct IngestParameterNotFound {
    pub name: String,
}

impl IngestParameterNotFound {
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }
}

#[derive(Error, Debug)]
#[error("Invalid environment variable {name} format '{value}'")]
pub struct InvalidIngestParameterFormat {
    pub name: String,
    pub value: String,
}

impl InvalidIngestParameterFormat {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

/// The fetch step cannot be carried out as written, so fetching again fails
/// the same way
#[derive(Error, Debug)]
#[error("Invalid fetch step")]
pub struct InvalidFetchStepError {
    #[source]
    pub source: BoxedError,
}

impl InvalidFetchStepError {
    pub fn new(source: impl Into<BoxedError>) -> Self {
        Self {
            source: source.into(),
        }
    }
}

#[derive(Error, Debug)]
pub enum TemplateError {
    #[error(transparent)]
    ValueNotFound(TemplateValueNotFoundError),

    #[error(transparent)]
    InvalidPattern(TemplateInvalidPatternError),
}

#[derive(Error, Debug)]
#[error("Missing values for variable(s): '{template}'")]
pub struct TemplateValueNotFoundError {
    pub template: String,
}

impl TemplateValueNotFoundError {
    pub fn new(template: impl Into<String>) -> Self {
        Self {
            template: template.into(),
        }
    }
}

#[derive(Error, Debug)]
#[error("Invalid pattern '{pattern}' encountered")]
pub struct TemplateInvalidPatternError {
    pub pattern: String,
}

impl TemplateInvalidPatternError {
    pub fn new(pattern: impl Into<String>) -> Self {
        Self {
            pattern: pattern.into(),
        }
    }
}

// TODO: Revisit error granularity
#[derive(Debug, Error)]
pub enum PollingIngestError {
    #[error("Source is unreachable at {path}")]
    Unreachable {
        path: String,
        #[source]
        source: Option<BoxedError>,
    },

    #[error("Source not found at {path}")]
    NotFound {
        path: String,
        #[source]
        source: Option<BoxedError>,
    },

    #[error(transparent)]
    ImagePull(
        #[from]
        #[backtrace]
        ImagePullError,
    ),

    #[error(transparent)]
    ParameterNotFound(
        #[from]
        #[backtrace]
        IngestParameterNotFound,
    ),

    #[error(transparent)]
    ProcessError(
        #[from]
        #[backtrace]
        ProcessError,
    ),

    #[error(transparent)]
    PipeError(
        #[from]
        #[backtrace]
        PipeError,
    ),

    #[error(transparent)]
    ReadError(
        #[from]
        #[backtrace]
        ReadError,
    ),

    #[error("Engine provisioning error")]
    EngineProvisioningError(
        #[from]
        #[backtrace]
        EngineProvisioningError,
    ),

    #[error("Engine error")]
    EngineError(
        #[from]
        #[backtrace]
        EngineError,
    ),

    #[error(transparent)]
    BadInputSchema(
        #[from]
        #[backtrace]
        BadInputSchemaError,
    ),

    #[error(transparent)]
    IncompatibleSchema(
        #[from]
        #[backtrace]
        IncompatibleSchemaError,
    ),

    #[error(transparent)]
    MergeError(
        #[from]
        #[backtrace]
        MergeError,
    ),

    #[error(transparent)]
    ExecutionError(
        #[from]
        #[backtrace]
        ExecutionError,
    ),

    #[error(transparent)]
    DataValidation(
        #[from]
        #[backtrace]
        DataValidationError,
    ),

    #[error(transparent)]
    CommitError(
        #[from]
        #[backtrace]
        odf::dataset::CommitError,
    ),

    #[error(transparent)]
    InvalidParameterFormat(
        #[from]
        #[backtrace]
        InvalidIngestParameterFormat,
    ),

    #[error(transparent)]
    TemplateError(
        #[from]
        #[backtrace]
        TemplateError,
    ),

    #[error(transparent)]
    InvalidFetchStep(
        #[from]
        #[backtrace]
        InvalidFetchStepError,
    ),

    #[error(transparent)]
    Internal(
        #[from]
        #[backtrace]
        InternalError,
    ),
}

impl From<FindDatasetEnvVarError> for PollingIngestError {
    fn from(value: FindDatasetEnvVarError) -> Self {
        match value {
            FindDatasetEnvVarError::NotFound(e) => {
                Self::ParameterNotFound(IngestParameterNotFound::new(e.dataset_env_var_key))
            }
            FindDatasetEnvVarError::Internal(e) => Self::Internal(e),
        }
    }
}

impl PollingIngestError {
    /// Whether running the same ingest again could succeed. Errors caused by
    /// the source definition or by the fetched data fail the same way on a
    /// retry, which resumes from the same savepoint.
    pub fn is_recoverable(&self) -> bool {
        match self {
            Self::EngineError(e) => e.is_recoverable(),
            Self::EngineProvisioningError(e) => e.is_recoverable(),

            Self::ParameterNotFound(_)
            | Self::InvalidParameterFormat(_)
            | Self::TemplateError(_)
            | Self::InvalidFetchStep(_)
            | Self::ReadError(_)
            | Self::BadInputSchema(_)
            | Self::IncompatibleSchema(_)
            | Self::MergeError(_)
            | Self::ExecutionError(_)
            | Self::DataValidation(_) => false,

            Self::Unreachable { .. }
            | Self::NotFound { .. }
            | Self::ImagePull(_)
            | Self::ProcessError(_)
            | Self::PipeError(_)
            | Self::CommitError(_)
            | Self::Internal(_) => true,
        }
    }

    pub fn unreachable(path: impl Into<String>, source: Option<BoxedError>) -> Self {
        Self::Unreachable {
            path: path.into(),
            source,
        }
    }

    pub fn not_found(path: impl Into<String>, source: Option<BoxedError>) -> Self {
        Self::NotFound {
            path: path.into(),
            source,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Error)]
pub struct PipeError {
    commands: Vec<String>,
    source: BoxedError,
    backtrace: Backtrace,
    log_files: Vec<PathBuf>,
}

impl PipeError {
    pub fn new(
        log_files: Vec<PathBuf>,
        commands: Vec<String>,
        e: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            commands,
            log_files: normalize_logs(log_files),
            source: e.into(),
            backtrace: Backtrace::capture(),
        }
    }
}

impl std::fmt::Display for PipeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Pipe error: ")?;
        writeln!(f, "Commands: {} failed ", self.commands.join(";"))?;
        write!(f, "with message: {}", self.source)?;

        if !self.log_files.is_empty() {
            writeln!(f, ", see log files for details:")?;
            for path in &self.log_files {
                writeln!(f, "- {}", path.display())?;
            }
        }

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use container_runtime::ContainerRuntimeError;
    use datafusion::arrow::datatypes::Schema;
    use internal_error::ErrorIntoInternal;

    use super::*;
    use crate::UnsupportedEngineError;

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

    #[test]
    fn test_polling_ingest_error_recoverability() {
        let cases = [
            (
                PollingIngestError::unreachable("http://example.com/data.csv", None),
                true,
            ),
            (
                PollingIngestError::not_found("http://example.com/data.csv", None),
                true,
            ),
            (
                PollingIngestError::ImagePull(ImagePullError::runtime(
                    "ghcr.io/kamu-data/fetch:latest",
                    ContainerRuntimeError::from(std::io::Error::other("registry unavailable")),
                )),
                true,
            ),
            (
                PollingIngestError::ParameterNotFound(IngestParameterNotFound::new("API_KEY")),
                false,
            ),
            (
                PollingIngestError::ProcessError(ProcessError::new(Some(1), Vec::new())),
                true,
            ),
            (
                PollingIngestError::PipeError(PipeError::new(
                    Vec::new(),
                    vec!["jq .".to_string()],
                    std::io::Error::other("broken pipe"),
                )),
                true,
            ),
            (
                PollingIngestError::ReadError(BadInputError::new("unterminated quote").into()),
                false,
            ),
            (
                PollingIngestError::EngineProvisioningError(
                    UnsupportedEngineError {
                        engine_id: "cobol".to_string(),
                    }
                    .into(),
                ),
                false,
            ),
            (
                PollingIngestError::EngineProvisioningError(EngineProvisioningError::Internal(
                    "provisioning failed".int_err(),
                )),
                true,
            ),
            (
                PollingIngestError::EngineError(EngineError::invalid_query(
                    "unknown column",
                    Vec::new(),
                )),
                false,
            ),
            (
                PollingIngestError::EngineError(ProcessError::new(Some(1), Vec::new()).into()),
                true,
            ),
            (
                PollingIngestError::BadInputSchema(BadInputSchemaError::new(
                    "Column names are not unique",
                    Arc::new(Schema::empty()),
                )),
                false,
            ),
            (
                PollingIngestError::IncompatibleSchema(IncompatibleSchemaError::new(
                    "Schema of the new slice is not compatible",
                    Arc::new(Schema::empty()),
                    Arc::new(Schema::empty()),
                )),
                false,
            ),
            (
                PollingIngestError::MergeError(MergeError::Internal("merge failed".int_err())),
                false,
            ),
            (
                PollingIngestError::ExecutionError(ExecutionError::new(
                    "Cannot cast string 'abc' to value of Int64 type",
                )),
                false,
            ),
            (
                PollingIngestError::DataValidation(
                    InvalidValueError::new("value is not a valid DID").into(),
                ),
                false,
            ),
            (
                PollingIngestError::CommitError(odf::dataset::CommitError::Internal(
                    "storage unavailable".int_err(),
                )),
                true,
            ),
            (
                PollingIngestError::InvalidParameterFormat(InvalidIngestParameterFormat::new(
                    "PAGE_SIZE",
                    "many",
                )),
                false,
            ),
            (
                PollingIngestError::TemplateError(TemplateError::ValueNotFound(
                    TemplateValueNotFoundError::new("${{ env.API_KEY }}"),
                )),
                false,
            ),
            (
                PollingIngestError::InvalidFetchStep(InvalidFetchStepError::new(
                    "Container fetch steps are not allowed",
                )),
                false,
            ),
            (
                PollingIngestError::Internal("fetch container exited".int_err()),
                true,
            ),
        ];

        for (error, recoverable) in cases {
            assert_eq!(error.is_recoverable(), recoverable, "{error:?}");
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

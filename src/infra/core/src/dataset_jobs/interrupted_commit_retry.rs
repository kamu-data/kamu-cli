// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::InternalError;
use job_hooks::{JobError, JobHookError, MAX_INTERRUPTED_TRIES};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Runs a job's commit, each call of `commit` in a transaction of its own,
/// again while its hook reports [`JobHookError::Interrupted`]. After
/// [`MAX_INTERRUPTED_TRIES`] interrupted commits the job fails with an internal
/// error rather than an interruption, so that its caller does not run the whole
/// job again
pub(crate) async fn retry_interrupted_commit<E, F, Fut>(mut commit: F) -> Result<(), E>
where
    E: JobError + From<InternalError>,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), E>>,
{
    for _ in 0..MAX_INTERRUPTED_TRIES {
        let committed = commit().await;
        if let Some(JobHookError::Interrupted) = committed.as_ref().err().and_then(E::hook_error) {
            continue;
        }
        return committed;
    }

    Err(InternalError::new(format!(
        "Each of {MAX_INTERRUPTED_TRIES} attempts to commit was interrupted by another writer"
    ))
    .into())
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

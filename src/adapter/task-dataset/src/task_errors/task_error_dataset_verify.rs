// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use internal_error::{InternalError, ResultIntoInternal};
use kamu_task_system::{TaskError, TaskErrorPayload};

use crate::VerificationFailed;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

kamu_task_system::task_error_enum! {
    /// The dataset is inconsistent, so verifying it again finds the same
    pub enum TaskErrorDatasetVerify {
        Inconsistent(DatasetInconsistency),
    }
    => "VerifyDatasetError", recoverable: false
}

impl TaskErrorDatasetVerify {
    /// The error a flow records for a failed `Verify` task: typed when the
    /// dataset is inconsistent, general for any other failure
    pub fn task_error_of(
        failed: odf::metadata::tasks::TaskOutcomeFailed,
    ) -> Result<TaskError, InternalError> {
        if let Some(error) = &failed.error
            && let Some(verification_failed) = VerificationFailed::from_task_error(error)
        {
            return Ok(Self::Inconsistent(DatasetInconsistency {
                message: failed.message,
                details: verification_failed.int_err()?,
            })
            .into_task_error());
        }
        Ok(TaskError::general(failed.message, failed.recoverable))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DatasetInconsistency {
    pub message: String,
    pub details: VerificationFailed,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::VerificationProblem;

    #[test]
    fn test_inconsistency_task_error_is_unrecoverable_and_stable() {
        let block_hash = odf::Multihash::from_digest_sha3_256(b"block");

        let task_error = TaskErrorDatasetVerify::Inconsistent(DatasetInconsistency {
            message: "A block of the dataset is missing".to_string(),
            details: VerificationFailed {
                problem: VerificationProblem::BlockNotFound,
                block_hash: block_hash.clone(),
            },
        })
        .into_task_error();

        assert_eq!(
            json!({
                "VerifyDatasetError": {
                    "Inconsistent": {
                        "message": "A block of the dataset is missing",
                        "details": {
                            "problem": "BlockNotFound",
                            "blockHash": block_hash.to_string(),
                        },
                    }
                },
                "recoverable": false,
            }),
            serde_json::to_value(&task_error).unwrap(),
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

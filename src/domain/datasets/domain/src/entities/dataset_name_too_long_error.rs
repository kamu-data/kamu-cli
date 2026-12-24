// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use thiserror::Error;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Error, Debug, Clone, PartialEq, Eq)]
#[error("Dataset name is too long: got {actual}, max is {max}")]
pub struct DatasetNameTooLongError {
    pub actual: usize,
    pub max: usize,
}

impl DatasetNameTooLongError {
    /// Fails for a name longer than can be stored, which parsing a name accepts
    pub fn check(name: &odf::DatasetName) -> Result<(), Self> {
        if name.len() > odf::DatasetName::MAX_LEN {
            return Err(Self {
                actual: name.len(),
                max: odf::DatasetName::MAX_LEN,
            });
        }
        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

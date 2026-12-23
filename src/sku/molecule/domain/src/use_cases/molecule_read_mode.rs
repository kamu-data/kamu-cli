// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Where a Molecule read use case gets the latest state from
#[derive(Debug, Copy, Clone)]
pub enum MoleculeReadMode {
    /// Search index projections
    LatestProjection,

    /// Source datasets
    LatestSource,
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

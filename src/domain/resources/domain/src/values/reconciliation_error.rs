// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Why the main controller failed to reconcile the latest generation of a
/// resource. Present in the conditions only while that failure stands.
pub type ReconciliationError = odf::metadata::resources::ReconciliationError;

/// [`ReconciliationError`] codes shared by resource types; each type adds its
/// own for the failures specific to it
pub const RECONCILIATION_ERROR_CODE_INTERNAL_ERROR: &str = "internal-error";
pub const RECONCILIATION_ERROR_CODE_CONCURRENT_MODIFICATION: &str = "concurrent-modification";
/// Cleanup of a resource being deleted failed
pub const RECONCILIATION_ERROR_CODE_CLEANUP_FAILED: &str = "cleanup-failed";

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

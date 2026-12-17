// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use odf::metadata::resources::ResourceExtensionType as _;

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

/// The limit of the `ReconciliationError` condition. Its message comes from
/// errors of any length, so [`new_reconciliation_error`] truncates it to fit
pub const RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE: usize = 8 * 1024;

const TRUNCATION_MARK: char = '…';

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A reconciliation error whose message is cut at a character boundary, with
/// a trailing `…`, when the condition would exceed
/// [`RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE`]. Codes are short identifiers
/// and are kept whole
pub fn new_reconciliation_error(code: String, message: String) -> ReconciliationError {
    let error = ReconciliationError { code, message };
    let size = serialized_size(&error);
    if size <= RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE {
        return error;
    }

    let ReconciliationError { code, message } = error;
    let overhead = serialized_size(&ReconciliationError {
        code: code.clone(),
        message: TRUNCATION_MARK.to_string(),
    });
    let mut budget = RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE.saturating_sub(overhead);

    let mut truncated = String::new();
    for c in message.chars() {
        let escaped_len = serde_json::to_string(&c)
            .expect("a character always serializes")
            .len()
            - 2;
        if escaped_len > budget {
            break;
        }
        budget -= escaped_len;
        truncated.push(c);
    }
    truncated.push(TRUNCATION_MARK);

    ReconciliationError {
        code,
        message: truncated,
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn serialized_size(error: &ReconciliationError) -> usize {
    error
        .to_json()
        .expect("a reconciliation error always serializes")
        .to_string()
        .len()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_short_message_is_kept() {
        let error = new_reconciliation_error("code".into(), "short message".into());

        assert_eq!(error.message, "short message");
    }

    #[test]
    fn test_long_message_is_truncated_to_fit() {
        let message = "x".repeat(RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE);

        let error = new_reconciliation_error("code".into(), message.clone());

        assert!(serialized_size(&error) <= RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE);
        assert!(error.message.ends_with(TRUNCATION_MARK));
        assert!(message.starts_with(error.message.trim_end_matches(TRUNCATION_MARK)));
    }

    #[test]
    fn test_truncation_keeps_multi_byte_and_escaped_characters_whole() {
        let message = "é\"\n".repeat(RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE);

        let error = new_reconciliation_error("code".into(), message);

        assert!(serialized_size(&error) <= RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE);
        assert!(serialized_size(&error) > RECONCILIATION_ERROR_MAX_SERIALIZED_SIZE - 16);
        assert!(error.message.ends_with(TRUNCATION_MARK));
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

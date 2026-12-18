// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use format_utils::truncate_to_json_len;
use pretty_assertions::assert_eq;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[test]
fn test_truncate_to_json_len() {
    for (text, max_json_len, expected) in [
        ("abcdef", 6, "abcdef"),
        ("abcdef", 5, "ab…"),
        // Never cuts a character in half
        ("ééé", 5, "é…"),
        // An escape counts as the bytes it takes in JSON
        ("\"\"\"", 6, "\"\"\""),
        ("\"\"\"", 5, "\"…"),
    ] {
        assert_eq!(
            truncate_to_json_len(text.to_string(), max_json_len),
            expected
        );
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

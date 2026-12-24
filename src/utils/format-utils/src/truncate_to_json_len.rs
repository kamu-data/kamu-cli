// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/// Ends a text that was cut
pub const TRUNCATION_MARK: char = '…';

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Cuts a text at a character boundary, ending it with [`TRUNCATION_MARK`], when
/// it would take more than `max_json_len` bytes as a JSON string, not counting
/// the quotes
pub fn truncate_to_json_len(text: String, max_json_len: usize) -> String {
    if text.chars().map(json_len).sum::<usize>() <= max_json_len {
        return text;
    }

    let mut budget = max_json_len.saturating_sub(json_len(TRUNCATION_MARK));
    let mut truncated = String::new();
    for c in text.chars() {
        let len = json_len(c);
        if len > budget {
            break;
        }
        budget -= len;
        truncated.push(c);
    }
    truncated.push(TRUNCATION_MARK);
    truncated
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

fn json_len(c: char) -> usize {
    serde_json::to_string(&c)
        .expect("a character always serializes")
        .len()
        - 2
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

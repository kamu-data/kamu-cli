// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use chrono::{DateTime, Utc};
use chrono_humanize::HumanTime;
use humansize::{BINARY, format_size};
use num_format::{Locale, ToFormattedString};

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Formats values of table columns for people
pub(crate) struct Humanize;

impl Humanize {
    pub fn relative_date(timestamp: DateTime<Utc>) -> String {
        format!("{}", HumanTime::from(timestamp - Utc::now()))
    }

    pub fn data_size(size: u64) -> String {
        if size == 0 {
            return "-".to_owned();
        }

        format_size(size, BINARY)
    }

    pub fn quantity(num: u64) -> String {
        if num == 0 {
            return "-".to_owned();
        }

        num.to_formatted_string(&Locale::en)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

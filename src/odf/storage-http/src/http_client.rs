// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use http::HeaderMap;
use reqwest::Client;
use reqwest::redirect::Policy;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A client for requests with these headers. With any header, a redirect that
/// leaves the origin fails: `reqwest` drops only `Authorization`, and only when
/// the host or the port changes, so it would send a secret over plain HTTP, or
/// any other header to another server
pub fn http_client_for(header_map: &HeaderMap) -> Client {
    if header_map.is_empty() {
        return Client::new();
    }

    let default_policy = Policy::default();
    let policy = Policy::custom(move |attempt| {
        let same_origin = attempt
            .previous()
            .last()
            .is_some_and(|previous| previous.origin() == attempt.url().origin());
        if same_origin {
            default_policy.redirect(attempt)
        } else {
            attempt.error("the server redirects to another one, which must not get the credentials")
        }
    });
    Client::builder().redirect(policy).build().unwrap()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

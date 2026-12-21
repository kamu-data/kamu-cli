// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use reqwest::redirect::Policy;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A client for requests with these headers. `reqwest` drops `Authorization`
/// when a redirect leads to another server, but would send it any other header,
/// which may hold a secret; so with such headers that redirect fails
pub fn http_client_for(header_map: &http::HeaderMap) -> reqwest::Client {
    if header_map
        .keys()
        .all(|name| name == http::header::AUTHORIZATION)
    {
        return reqwest::Client::new();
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
    reqwest::Client::builder().redirect(policy).build().unwrap()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

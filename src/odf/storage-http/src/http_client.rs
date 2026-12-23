// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use http::HeaderMap;
use odf_storage::RemoteAddresses;
use reqwest::Client;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::Policy;
use url::Url;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// A client for requests with these headers, connecting only to `addresses`.
/// With any header, a redirect that leaves the server, or goes from `https` to
/// `http`, fails: `reqwest` drops only `Authorization`, and only when the host
/// or the port changes, so it would send a secret over plain HTTP, or any other
/// header to another server.
///
/// The client checks every host name it resolves and the IP literal of every
/// redirect; the caller checks the IP literal of each URL it requests
/// ([`RemoteAddresses::check_ip_host`]), which no resolver sees
pub fn http_client_for(header_map: &HeaderMap, addresses: RemoteAddresses) -> Client {
    let credentials_policy = credentials_redirect_policy(header_map);
    if addresses == RemoteAddresses::Any {
        return Client::builder()
            .redirect(credentials_policy)
            .build()
            .unwrap();
    }

    let policy = Policy::custom(
        move |attempt| match addresses.check_ip_host(attempt.url()) {
            Ok(()) => credentials_policy.redirect(attempt),
            Err(e) => attempt.error(e),
        },
    );
    Client::builder()
        .redirect(policy)
        .dns_resolver(Arc::new(AddressFilteringResolver { addresses }))
        .build()
        .unwrap()
}

/// The redirects allowed for requests with these headers
fn credentials_redirect_policy(header_map: &HeaderMap) -> Policy {
    if header_map.is_empty() {
        return Policy::default();
    }

    let default_policy = Policy::default();
    Policy::custom(move |attempt| {
        let same_server = attempt
            .previous()
            .last()
            .is_some_and(|previous| redirect_keeps_server(previous, attempt.url()));
        if same_server {
            default_policy.redirect(attempt)
        } else {
            attempt.error("the server redirects to another one, which must not get the credentials")
        }
    })
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Resolves a host name to the addresses a client may connect to, failing when
/// there are none, so that a name resolving to a refused address is never
/// reached, whatever it resolved to when it was checked before
struct AddressFilteringResolver {
    addresses: RemoteAddresses,
}

impl Resolve for AddressFilteringResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let addresses = self.addresses;
        Box::pin(async move {
            let allowed = addresses.resolve(name.as_str(), 0).await?;
            Ok(Box::new(allowed.into_iter()) as Addrs)
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// Whether a redirect stays on the server: the same host and port, with the
/// same scheme or an upgrade from `http` to `https`. The port of a URL is
/// `None` when it is the default one of its scheme, so `http://node` may move
/// to `https://node`
fn redirect_keeps_server(previous: &Url, next: &Url) -> bool {
    let same_or_upgraded_scheme = previous.scheme() == next.scheme()
        || (previous.scheme() == "http" && next.scheme() == "https");
    same_or_upgraded_scheme && previous.host() == next.host() && previous.port() == next.port()
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use url::Url;

    use super::redirect_keeps_server;

    #[test]
    fn test_redirect_keeps_server_only_on_its_host_and_port_without_a_downgrade() {
        for (previous, next, expected) in [
            ("http://node/a", "http://node/b", true),
            ("https://node:8443/a", "https://node:8443/b", true),
            ("http://node/a", "https://node/a", true),
            ("http://node:8080/a", "https://node:8080/a", true),
            ("https://node/a", "http://node/a", false),
            ("http://node/a", "https://other/a", false),
            ("http://node/a", "http://node:8080/a", false),
            ("http://node/a", "https://node:8443/a", false),
            ("http://node:8080/a", "https://node/a", false),
        ] {
            assert_eq!(
                redirect_keeps_server(&Url::parse(previous).unwrap(), &Url::parse(next).unwrap()),
                expected,
                "{previous} -> {next}"
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

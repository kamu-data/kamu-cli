// Copyright Kamu Data, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use url::{Host, Url};

use crate::UnsupportedProtocolError;

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// The network addresses at which a remote dataset, and every server it sends
/// a transfer to, may be reached. An IP literal is checked as written, and a
/// host name by the addresses it resolves to
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteAddresses {
    /// Any address
    Any,

    /// Public addresses only: not loopback, private (IPv6 unique local and
    /// site-local included), link-local, shared (`100.64.0.0/10`), broadcast,
    /// unspecified or "this network" (`0.0.0.0/8`), nor an IPv6 address that
    /// embeds such an IPv4 one
    Public,

    /// Loopback addresses only, so that tests syncing between local nodes can
    /// never reach another host
    Loopback,
}

impl RemoteAddresses {
    pub fn allows(self, ip: IpAddr) -> bool {
        match self {
            Self::Any => true,
            Self::Public => Self::is_public(ip),
            Self::Loopback => Self::is_loopback(ip),
        }
    }

    /// Checks the host of `url` if it is an IP literal, which no resolver
    /// sees. A host name passes here and is checked when it resolves
    pub fn check_ip_host(self, url: &Url) -> Result<(), RemoteAddressRefusedError> {
        let ip = match url.host() {
            Some(Host::Ipv4(ip)) => IpAddr::V4(ip),
            Some(Host::Ipv6(ip)) => IpAddr::V6(ip),
            // The host of a URL whose scheme `url` does not know, such as
            // `odf+http`, is not parsed as an IPv4 address
            Some(Host::Domain(host)) => match host.parse() {
                Ok(ip) => ip,
                Err(_) => return Ok(()),
            },
            None => return Ok(()),
        };
        if self.allows(ip) {
            Ok(())
        } else {
            Err(self.refused(url, ip))
        }
    }

    /// Checks the host of `url`, resolving a host name. A name that does not
    /// resolve passes, unless only loopback addresses are allowed: no
    /// connection can be made to it, and a resolver of the client checks what
    /// it resolves to later
    pub async fn check_host(self, url: &Url) -> Result<(), RemoteAddressRefusedError> {
        if self == Self::Any {
            return Ok(());
        }
        let host = match url.host() {
            Some(Host::Domain(host)) if host.parse::<IpAddr>().is_err() => host,
            Some(Host::Domain(_) | Host::Ipv4(_) | Host::Ipv6(_)) => {
                return self.check_ip_host(url);
            }
            None => return Ok(()),
        };
        let resolved = Self::lookup(host, url.port_or_known_default().unwrap_or(0)).await;
        if resolved.is_empty() {
            return match self {
                Self::Any | Self::Public => Ok(()),
                Self::Loopback => Err(RemoteAddressRefusedError {
                    message: format!("host '{host}' does not resolve to a loopback address"),
                }),
            };
        }
        match resolved.iter().find(|addr| !self.allows(addr.ip())) {
            Some(addr) => Err(self.refused(url, addr.ip())),
            None => Ok(()),
        }
    }

    /// The addresses `host` resolves to that may be reached; an error if there
    /// are none
    pub async fn resolve(
        self,
        host: &str,
        port: u16,
    ) -> Result<Vec<SocketAddr>, RemoteAddressRefusedError> {
        let resolved = Self::lookup(host, port).await;
        let allowed: Vec<_> = resolved
            .iter()
            .filter(|addr| self.allows(addr.ip()))
            .copied()
            .collect();
        if allowed.is_empty() {
            return Err(match resolved.first() {
                Some(addr) => RemoteAddressRefusedError {
                    message: format!(
                        "host '{host}' resolves to {}, which {}",
                        addr.ip(),
                        self.description()
                    ),
                },
                None => RemoteAddressRefusedError {
                    message: format!("host '{host}' does not resolve"),
                },
            });
        }
        Ok(allowed)
    }

    async fn lookup(host: &str, port: u16) -> Vec<SocketAddr> {
        let host = host.trim_matches(['[', ']']);
        match tokio::net::lookup_host((host, port)).await {
            Ok(addrs) => addrs.collect(),
            Err(e) => {
                tracing::debug!(host, error = %e, "Failed to resolve a remote host");
                Vec::new()
            }
        }
    }

    fn is_loopback(ip: IpAddr) -> bool {
        match ip {
            IpAddr::V4(ip) => ip.is_loopback(),
            IpAddr::V6(ip) => {
                ip.is_loopback() || ip.to_ipv4_mapped().is_some_and(|ip| ip.is_loopback())
            }
        }
    }

    fn is_public(ip: IpAddr) -> bool {
        match ip {
            IpAddr::V4(ip) => Self::is_public_v4(ip),
            IpAddr::V6(ip) => Self::is_public_v6(ip),
        }
    }

    fn is_public_v4(ip: Ipv4Addr) -> bool {
        let [a, b, ..] = ip.octets();
        let is_this_network = a == 0;
        let is_shared = a == 100 && (b & 0b1100_0000) == 64;
        !(ip.is_loopback()
            || ip.is_private()
            || ip.is_link_local()
            || ip.is_broadcast()
            || is_this_network
            || is_shared)
    }

    fn is_public_v6(ip: Ipv6Addr) -> bool {
        let segments = ip.segments();
        let is_unique_local = (segments[0] & 0xfe00) == 0xfc00;
        let is_link_local = (segments[0] & 0xffc0) == 0xfe80;
        let is_site_local = (segments[0] & 0xffc0) == 0xfec0;
        // IPv4-mapped, IPv4-compatible and NAT64 (`64:ff9b::/96`) addresses
        // reach the IPv4 address they embed
        let is_nat64 = segments[..6] == [0x64, 0xff9b, 0, 0, 0, 0];
        let embedded_v4 = if is_nat64 {
            let [.., hi, lo] = segments;
            let [a, b] = hi.to_be_bytes();
            let [c, d] = lo.to_be_bytes();
            Some(Ipv4Addr::new(a, b, c, d))
        } else {
            ip.to_ipv4()
        };
        if let Some(v4) = embedded_v4 {
            return Self::is_public_v4(v4);
        }
        !(ip.is_loopback()
            || ip.is_unspecified()
            || is_unique_local
            || is_link_local
            || is_site_local)
    }

    fn description(self) -> &'static str {
        match self {
            Self::Any => "may be reached",
            Self::Public => "is not a public address",
            Self::Loopback => "is not a loopback address",
        }
    }

    fn refused(self, url: &Url, ip: IpAddr) -> RemoteAddressRefusedError {
        let host = url.host_str().unwrap_or_default();
        let message = if host.trim_matches(['[', ']']) == ip.to_string() {
            format!("{ip} {}", self.description())
        } else {
            format!(
                "host '{host}' resolves to {ip}, which {}",
                self.description()
            )
        };
        RemoteAddressRefusedError { message }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

/// An address that the access of a sync may not reach
#[derive(thiserror::Error, Debug)]
#[error("{message}; this sync may not reach it")]
pub struct RemoteAddressRefusedError {
    message: String,
}

impl RemoteAddressRefusedError {
    pub fn into_unsupported(self, url: &Url) -> UnsupportedProtocolError {
        UnsupportedProtocolError {
            message: Some(self.to_string()),
            url: url.clone(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    fn ip(s: &str) -> IpAddr {
        IpAddr::from_str(s).unwrap()
    }

    #[test]
    fn test_public_addresses() {
        for s in [
            "8.8.8.8",
            "1.1.1.1",
            "100.63.255.255",
            "100.128.0.1",
            "172.32.0.1",
            "2001:4860:4860::8888",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
        ] {
            assert!(RemoteAddresses::Public.allows(ip(s)), "{s}");
            assert!(!RemoteAddresses::Loopback.allows(ip(s)), "{s}");
        }
    }

    #[test]
    fn test_addresses_that_are_not_public() {
        for s in [
            "127.0.0.1",
            "127.1.2.3",
            "10.0.0.5",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "100.100.100.200",
            "0.0.0.0",
            "0.1.2.3",
            "255.255.255.255",
            "::1",
            "::",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "febf::1",
            "fec0::1",
            "::ffff:127.0.0.1",
            "::ffff:10.0.0.5",
            "::ffff:169.254.169.254",
            "::10.0.0.5",
            "64:ff9b::a00:5",
        ] {
            assert!(!RemoteAddresses::Public.allows(ip(s)), "{s}");
            assert!(RemoteAddresses::Any.allows(ip(s)), "{s}");
        }
    }

    #[test]
    fn test_loopback_addresses() {
        for s in ["127.0.0.1", "127.0.0.53", "::1", "::ffff:127.0.0.1"] {
            assert!(RemoteAddresses::Loopback.allows(ip(s)), "{s}");
        }
        for s in ["10.0.0.5", "169.254.169.254", "::", "0.0.0.0", "fe80::1"] {
            assert!(!RemoteAddresses::Loopback.allows(ip(s)), "{s}");
        }
    }

    #[test]
    fn test_ip_literal_hosts() {
        let check = |addresses: RemoteAddresses, url: &str| {
            addresses
                .check_ip_host(&Url::parse(url).unwrap())
                .map_err(|e| e.to_string())
        };
        assert_eq!(
            check(RemoteAddresses::Public, "http://169.254.169.254/latest/"),
            Err("169.254.169.254 is not a public address; this sync may not reach it".to_string())
        );
        assert!(check(RemoteAddresses::Public, "odf+https://[::ffff:10.0.0.5]/foo").is_err());
        assert!(check(RemoteAddresses::Public, "odf+https://10.0.0.5/foo").is_err());
        assert!(check(RemoteAddresses::Public, "http://8.8.8.8/").is_ok());
        assert!(check(RemoteAddresses::Public, "http://localhost/").is_ok());
        assert!(check(RemoteAddresses::Loopback, "http://127.0.0.1:8080/").is_ok());
        assert!(check(RemoteAddresses::Loopback, "http://8.8.8.8/").is_err());
        assert!(check(RemoteAddresses::Any, "http://10.0.0.5/").is_ok());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

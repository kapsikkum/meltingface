//! URL origins, allowlisting, and address classification for the SSRF guard.
//!
//! Mirroring must never be a lever that lets a user-created mirror reach
//! internal services. Two rules implement that, and both live here:
//!
//! 1. Every request starts at a configured endpoint whose `scheme://host:port`
//!    origin is compared *exactly* against a static allowlist
//!    ([`Origin::matches`]).
//! 2. Redirects are only followed when the target is either allowlisted or
//!    resolves exclusively to public addresses ([`is_forbidden_ip`]).

use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use reqwest::Url;

use crate::error::{MirrorError, MirrorResult};

/// A `scheme://host:port` triple; path, query, and user info are ignored.
///
/// Comparisons are exact, including the port, so `https://example.com` and
/// `https://example.com:8443` are different origins and both differ from
/// `http://example.com`.
#[derive(Clone, PartialEq, Eq)]
pub struct Origin {
    scheme: String,
    host: String,
    port: u16,
}

impl Origin {
    /// Parse an origin from a URL such as `https://huggingface.co` or
    /// `http://127.0.0.1:8080`. Any path in the input is ignored.
    pub fn parse(raw: &str) -> MirrorResult<Self> {
        let url = Url::parse(raw).map_err(|err| {
            MirrorError::Config(format!(
                "invalid origin {:?}: {err}",
                crate::error::redact_url_text(raw)
            ))
        })?;
        Self::from_url(&url).ok_or_else(|| {
            MirrorError::Config(format!(
                "origin {:?} must have a scheme, a host, and a known or explicit port",
                crate::error::redact_url_text(raw)
            ))
        })
    }

    /// Derive the origin of a URL, lower-casing scheme and host.
    pub fn from_url(url: &Url) -> Option<Self> {
        Some(Self {
            scheme: url.scheme().to_ascii_lowercase(),
            host: url.host_str()?.to_ascii_lowercase(),
            port: url.port_or_known_default()?,
        })
    }

    /// Whether `url` has exactly this origin.
    pub fn matches(&self, url: &Url) -> bool {
        Self::from_url(url).is_some_and(|other| other == *self)
    }

    /// URL scheme (`http`, `https`, ...).
    pub fn scheme(&self) -> &str {
        &self.scheme
    }

    /// Host, lower-cased.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Effective port.
    pub fn port(&self) -> u16 {
        self.port
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}:{}", self.scheme, self.host, self.port)
    }
}

impl fmt::Debug for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_string())
    }
}

/// Split a repo-relative path into validated segments.
///
/// Only used to build upstream URLs; paths themselves always come from git
/// trees, never from user input, but the request builder must still refuse
/// absolute paths and traversal so a bad caller cannot escape the repo prefix.
pub fn split_rel_path(path: &str) -> MirrorResult<Vec<String>> {
    if path.starts_with('/') {
        return Err(MirrorError::Config(format!(
            "path {path:?} must be repo-relative"
        )));
    }
    let mut segments = Vec::new();
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(MirrorError::Config(format!(
                "path {path:?} contains an empty, \".\", or \"..\" segment"
            )));
        }
        segments.push(segment.to_owned());
    }
    if segments.is_empty() {
        return Err(MirrorError::Config("path must not be empty".to_owned()));
    }
    Ok(segments)
}

/// Whether an address is private, loopback, link-local, CGNAT, ULA, or
/// otherwise not a legitimate public CDN address.
///
/// Deliberately conservative: a false positive only costs us a fallback to the
/// resolve URL on the allowlisted endpoint, a false negative is an SSRF.
pub fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_forbidden_v4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => is_forbidden_v4(v4),
            None => is_forbidden_v6(v6),
        },
    }
}

fn is_forbidden_v4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    ip.is_loopback()                    // 127.0.0.0/8
        || ip.is_private()              // 10/8, 172.16/12, 192.168/16
        || ip.is_link_local()           // 169.254/16
        || ip.is_broadcast()
        || ip.is_multicast()            // 224/4
        || ip.is_unspecified()          // 0.0.0.0
        || octets[0] == 0               // 0/8 "this network"
        || (octets[0] == 100 && (64..=127).contains(&octets[1])) // CGNAT 100.64/10
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 0) // IETF 192.0.0/24
        || (octets[0] == 192 && octets[1] == 0 && octets[2] == 2) // TEST-NET-1
        || (octets[0] == 192 && octets[1] == 88 && octets[2] == 99) // 6to4 relay anycast
        || (octets[0] == 198 && (octets[1] == 18 || octets[1] == 19)) // 198.18/15
        || (octets[0] == 198 && octets[1] == 51 && octets[2] == 100) // TEST-NET-2
        || (octets[0] == 203 && octets[1] == 0 && octets[2] == 113) // TEST-NET-3
        || octets[0] >= 240 // 240/4 reserved
}

fn is_forbidden_v6(ip: Ipv6Addr) -> bool {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return true;
    }
    let s = ip.segments();
    // IPv4-compatible `::a.b.c.d` (deprecated) and the whole ::/96 block.
    if s[..6].iter().all(|segment| *segment == 0) {
        return true;
    }
    // 6to4 `2002:AABB:CCDD::/48` embeds an IPv4 address.
    if s[0] == 0x2002 {
        let embedded = Ipv4Addr::new(
            (s[1] >> 8) as u8,
            (s[1] & 0xff) as u8,
            (s[2] >> 8) as u8,
            (s[2] & 0xff) as u8,
        );
        if is_forbidden_v4(embedded) {
            return true;
        }
    }
    (s[0] & 0xfe00) == 0xfc00                       // ULA fc00::/7
        || (s[0] & 0xffc0) == 0xfe80                // link-local fe80::/10
        || (s[0] & 0xffc0) == 0xfec0                // site-local fec0::/10 (deprecated)
        || (s[0] == 0x2001 && s[1] == 0x0000)       // Teredo 2001::/32
        || (s[0] == 0x2001 && s[1] == 0x0db8)       // documentation
        || (s[0] == 0x0100 && s[1] == 0 && s[2] == 0 && s[3] == 0) // discard 100::/64
        || (s[0] == 0x0064 && s[1] == 0xff9b) // NAT64 64:ff9b::/32 (incl. local-use /48)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origins_compare_scheme_host_port() {
        let base = Origin::parse("https://huggingface.co").expect("origin");
        assert_eq!(base.to_string(), "https://huggingface.co:443");
        assert!(base.matches(&Url::parse("https://huggingface.co/api/models/x").expect("url")));
        assert!(!base.matches(&Url::parse("http://huggingface.co/x").expect("url")));
        assert!(!base.matches(&Url::parse("https://cdn-lfs.huggingface.co/x").expect("url")));
        assert!(!base.matches(&Url::parse("https://huggingface.co:8443/x").expect("url")));

        let local = Origin::parse("http://127.0.0.1:8080").expect("origin");
        assert!(local.matches(&Url::parse("http://127.0.0.1:8080/a").expect("url")));
        assert!(!local.matches(&Url::parse("http://127.0.0.1:8081/a").expect("url")));
    }

    #[test]
    fn origin_parse_rejects_garbage() {
        assert!(Origin::parse("not a url").is_err());
        assert!(Origin::parse("file:///tmp/x").is_err());
    }

    #[test]
    fn relative_paths_only() {
        assert_eq!(
            split_rel_path("a/b.txt").expect("segments"),
            vec!["a".to_owned(), "b.txt".to_owned()]
        );
        for bad in ["", "/abs", "a//b", "./a", "a/../b", "a/"] {
            assert!(split_rel_path(bad).is_err(), "{bad:?} should be rejected");
        }
    }

    #[test]
    fn private_addresses_are_forbidden() {
        for ip in [
            "127.0.0.1",
            "127.1.2.3",
            "10.0.0.1",
            "172.16.5.4",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "100.127.255.255",
            "0.0.0.0",
            "198.18.0.1",
            "240.0.0.1",
            "::1",
            "::",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "::ffff:127.0.0.1",
            "::ffff:10.1.2.3",
            "2001:db8::1",
            "224.0.0.1",
            "239.255.255.250",
            "255.255.255.255",
            "ff02::1",
            "ff0e::1",
            "::ffff:0.0.0.0",
            "::ffff:100.64.0.1",
            "::ffff:169.254.169.254",
            "::127.0.0.1",
            "2002:7f00:1::1",
            "2002:0a00:1::1",
            "2001:0:4136:e378:8000:63bf:3fff:fdd2",
            "fec0::1",
            "febf::1",
            "64:ff9b::7f00:1",
        ] {
            let ip: IpAddr = ip.parse().expect("ip");
            assert!(is_forbidden_ip(ip), "{ip} should be forbidden");
        }

        for ip in [
            "1.1.1.1",
            "8.8.8.8",
            "100.63.255.255",
            "100.128.0.1",
            "172.32.0.1",
            "140.82.121.3",
            "2606:4700::1111",
            "2002:0808:0808::1",
            "::ffff:8.8.8.8",
        ] {
            let ip: IpAddr = ip.parse().expect("ip");
            assert!(!is_forbidden_ip(ip), "{ip} should be allowed");
        }
    }
}

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use url::Url;

/// Validate a redirect target at creation time.
///
/// Kite redirects to stored targets, so SSRF here is about what an authorized
/// API key may register: absolute http(s) URLs whose host does not resolve
/// into private/infrastructure address space. DNS is resolved eagerly so the
/// check sees the real address, not just a literal.
pub async fn validate_target(raw: &str) -> Result<String, String> {
    let url = Url::parse(raw).map_err(|e| format!("invalid URL: {e}"))?;

    match url.scheme() {
        "http" | "https" => {}
        other => {
            return Err(format!(
                "unsupported scheme '{other}': only http/https are allowed"
            ))
        }
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err("credentials in URL are not allowed".to_string());
    }
    let host = url
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| "URL has no host".to_string())?
        .to_string();

    // Literal IPs are checked directly; hostnames are resolved first.
    let addrs: Vec<IpAddr> = match host.parse::<IpAddr>() {
        Ok(ip) => vec![ip],
        Err(_) => {
            let port = url.port_or_known_default().unwrap_or(80);
            let target = format!("{host}:{port}");
            tokio::net::lookup_host(target)
                .await
                .map_err(|e| format!("cannot resolve host '{host}': {e}"))?
                .map(|s| s.ip())
                .collect()
        }
    };

    if addrs.is_empty() {
        return Err(format!("host '{host}' resolved to no addresses"));
    }
    for ip in &addrs {
        if is_blocked(ip) {
            return Err(format!(
                "host '{host}' resolves to a blocked address ({ip})"
            ));
        }
    }
    Ok(raw.to_string())
}

fn is_blocked(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(*v4),
        IpAddr::V6(v6) => is_blocked_v6(*v6),
    }
}

fn is_blocked_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    let [a, b, _, _] = o;
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_unspecified()
        || ip.is_multicast()
        || a == 0                                     // "this network"
        || (a == 100 && (0x40..=0x7f).contains(&b))    // 100.64/10 CGNAT
        || (a == 192 && b == 0 && o[2] == 0)           // 192.0.0.0/24
        || (a == 192 && b == 0 && o[2] == 2)           // 192.0.2.0/24 TEST-NET-1
        || (a == 198 && (b == 18 || b == 19))          // 198.18/15 benchmarking
        || (a == 198 && b == 51 && o[2] == 100)        // TEST-NET-2
        || (a == 203 && b == 0 && o[2] == 113) // TEST-NET-3
}

fn is_blocked_v6(ip: Ipv6Addr) -> bool {
    let seg = ip.segments();
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return true;
    }
    // IPv4-mapped / IPv4-compatible: apply the v4 rules to the embedded address.
    if (seg[0..5].iter().all(|&s| s == 0)) && (seg[5] == 0xffff || seg[5] == 0) {
        let v4 = Ipv4Addr::new(
            (seg[6] >> 8) as u8,
            (seg[6] & 0xff) as u8,
            (seg[7] >> 8) as u8,
            (seg[7] & 0xff) as u8,
        );
        return is_blocked_v4(v4);
    }
    let local = seg[0] & 0xfe00 == 0xfc00; // fc00::/7 unique local
    let link = seg[0] & 0xffc0 == 0xfe80; // fe80::/10 link local
    local || link
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_private_and_malformed_targets() {
        for bad in [
            "ftp://example.com/x",
            "http://user:pass@example.com/",
            "http://127.0.0.1/",
            "http://[::1]/",
            "http://10.1.2.3/",
            "http://192.168.1.1/",
            "http://169.254.169.254/latest/meta-data/",
            "http://[fe80::1]/",
            "http://[fd00::1]/",
            "http://[::ffff:127.0.0.1]/",
            "not a url",
            "http://",
        ] {
            assert!(validate_target(bad).await.is_err(), "must reject: {bad}");
        }
    }

    #[tokio::test]
    async fn accepts_public_targets() {
        // Requires network for DNS; resolves example.com publicly.
        match validate_target("https://example.com/").await {
            Ok(v) => assert_eq!(v, "https://example.com/"),
            Err(e) => panic!("example.com must pass: {e}"),
        }
    }
}

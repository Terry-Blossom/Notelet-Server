use std::net::IpAddr;
use url::Url;

const DEFAULT_PROXY_ALLOW_HOSTS: &[&str] = &[
    "api.openai.com",
    "api.anthropic.com",
    "generativelanguage.googleapis.com",
    "api.groq.com",
    "api.deepgram.com",
    "api.soniox.com",
    "api.stepfun.ai",
    "api.stepfun.com",
    "localhost",
    "127.0.0.1",
    "::1",
];

pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    let max_len = ab.len().max(bb.len());
    let mut diff = ab.len() ^ bb.len();
    for i in 0..max_len {
        let x = ab.get(i).copied().unwrap_or(0);
        let y = bb.get(i).copied().unwrap_or(0);
        diff |= (x ^ y) as usize;
    }
    diff == 0
}

pub fn default_allow_hosts() -> Vec<String> {
    DEFAULT_PROXY_ALLOW_HOSTS
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}

#[cfg(test)]
pub fn load_allow_hosts_from_env() -> Vec<String> {
    match std::env::var("NOTELET_SERVER_PROXY_ALLOW_HOSTS") {
        Ok(raw) if !raw.trim().is_empty() => raw
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect(),
        _ => default_allow_hosts(),
    }
}

fn is_loopback_host(host: &str) -> bool {
    let h = host.trim_start_matches('[').trim_end_matches(']');
    h.eq_ignore_ascii_case("localhost") || h == "127.0.0.1" || h == "::1"
}

fn is_forbidden_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_multicast()
                || v4.is_broadcast()
                || (!v4.is_loopback()
                    && (o[0] == 10
                        || (o[0] == 172 && (16..=31).contains(&o[1]))
                        || (o[0] == 192 && o[1] == 168)))
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return v4.is_loopback() || is_forbidden_ip(IpAddr::V4(v4));
            }
            v6.is_unspecified()
                || v6.is_multicast()
                || (!v6.is_loopback()
                    && ((v6.segments()[0] & 0xffc0) == 0xfe80
                        || (v6.segments()[0] & 0xfe00) == 0xfc00))
        }
    }
}

pub fn validate_resolved_ips(host: &str, ips: &[IpAddr]) -> Result<(), String> {
    if ips.is_empty() {
        return Err(format!("Endpoint host '{host}' did not resolve to any IP"));
    }
    let loopback_allowed = is_loopback_host(host);
    for ip in ips {
        let disallowed_loopback = !loopback_allowed && ip.is_loopback();
        if disallowed_loopback || is_forbidden_ip(*ip) {
            return Err(format!(
                "Endpoint host '{host}' resolved to blocked IP: {ip}"
            ));
        }
    }
    Ok(())
}

pub async fn validate_proxy_url_resolved(
    raw_url: &str,
    allow_hosts: &[String],
) -> Result<Url, String> {
    let parsed = validate_proxy_url(raw_url, allow_hosts)?;
    let host_raw = parsed
        .host_str()
        .ok_or_else(|| "Endpoint URL must include a host".to_string())?;
    let host = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();

    if host.parse::<IpAddr>().is_ok() {
        return Ok(parsed);
    }

    let port = parsed.port_or_known_default().unwrap_or(443);
    let addrs = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|e| format!("Failed to resolve endpoint host '{host}': {e}"))?;
    let ips: Vec<IpAddr> = addrs.map(|addr| addr.ip()).collect();
    validate_resolved_ips(&host, &ips)?;
    Ok(parsed)
}

pub fn validate_proxy_url(raw_url: &str, allow_hosts: &[String]) -> Result<Url, String> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() {
        return Err("Endpoint URL is required".to_string());
    }
    let parsed = Url::parse(trimmed).map_err(|e| format!("Invalid endpoint URL: {e}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("Endpoint URL must not contain credentials".to_string());
    }
    let host_raw = parsed
        .host_str()
        .ok_or_else(|| "Endpoint URL must include a host".to_string())?;
    let host = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();

    match parsed.scheme() {
        "https" => {}
        "http" if is_loopback_host(&host) => {}
        "http" => return Err("Plain HTTP is only allowed for localhost/loopback".to_string()),
        other => return Err(format!("Unsupported URL scheme: {other}")),
    }

    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_forbidden_ip(ip) {
            return Err(format!("Blocked private or link-local IP: {ip}"));
        }
    }

    let allowed = allow_hosts.iter().any(|pattern| {
        let p = pattern.trim_start_matches('[').trim_end_matches(']');
        host == p || (p.starts_with("*.") && host.ends_with(&p[1..]))
    });
    if !allowed {
        return Err(format!("Endpoint host '{host}' is not in proxy allowlist"));
    }
    Ok(parsed)
}

pub fn validate_whisper_url(raw_url: &str) -> Result<Url, String> {
    let trimmed = raw_url.trim();
    let parsed = Url::parse(trimmed).map_err(|e| format!("Invalid whisper URL: {e}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("Whisper URL must not contain credentials".to_string());
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| "Whisper URL must include a host".to_string())?;
    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" if is_loopback_host(host) => Ok(parsed),
        _ => Err("Whisper URL must use https or http://localhost/127.0.0.1".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_works() {
        assert!(constant_time_eq("abc-123", "abc-123"));
        assert!(!constant_time_eq("abc-123", "abc-124"));
        assert!(!constant_time_eq("abc", "abcd"));
    }

    #[test]
    fn proxy_url_blocks_ssrf_and_allows_trusted_hosts() {
        let allow = load_allow_hosts_from_env();
        assert!(validate_proxy_url("https://api.openai.com/v1/chat/completions", &allow).is_ok());
        assert!(validate_proxy_url("http://127.0.0.1:11434/api/chat", &allow).is_ok());
        assert!(validate_proxy_url("http://169.254.169.254/latest/meta-data/", &allow).is_err());
        assert!(validate_proxy_url("https://169.254.169.254/latest/meta-data/", &allow).is_err());
        assert!(validate_proxy_url("http://api.openai.com/v1/models", &allow).is_err());
        assert!(validate_proxy_url("https://evil.example.com/steal", &allow).is_err());
        assert!(validate_proxy_url("file:///etc/passwd", &allow).is_err());
    }

    #[test]
    fn forbidden_ip_blocks_ipv4_mapped_ipv6() {
        for addr in [
            "::ffff:169.254.169.254",
            "::ffff:10.0.0.1",
            "::ffff:172.16.0.1",
            "::ffff:192.168.1.1",
            "::ffff:127.0.0.1",
            "::ffff:0.0.0.0",
        ] {
            let ip: IpAddr = addr.parse().unwrap();
            assert!(is_forbidden_ip(ip), "expected {addr} to be blocked");
        }
        assert!(!is_forbidden_ip("::ffff:93.184.216.34".parse().unwrap()));
        assert!(!is_forbidden_ip("127.0.0.1".parse().unwrap()));

        let wildcard_allow = vec!["*.".to_string()];
        assert!(
            validate_proxy_url("https://[::ffff:169.254.169.254]/meta", &wildcard_allow).is_err()
        );
    }

    #[test]
    fn validate_resolved_ips_blocks_dns_rebinding() {
        let public_ip: IpAddr = "93.184.216.34".parse().unwrap();
        let loopback_v4: IpAddr = "127.0.0.1".parse().unwrap();
        let loopback_v6: IpAddr = "::1".parse().unwrap();
        let metadata_ip: IpAddr = "169.254.169.254".parse().unwrap();
        let mapped_meta: IpAddr = "::ffff:169.254.169.254".parse().unwrap();
        let private_ip: IpAddr = "10.0.0.5".parse().unwrap();

        assert!(validate_resolved_ips("api.openai.com", &[public_ip]).is_ok());
        assert!(validate_resolved_ips("api.openai.com", &[]).is_err());
        assert!(validate_resolved_ips("api.openai.com", &[public_ip, metadata_ip]).is_err());
        assert!(validate_resolved_ips("api.openai.com", &[mapped_meta]).is_err());
        assert!(validate_resolved_ips("api.openai.com", &[private_ip]).is_err());
        assert!(validate_resolved_ips("api.openai.com", &[loopback_v4]).is_err());
        assert!(validate_resolved_ips("api.openai.com", &[loopback_v6]).is_err());

        assert!(validate_resolved_ips("localhost", &[loopback_v4, loopback_v6]).is_ok());
        assert!(validate_resolved_ips("localhost", &[metadata_ip]).is_err());
    }
}

use axum::http::{header, HeaderValue, Method};
use std::net::{IpAddr, SocketAddr};
use tower_http::cors::{AllowOrigin, CorsLayer};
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
        let x = std::hint::black_box(ab.get(i).copied().unwrap_or(0));
        let y = std::hint::black_box(bb.get(i).copied().unwrap_or(0));
        diff |= (x ^ y) as usize;
    }
    std::hint::black_box(diff) == 0
}

pub fn load_allow_hosts_from_env() -> Vec<String> {
    match std::env::var("NOTELET_SERVER_PROXY_ALLOW_HOSTS") {
        Ok(raw) if !raw.trim().is_empty() => raw
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect(),
        _ => DEFAULT_PROXY_ALLOW_HOSTS
            .iter()
            .map(|s| (*s).to_string())
            .collect(),
    }
}

fn is_loopback_host(host: &str) -> bool {
    let h = host.trim_start_matches('[').trim_end_matches(']');
    h.eq_ignore_ascii_case("localhost") || h == "127.0.0.1" || h == "::1"
}

fn is_forbidden_ip_with_loopback(ip: IpAddr, allow_loopback: bool) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            if v4.is_loopback() {
                return !allow_loopback;
            }
            let o = v4.octets();
            v4.is_link_local()
                || v4.is_unspecified()
                || o[0] == 0
                || v4.is_multicast()
                || v4.is_broadcast()
                || o[0] >= 240
                || o[0] == 10
                || (o[0] == 172 && (16..=31).contains(&o[1]))
                || (o[0] == 192 && o[1] == 168)
                || (o[0] == 100 && (64..=127).contains(&o[1]))
                || (o[0] == 192 && o[1] == 0 && o[2] == 0)
                || (o[0] == 198 && (18..=19).contains(&o[1]))
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_forbidden_ip_with_loopback(IpAddr::V4(v4), allow_loopback);
            }
            if !v6.is_loopback() && !v6.is_unspecified() {
                if let Some(v4) = v6.to_ipv4() {
                    return is_forbidden_ip_with_loopback(IpAddr::V4(v4), allow_loopback);
                }
            }
            if v6.is_loopback() {
                return !allow_loopback;
            }
            v6.is_unspecified()
                || v6.is_multicast()
                || (v6.segments()[0] & 0xffc0) == 0xfe80
                || (v6.segments()[0] & 0xfe00) == 0xfc00
        }
    }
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
    let allow_loopback = is_loopback_host(&host);

    match parsed.scheme() {
        "https" => {}
        "http" if allow_loopback => {}
        "http" => return Err("Plain HTTP is only allowed for localhost/loopback".to_string()),
        other => return Err(format!("Unsupported URL scheme: {other}")),
    }

    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_forbidden_ip_with_loopback(ip, allow_loopback) {
            return Err(format!("Blocked private, loopback, or link-local IP: {ip}"));
        }
    }

    let allowed = allow_hosts.iter().any(|pattern| {
        let p = pattern.trim_start_matches('[').trim_end_matches(']');
        host == p || (p.starts_with("*.") && p.len() > 2 && host.len() > p.len() - 1 && host.ends_with(&p[1..]))
    });
    if !allowed {
        return Err(format!("Endpoint host '{host}' is not in proxy allowlist"));
    }
    Ok(parsed)
}

pub async fn resolve_and_validate_proxy_addrs(url: &Url) -> Result<Vec<SocketAddr>, String> {
    let host_raw = url
        .host_str()
        .ok_or_else(|| "Endpoint URL must include a host".to_string())?;
    let host = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    let port = url
        .port_or_known_default()
        .ok_or_else(|| "Endpoint URL must include a valid port".to_string())?;
    let allow_loopback = is_loopback_host(&host);

    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_forbidden_ip_with_loopback(ip, allow_loopback) {
            return Err(format!("Blocked private, loopback, or link-local IP: {ip}"));
        }
        return Ok(vec![SocketAddr::new(ip, port)]);
    }

    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|e| format!("Failed to resolve proxy host '{host}': {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("No DNS records found for proxy host '{host}'"));
    }
    for addr in &addrs {
        if is_forbidden_ip_with_loopback(addr.ip(), allow_loopback) {
            return Err(format!(
                "Blocked resolved IP '{}' for proxy host '{host}'",
                addr.ip()
            ));
        }
    }
    Ok(addrs)
}

pub fn validate_whisper_url(raw_url: &str) -> Result<Url, String> {
    let trimmed = raw_url.trim();
    let parsed = Url::parse(trimmed).map_err(|e| format!("Invalid whisper URL: {e}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err("Whisper URL must not contain credentials".to_string());
    }
    let host_raw = parsed
        .host_str()
        .ok_or_else(|| "Whisper URL must include a host".to_string())?;
    let host = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    let allow_loopback = is_loopback_host(&host);
    if let Ok(ip) = host.parse::<IpAddr>() {
        if is_forbidden_ip_with_loopback(ip, allow_loopback) {
            return Err(format!("Blocked private or link-local whisper IP: {ip}"));
        }
    }
    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" if allow_loopback => Ok(parsed),
        _ => Err("Whisper URL must use https or http://localhost/127.0.0.1".to_string()),
    }
}

pub fn validate_github_repo(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    let Some((owner, repo)) = trimmed.split_once('/') else {
        return Err("Repository must be in 'owner/repo' format".to_string());
    };
    if repo.contains('/') {
        return Err("Repository must contain exactly one '/'".to_string());
    }
    let valid_part = |s: &str| {
        !s.is_empty()
            && !s.contains("..")
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    };
    if !valid_part(owner) || !valid_part(repo) {
        return Err(format!("Invalid GitHub repository identifier: '{trimmed}'"));
    }
    Ok(trimmed.to_string())
}

pub fn is_allowed_default_cors_origin(origin: &str) -> bool {
    let Ok(parsed) = Url::parse(origin.trim()) else {
        return false;
    };
    let Some(host_raw) = parsed.host_str() else {
        return false;
    };
    let host = host_raw
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    match parsed.scheme() {
        "tauri" => host == "localhost",
        "http" | "https" => matches!(
            host.as_str(),
            "localhost" | "127.0.0.1" | "::1" | "tauri.localhost"
        ),
        _ => false,
    }
}

pub fn build_cors_layer() -> CorsLayer {
    let custom_origins: Vec<HeaderValue> = std::env::var("NOTELET_SERVER_CORS_ORIGINS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .filter_map(|s| HeaderValue::from_str(s).ok())
                .collect()
        })
        .unwrap_or_default();

    let allow_origin = if !custom_origins.is_empty() {
        AllowOrigin::list(custom_origins)
    } else {
        AllowOrigin::predicate(|origin: &HeaderValue, _| {
            origin
                .to_str()
                .map(is_allowed_default_cors_origin)
                .unwrap_or(false)
        })
    };

    CorsLayer::new()
        .allow_origin(allow_origin)
        .allow_methods([Method::GET, Method::POST, Method::DELETE, Method::OPTIONS])
        .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE])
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
    fn proxy_url_blocks_ipv4_mapped_ipv6_and_special_ranges() {
        let permissive_allow = vec![
            "::ffff:169.254.169.254".to_string(),
            "::ffff:10.0.0.1".to_string(),
            "::ffff:127.0.0.1".to_string(),
            "100.64.0.1".to_string(),
            "fc00::1".to_string(),
            "fe80::1".to_string(),
        ];
        assert!(
            validate_proxy_url("https://[::ffff:169.254.169.254]/latest/meta-data/", &permissive_allow)
                .is_err()
        );
        assert!(validate_proxy_url("https://[::ffff:10.0.0.1]/secret", &permissive_allow).is_err());
        assert!(validate_proxy_url("https://[::ffff:127.0.0.1]/admin", &permissive_allow).is_err());
        assert!(validate_proxy_url("https://100.64.0.1/internal", &permissive_allow).is_err());
        assert!(validate_proxy_url("https://[fc00::1]/internal", &permissive_allow).is_err());
        assert!(validate_proxy_url("https://[fe80::1]/internal", &permissive_allow).is_err());
    }

    #[test]
    fn validate_github_repo_rejects_traversal_and_invalid_chars() {
        assert!(validate_github_repo("Terry-Blossom/Notelet-Server").is_ok());
        assert!(validate_github_repo("owner/repo/../other").is_err());
        assert!(validate_github_repo("owner/repo?foo=bar").is_err());
        assert!(validate_github_repo("invalid-no-slash").is_err());
        assert!(validate_github_repo("owner/repo/extra").is_err());
    }

    #[test]
    fn default_cors_allows_local_and_blocks_external_origins() {
        assert!(is_allowed_default_cors_origin("tauri://localhost"));
        assert!(is_allowed_default_cors_origin("https://tauri.localhost"));
        assert!(is_allowed_default_cors_origin("http://localhost:1420"));
        assert!(is_allowed_default_cors_origin("http://127.0.0.1:8765"));
        assert!(!is_allowed_default_cors_origin("https://evil.example.com"));
        assert!(!is_allowed_default_cors_origin("http://localhost.evil.com"));
    }
}

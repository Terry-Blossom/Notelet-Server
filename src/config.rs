use crate::models::DEFAULT_PRESENCE_TTL_SECS;
use crate::security;
use chrono::Utc;
use serde::Deserialize;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing_subscriber::fmt::writer::MakeWriter;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

pub const DEFAULT_PORT: u16 = 8765;
pub const DEFAULT_BIND: &str = "0.0.0.0";
pub const DEFAULT_LOG_LEVEL: &str = "info";
pub const DEFAULT_ASR_MAX_CONCURRENCY: usize = 2;
pub const DEFAULT_PROXY_MAX_CONCURRENCY: usize = 8;
pub const DEFAULT_AUTH_MAX_FAILURES_PER_MIN: usize = 10;
pub const DEFAULT_WHISPER_URL: &str = "http://127.0.0.1:8178/inference";
pub const DEFAULT_UPDATE_REPO: &str = "Terry-Blossom/Notelet-Server";
const LOG_FILE_PREFIX: &str = "notelet-server-";
const LOG_FILE_SUFFIX: &str = ".log";
const LOG_KEEP_FILES: usize = 7;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind: String,
    pub port: u16,
    pub token: Option<String>,
    pub log_dir: Option<PathBuf>,
    pub log_level: String,
    pub cors_origins: Option<String>,
    pub presence_ttl_secs: i64,
    pub asr_max_concurrency: usize,
    pub proxy_max_concurrency: usize,
    pub auth_max_failures_per_min: usize,
    pub proxy_allow_hosts: Vec<String>,
    pub whisper_url: String,
    pub update_check_enabled: bool,
    pub update_repo: String,
    pub github_token: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum StringOrList {
    One(String),
    Many(Vec<String>),
}

impl StringOrList {
    fn into_comma_string(self) -> Option<String> {
        let joined = match self {
            Self::One(s) => s.trim().to_string(),
            Self::Many(items) => items
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(","),
        };
        if joined.is_empty() {
            None
        } else {
            Some(joined)
        }
    }

    fn into_host_list(self) -> Vec<String> {
        match self {
            Self::One(s) => s
                .split(',')
                .map(|x| x.trim().to_ascii_lowercase())
                .filter(|x| !x.is_empty())
                .collect(),
            Self::Many(items) => items
                .into_iter()
                .map(|x| x.trim().to_ascii_lowercase())
                .filter(|x| !x.is_empty())
                .collect(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct FileConfig {
    bind: Option<String>,
    port: Option<u16>,
    token: Option<String>,
    log_dir: Option<String>,
    log_level: Option<String>,
    cors_origins: Option<StringOrList>,
    presence_ttl_secs: Option<u64>,
    asr_max_concurrency: Option<usize>,
    proxy_max_concurrency: Option<usize>,
    auth_max_failures_per_min: Option<usize>,
    proxy_allow_hosts: Option<StringOrList>,
    whisper_url: Option<String>,
    update_check_enabled: Option<bool>,
    update_repo: Option<String>,
    github_token: Option<String>,
}

pub fn default_data_dir() -> PathBuf {
    if let Ok(custom) = std::env::var("NOTELET_SERVER_DATA_DIR") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("Notelet-Server")
}

pub fn load_config(data_dir: &Path) -> Result<ServerConfig, String> {
    let config_path = data_dir.join("config.toml");
    let raw = if config_path.is_file() {
        Some(
            fs::read_to_string(&config_path)
                .map_err(|e| format!("Failed to read {}: {e}", config_path.display()))?,
        )
    } else {
        None
    };
    load_config_with_lookup(raw.as_deref(), |key| std::env::var(key).ok())
}

pub(crate) fn load_config_with_lookup<F>(
    raw_toml: Option<&str>,
    mut env_lookup: F,
) -> Result<ServerConfig, String>
where
    F: FnMut(&str) -> Option<String>,
{
    let file_cfg: FileConfig = match raw_toml {
        Some(raw) if !raw.trim().is_empty() => {
            toml::from_str(raw).map_err(|e| format!("Invalid config.toml: {e}"))?
        }
        _ => FileConfig::default(),
    };

    let non_empty_env = |env_lookup: &mut F, key: &str| -> Option<String> {
        env_lookup(key)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };

    let bind = non_empty_env(&mut env_lookup, "NOTELET_SERVER_BIND")
        .or_else(|| {
            file_cfg
                .bind
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| DEFAULT_BIND.to_string());

    let port = non_empty_env(&mut env_lookup, "NOTELET_SERVER_PORT")
        .and_then(|s| s.parse::<u16>().ok())
        .or(file_cfg.port)
        .unwrap_or(DEFAULT_PORT);

    let token = non_empty_env(&mut env_lookup, "NOTELET_SERVER_TOKEN").or_else(|| {
        file_cfg
            .token
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    });

    let log_dir = non_empty_env(&mut env_lookup, "NOTELET_SERVER_LOG_DIR")
        .or_else(|| {
            file_cfg
                .log_dir
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .map(PathBuf::from);

    let log_level = non_empty_env(&mut env_lookup, "RUST_LOG")
        .or_else(|| {
            file_cfg
                .log_level
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| DEFAULT_LOG_LEVEL.to_string());

    let cors_origins = non_empty_env(&mut env_lookup, "NOTELET_SERVER_CORS_ORIGINS")
        .or_else(|| file_cfg.cors_origins.and_then(|v| v.into_comma_string()));

    let presence_ttl_secs = non_empty_env(&mut env_lookup, "NOTELET_SERVER_PRESENCE_TTL_SECS")
        .and_then(|s| s.parse::<u64>().ok())
        .or(file_cfg.presence_ttl_secs)
        .filter(|&n| n > 0)
        .map(|n| n.min(86_400 * 30) as i64)
        .unwrap_or(DEFAULT_PRESENCE_TTL_SECS);

    let asr_max_concurrency = non_empty_env(&mut env_lookup, "NOTELET_SERVER_ASR_MAX_CONCURRENCY")
        .and_then(|s| s.parse::<usize>().ok())
        .or(file_cfg.asr_max_concurrency)
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_ASR_MAX_CONCURRENCY);

    let proxy_max_concurrency =
        non_empty_env(&mut env_lookup, "NOTELET_SERVER_PROXY_MAX_CONCURRENCY")
            .and_then(|s| s.parse::<usize>().ok())
            .or(file_cfg.proxy_max_concurrency)
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_PROXY_MAX_CONCURRENCY);

    let auth_max_failures_per_min =
        non_empty_env(&mut env_lookup, "NOTELET_SERVER_AUTH_MAX_FAILURES_PER_MIN")
            .and_then(|s| s.parse::<usize>().ok())
            .or(file_cfg.auth_max_failures_per_min)
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_AUTH_MAX_FAILURES_PER_MIN);

    let proxy_allow_hosts = match non_empty_env(&mut env_lookup, "NOTELET_SERVER_PROXY_ALLOW_HOSTS")
    {
        Some(raw) => raw
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect(),
        None => file_cfg
            .proxy_allow_hosts
            .map(StringOrList::into_host_list)
            .filter(|list| !list.is_empty())
            .unwrap_or_else(security::default_allow_hosts),
    };

    let whisper_url = non_empty_env(&mut env_lookup, "NOTELET_SERVER_WHISPER_URL")
        .or_else(|| {
            file_cfg
                .whisper_url
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| DEFAULT_WHISPER_URL.to_string());

    let update_check_enabled = non_empty_env(&mut env_lookup, "NOTELET_SERVER_UPDATE_CHECK")
        .map(|v| v != "0" && !v.eq_ignore_ascii_case("false"))
        .or(file_cfg.update_check_enabled)
        .unwrap_or(true);

    let update_repo = non_empty_env(&mut env_lookup, "NOTELET_SERVER_UPDATE_REPO")
        .or_else(|| {
            file_cfg
                .update_repo
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| DEFAULT_UPDATE_REPO.to_string());

    let github_token =
        non_empty_env(&mut env_lookup, "NOTELET_SERVER_GITHUB_TOKEN").or_else(|| {
            file_cfg
                .github_token
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });

    Ok(ServerConfig {
        bind,
        port,
        token,
        log_dir,
        log_level,
        cors_origins,
        presence_ttl_secs,
        asr_max_concurrency,
        proxy_max_concurrency,
        auth_max_failures_per_min,
        proxy_allow_hosts,
        whisper_url,
        update_check_enabled,
        update_repo,
        github_token,
    })
}

struct DailyLogInner {
    dir: PathBuf,
    current_date: String,
    file: Option<File>,
}

impl DailyLogInner {
    fn ensure_file(&mut self) -> io::Result<&mut File> {
        let today = Utc::now().format("%Y-%m-%d").to_string();
        if self.file.is_none() || self.current_date != today {
            fs::create_dir_all(&self.dir)?;
            let path = self
                .dir
                .join(format!("{LOG_FILE_PREFIX}{today}{LOG_FILE_SUFFIX}"));
            let f = OpenOptions::new().create(true).append(true).open(path)?;
            self.current_date = today;
            self.file = Some(f);
            prune_old_log_files(&self.dir, LOG_KEEP_FILES);
        }
        Ok(self.file.as_mut().expect("log file opened"))
    }
}

#[derive(Clone)]
struct DailyLogWriter {
    inner: Arc<Mutex<DailyLogInner>>,
}

struct DailyLogGuard {
    inner: Arc<Mutex<DailyLogInner>>,
}

impl Write for DailyLogGuard {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let file = guard.ensure_file()?;
        file.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(file) = guard.file.as_mut() {
            file.flush()?;
        }
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for DailyLogWriter {
    type Writer = DailyLogGuard;

    fn make_writer(&'a self) -> Self::Writer {
        DailyLogGuard {
            inner: self.inner.clone(),
        }
    }
}

fn is_daily_log_name(name: &str) -> bool {
    name.starts_with(LOG_FILE_PREFIX) && name.ends_with(LOG_FILE_SUFFIX)
}

pub(crate) fn prune_old_log_files(dir: &Path, keep: usize) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    let mut files: Vec<(String, PathBuf)> = entries
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let path = e.path();
            if !path.is_file() {
                return None;
            }
            let name = path.file_name()?.to_str()?.to_string();
            if is_daily_log_name(&name) {
                Some((name, path))
            } else {
                None
            }
        })
        .collect();
    files.sort_by(|a, b| b.0.cmp(&a.0));
    if files.len() > keep {
        for (_, old_path) in files.into_iter().skip(keep) {
            let _ = fs::remove_file(old_path);
        }
    }
}

pub fn init_tracing(log_dir: Option<&Path>, log_level: &str) {
    let env_filter =
        EnvFilter::try_new(log_level).unwrap_or_else(|_| EnvFilter::new(DEFAULT_LOG_LEVEL));

    let stdout_layer = tracing_subscriber::fmt::layer()
        .with_target(true)
        .with_ansi(false);

    let file_layer = log_dir.and_then(|dir| {
        if let Err(e) = fs::create_dir_all(dir) {
            eprintln!("WARNING: failed to create log dir '{}': {e}", dir.display());
            return None;
        }
        prune_old_log_files(dir, LOG_KEEP_FILES);
        let writer = DailyLogWriter {
            inner: Arc::new(Mutex::new(DailyLogInner {
                dir: dir.to_path_buf(),
                current_date: String::new(),
                file: None,
            })),
        };
        Some(
            tracing_subscriber::fmt::layer()
                .with_target(true)
                .with_ansi(false)
                .with_writer(writer),
        )
    });

    let _ = tracing_subscriber::registry()
        .with(env_filter)
        .with(stdout_layer)
        .with(file_layer)
        .try_init();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn config_parses_toml_and_env_takes_precedence() {
        let raw = r#"
bind = "127.0.0.1"
port = 9001
token = "file-token"
log_dir = "C:\\logs"
log_level = "debug"
cors_origins = ["https://app.example", "http://localhost:1420"]
presence_ttl_secs = 45
asr_max_concurrency = 4
proxy_max_concurrency = 12
auth_max_failures_per_min = 5
proxy_allow_hosts = ["api.openai.com", "example.org"]
whisper_url = "http://127.0.0.1:9999/inference"
update_check_enabled = false
update_repo = "owner/custom"
github_token = "gh-from-file"
"#;
        let mut envs = HashMap::new();
        envs.insert("NOTELET_SERVER_PORT", "9002".to_string());
        envs.insert("NOTELET_SERVER_TOKEN", "env-token".to_string());
        envs.insert(
            "NOTELET_SERVER_PROXY_ALLOW_HOSTS",
            "api.groq.com".to_string(),
        );

        let cfg = load_config_with_lookup(Some(raw), |k| envs.get(k).cloned()).unwrap();
        assert_eq!(cfg.bind, "127.0.0.1");
        assert_eq!(cfg.port, 9002);
        assert_eq!(cfg.token.as_deref(), Some("env-token"));
        assert_eq!(cfg.log_dir.unwrap(), PathBuf::from("C:\\logs"));
        assert_eq!(cfg.log_level, "debug");
        assert_eq!(
            cfg.cors_origins.as_deref(),
            Some("https://app.example,http://localhost:1420")
        );
        assert_eq!(cfg.presence_ttl_secs, 45);
        assert_eq!(cfg.asr_max_concurrency, 4);
        assert_eq!(cfg.proxy_max_concurrency, 12);
        assert_eq!(cfg.auth_max_failures_per_min, 5);
        assert_eq!(cfg.proxy_allow_hosts, vec!["api.groq.com".to_string()]);
        assert_eq!(cfg.whisper_url, "http://127.0.0.1:9999/inference");
        assert!(!cfg.update_check_enabled);
        assert_eq!(cfg.update_repo, "owner/custom");
        assert_eq!(cfg.github_token.as_deref(), Some("gh-from-file"));
    }

    #[test]
    fn config_rejects_invalid_toml_and_defaults_when_missing() {
        assert!(load_config_with_lookup(Some("port = [bad"), |_| None).is_err());

        let cfg = load_config_with_lookup(None, |_| None).unwrap();
        assert_eq!(cfg.bind, DEFAULT_BIND);
        assert_eq!(cfg.port, DEFAULT_PORT);
        assert!(cfg.token.is_none());
        assert_eq!(cfg.presence_ttl_secs, DEFAULT_PRESENCE_TTL_SECS);
        assert_eq!(cfg.asr_max_concurrency, DEFAULT_ASR_MAX_CONCURRENCY);
        assert_eq!(cfg.proxy_max_concurrency, DEFAULT_PROXY_MAX_CONCURRENCY);
        assert_eq!(
            cfg.auth_max_failures_per_min,
            DEFAULT_AUTH_MAX_FAILURES_PER_MIN
        );
        assert!(cfg.update_check_enabled);
    }

    #[test]
    fn prune_old_log_files_keeps_latest_seven() {
        let dir = std::env::temp_dir().join(format!(
            "notelet-server-log-prune-test-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        for day in 1..=9 {
            fs::write(dir.join(format!("notelet-server-2026-12-0{day}.log")), "x").unwrap();
        }
        fs::write(dir.join("other.log"), "keep").unwrap();

        prune_old_log_files(&dir, 7);
        assert!(dir.join("other.log").exists());
        assert!(!dir.join("notelet-server-2026-12-01.log").exists());
        assert!(!dir.join("notelet-server-2026-12-02.log").exists());
        assert!(dir.join("notelet-server-2026-12-03.log").exists());
        assert!(dir.join("notelet-server-2026-12-09.log").exists());
        let _ = fs::remove_dir_all(&dir);
    }
}

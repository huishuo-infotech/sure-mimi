//! Validated S7CommPlus driver configuration parsed from [`DriverEndpointConfig`].
//!
//! Supports:
//! - TLS 1.3/1.2 (`tls = true | tls | tls13 | insecure | verify | system | ca | pin`)
//! - Non-TLS V3 CSI SessionKey & Plain V1 (`tls = false | off | plain | nontls | v3_nontls | csi`)
//! - Auto-negotiation (`tls = auto`, default when omitted: tries TLS first, falls back to Non-TLS V3 CSI / V1)
//! - Password & UMAC authentication via `DriverAuth::UsernamePassword` (TLS Legacy/New & V1 SessionKey).

use s7commplus_rs::{ConnectOptions, TlsVerifyMode, TransportMode};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;
use suremimi_core_types::ScanClassConfig;
use suremimi_driver_sdk::{DriverAuth, DriverEndpointConfig, DriverError, Result};

/// Default Siemens ISO-on-TCP / S7CommPlus port.
pub const DEFAULT_S7_PORT: u16 = 102;
pub const DEFAULT_LOCAL_TSAP: u16 = 0x0600;
pub const DEFAULT_REMOTE_TSAP: &str = "SIMATIC-ROOT-HMI";
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_IO_TIMEOUT_MS: u64 = 15_000;
pub const DEFAULT_MAX_RECONNECT_BACKOFF_MS: u64 = 30_000;

/// Default multi-tier scan classes for S7-1200/S7-1500 subscriptions.
pub fn default_scan_classes() -> Vec<ScanClassConfig> {
    vec![
        ScanClassConfig {
            name: "fast".to_string(),
            interval_ms: 100,
            mode: "auto".to_string(),
        },
        ScanClassConfig {
            name: "medium".to_string(),
            interval_ms: 500,
            mode: "auto".to_string(),
        },
        ScanClassConfig {
            name: "slow".to_string(),
            interval_ms: 2_000,
            mode: "auto".to_string(),
        },
    ]
}

/// Subscription strategy for S7CommPlus data change delivery.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S7SubscriptionMode {
    /// Automatically prefer native S7CommPlus hardware push (`CreateObject(CLASS_SUBSCRIPTION)`,
    /// `RouteMode = 0x20`, `CreditLimit = -1`). Falls back to RBE polling if the PLC reports
    /// `subscriptions_max == 0` or rejects a requested sub-100ms cycle time (allowing sub-100ms
    /// scan classes to still achieve ~25ms polling RTT on S7-1500 FW V2.9).
    #[default]
    Auto,
    /// Require native S7CommPlus hardware push. If the PLC rejects a requested `cycle_time_ms < 100`,
    /// automatically clamps and retries at the PLC's `100ms` hardware floor.
    Native,
    /// Force classic client-side RBE polling (`GetMultiVariables`).
    Poll,
}

pub const DEFAULT_NATIVE_MAX_ITEMS_PER_SUB: usize = 500;

/// Transport security mode persisted in [`S7PlusConfig`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S7TransportMode {
    /// Try TLS 1.3/1.2 first; fall back to Non-TLS V3 CSI / Plain V1 if declined by the PLC.
    #[default]
    Auto,
    /// Require TLS 1.3/1.2 over COTP (`InitSsl` + pure-Rust `rustls`).
    Tls,
    /// Non-TLS over COTP: skips `InitSsl` and negotiates V3 CSI SessionKey or Plain V1.
    NonTls,
}

impl S7TransportMode {
    pub fn to_wire_mode(self) -> TransportMode {
        match self {
            Self::Auto => TransportMode::Auto,
            Self::Tls => TransportMode::Tls,
            Self::NonTls => TransportMode::NonTls,
        }
    }
}

/// TLS certificate verification mode persisted in [`S7PlusConfig`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S7TlsMode {
    /// Accept TIA Portal self-signed certificates (default).
    #[default]
    InsecureSkipVerify,
    /// Verify PLC certificate against a PEM CA file (including self-signed PLC CA).
    VerifyWithCaPem(PathBuf),
    /// Pin the PLC leaf certificate's exact SHA-256 fingerprint (64 hex chars).
    VerifySha256Pin([u8; 32]),
    /// Verify PLC certificate against WebPKI root certificates.
    SystemDefault,
}

impl S7TlsMode {
    pub fn to_wire_verify_mode(&self) -> TlsVerifyMode {
        match self {
            Self::InsecureSkipVerify => TlsVerifyMode::InsecureSkipVerify,
            Self::VerifyWithCaPem(p) => TlsVerifyMode::VerifyWithCaPem(p.clone()),
            Self::VerifySha256Pin(pin) => TlsVerifyMode::VerifySha256Pin(*pin),
            Self::SystemDefault => TlsVerifyMode::SystemDefault,
        }
    }
}

/// Validated Siemens S7CommPlus connection and polling configuration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct S7PlusConfig {
    pub host: String,
    pub port: u16,
    pub local_tsap: u16,
    pub remote_tsap: Vec<u8>,
    pub connect_timeout_ms: u64,
    pub io_timeout_ms: u64,
    pub scan_classes: Vec<ScanClassConfig>,
    pub max_reconnect_backoff_ms: u64,
    #[serde(default)]
    pub transport_mode: S7TransportMode,
    #[serde(default)]
    pub tls_mode: S7TlsMode,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub session_key_fingerprint: Option<String>,
    #[serde(default)]
    pub max_request_bytes: usize,
    #[serde(default)]
    pub subscription_mode: S7SubscriptionMode,
    #[serde(default = "default_native_max_items_per_sub")]
    pub native_max_items_per_sub: usize,
}

fn default_native_max_items_per_sub() -> usize {
    DEFAULT_NATIVE_MAX_ITEMS_PER_SUB
}

impl Default for S7PlusConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: DEFAULT_S7_PORT,
            local_tsap: DEFAULT_LOCAL_TSAP,
            remote_tsap: DEFAULT_REMOTE_TSAP.as_bytes().to_vec(),
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            io_timeout_ms: DEFAULT_IO_TIMEOUT_MS,
            scan_classes: default_scan_classes(),
            max_reconnect_backoff_ms: DEFAULT_MAX_RECONNECT_BACKOFF_MS,
            transport_mode: S7TransportMode::default(),
            tls_mode: S7TlsMode::default(),
            username: None,
            password: None,
            session_key_fingerprint: None,
            max_request_bytes: 0,
            subscription_mode: S7SubscriptionMode::default(),
            native_max_items_per_sub: DEFAULT_NATIVE_MAX_ITEMS_PER_SUB,
        }
    }
}

impl S7PlusConfig {
    /// Parse and validate an [`S7PlusConfig`] from a unified [`DriverEndpointConfig`].
    ///
    /// Accepts `endpoint_url` in formats:
    /// - `s7plus://10.10.10.10:102`
    /// - `s7plus://10.10.10.10`
    /// - `s7://10.10.10.10:102`
    /// - `10.10.10.10:102` or `10.10.10.10`
    pub fn from_endpoint_config(cfg: &DriverEndpointConfig) -> Result<Self> {
        let (username, password) = match &cfg.auth {
            DriverAuth::Anonymous => (None, None),
            DriverAuth::UsernamePassword { username, password } => {
                let u = username.trim();
                let p = password.as_str();
                if p.is_empty() {
                    return Err(DriverError::InvalidConfig(
                        "S7CommPlus UsernamePassword auth requires a non-empty password".to_string(),
                    ));
                }
                (
                    (!u.is_empty()).then(|| u.to_string()),
                    Some(p.to_string()),
                )
            }
            DriverAuth::X509Certificate { .. } => {
                return Err(DriverError::InvalidConfig(
                    "S7CommPlus client X.509 certificate authentication is not supported; use Anonymous or UsernamePassword auth with optional extra.tls / extra.tls_ca_pem / extra.tls_cert_sha256".to_string(),
                ));
            }
        };

        let raw = cfg.endpoint_url.trim();
        if raw.is_empty() {
            return Err(DriverError::InvalidConfig(
                "S7CommPlus endpoint_url must not be empty".to_string(),
            ));
        }

        let stripped = raw
            .strip_prefix("s7plus://")
            .or_else(|| raw.strip_prefix("s7://"))
            .unwrap_or(raw);

        let authority = stripped.split('/').next().unwrap_or("").trim();
        if authority.is_empty() {
            return Err(DriverError::InvalidConfig(format!(
                "missing host in S7CommPlus endpoint_url `{raw}`"
            )));
        }

        let (host, port) = parse_host_port(authority, DEFAULT_S7_PORT)?;

        let local_tsap = match cfg.extra.get("local_tsap") {
            Some(serde_json::Value::Number(n)) => n
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .ok_or_else(|| {
                    DriverError::InvalidConfig(format!("invalid local_tsap `{n}`"))
                })?,
            Some(serde_json::Value::String(s)) => parse_u16_flex(s).ok_or_else(|| {
                DriverError::InvalidConfig(format!("invalid local_tsap `{s}`"))
            })?,
            Some(other) => {
                return Err(DriverError::InvalidConfig(format!(
                    "local_tsap must be integer or hex string, got `{other}`"
                )));
            }
            None => DEFAULT_LOCAL_TSAP,
        };

        let remote_tsap = match cfg.extra.get("remote_tsap") {
            Some(serde_json::Value::String(s)) if !s.is_empty() => s.as_bytes().to_vec(),
            Some(serde_json::Value::Array(arr)) => {
                let mut bytes = Vec::with_capacity(arr.len());
                for item in arr {
                    let b = item
                        .as_u64()
                        .and_then(|v| u8::try_from(v).ok())
                        .ok_or_else(|| {
                            DriverError::InvalidConfig(
                                "remote_tsap byte array must contain values 0..=255".to_string(),
                            )
                        })?;
                    bytes.push(b);
                }
                if bytes.is_empty() {
                    return Err(DriverError::InvalidConfig(
                        "remote_tsap must not be empty".to_string(),
                    ));
                }
                bytes
            }
            Some(_) => {
                return Err(DriverError::InvalidConfig(
                    "remote_tsap must be a non-empty string or byte array".to_string(),
                ));
            }
            None => DEFAULT_REMOTE_TSAP.as_bytes().to_vec(),
        };

        let connect_timeout_ms = cfg
            .extra
            .get("connect_timeout_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or_else(|| cfg.timeout_ms.max(500))
            .max(100);

        let io_timeout_ms = cfg
            .extra
            .get("io_timeout_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or_else(|| cfg.timeout_ms.max(DEFAULT_IO_TIMEOUT_MS))
            .max(100);

        let max_reconnect_backoff_ms = cfg
            .extra
            .get("max_reconnect_backoff_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or(DEFAULT_MAX_RECONNECT_BACKOFF_MS)
            .max(500);

        let scan_classes = match cfg.extra.get("scan_classes") {
            Some(v) => {
                let parsed: Vec<ScanClassConfig> =
                    serde_json::from_value(v.clone()).map_err(|e| {
                        DriverError::InvalidConfig(format!("invalid scan_classes config: {e}"))
                    })?;
                if parsed.is_empty() {
                    default_scan_classes()
                } else {
                    for sc in &parsed {
                        if sc.interval_ms == 0 {
                            return Err(DriverError::InvalidConfig(format!(
                                "scan class `{}` interval_ms must be > 0",
                                sc.name
                            )));
                        }
                    }
                    parsed
                }
            }
            None => default_scan_classes(),
        };

        let tls_ca_pem = cfg
            .extra
            .get("tls_ca_pem")
            .or_else(|| cfg.extra.get("ca_pem"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);

        let tls_cert_pin = match cfg
            .extra
            .get("tls_cert_sha256")
            .or_else(|| cfg.extra.get("cert_sha256"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(hex_str) => Some(parse_sha256_pin(hex_str)?),
            None => None,
        };

        let default_tls_verify = || match (&tls_cert_pin, &tls_ca_pem) {
            (Some(pin), _) => S7TlsMode::VerifySha256Pin(*pin),
            (None, Some(path)) => S7TlsMode::VerifyWithCaPem(path.clone()),
            (None, None) => S7TlsMode::InsecureSkipVerify,
        };

        let (transport_mode, tls_mode) = match cfg.extra.get("tls") {
            None => (
                if tls_cert_pin.is_some() || tls_ca_pem.is_some() {
                    S7TransportMode::Tls
                } else {
                    S7TransportMode::Auto
                },
                default_tls_verify(),
            ),
            Some(serde_json::Value::Bool(true)) => (S7TransportMode::Tls, default_tls_verify()),
            Some(serde_json::Value::Bool(false)) => {
                (S7TransportMode::NonTls, S7TlsMode::InsecureSkipVerify)
            }
            Some(serde_json::Value::String(s)) => {
                let norm = s.trim().to_ascii_lowercase();
                match norm.as_str() {
                    "" | "auto" => (S7TransportMode::Auto, default_tls_verify()),
                    "true" | "tls" | "tls13" | "tls1.3" | "insecure" | "skip_verify" => {
                        (S7TransportMode::Tls, default_tls_verify())
                    }
                    "system" | "system_default" | "verify_system" => {
                        (S7TransportMode::Tls, S7TlsMode::SystemDefault)
                    }
                    "verify" | "strict" => (
                        S7TransportMode::Tls,
                        match (&tls_cert_pin, &tls_ca_pem) {
                            (Some(pin), _) => S7TlsMode::VerifySha256Pin(*pin),
                            (None, Some(path)) => S7TlsMode::VerifyWithCaPem(path.clone()),
                            (None, None) => S7TlsMode::SystemDefault,
                        },
                    ),
                    "ca" => {
                        let path = tls_ca_pem.ok_or_else(|| {
                            DriverError::InvalidConfig(
                                "S7CommPlus `tls=\"ca\"` requires `extra.tls_ca_pem` to specify a PEM CA file".to_string(),
                            )
                        })?;
                        (S7TransportMode::Tls, S7TlsMode::VerifyWithCaPem(path))
                    }
                    "pin" => {
                        let pin = tls_cert_pin.ok_or_else(|| {
                            DriverError::InvalidConfig(
                                "S7CommPlus `tls=\"pin\"` requires `extra.tls_cert_sha256` (64 hex chars)".to_string(),
                            )
                        })?;
                        (S7TransportMode::Tls, S7TlsMode::VerifySha256Pin(pin))
                    }
                    "false" | "off" | "none" | "disabled" | "plain" | "nontls" | "non_tls"
                    | "v3_nontls" | "csi" | "session_key" => {
                        (S7TransportMode::NonTls, S7TlsMode::InsecureSkipVerify)
                    }
                    _ => {
                        return Err(DriverError::InvalidConfig(format!(
                            "invalid S7CommPlus `tls` mode `{s}` (expected auto | true | tls | insecure | verify | system | ca | pin | false | off | plain | v3_nontls | csi)"
                        )));
                    }
                }
            }
            Some(other) => {
                return Err(DriverError::InvalidConfig(format!(
                    "S7CommPlus `tls` option must be a boolean or string, got `{other}`"
                )));
            }
        };

        let session_key_fingerprint = cfg
            .extra
            .get("session_key_fingerprint")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        let max_request_bytes = cfg
            .extra
            .get("max_request_bytes")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as usize;

        let subscription_mode = match cfg
            .extra
            .get("subscription_mode")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
        {
            None => S7SubscriptionMode::Auto,
            Some(ref s) if s.is_empty() || s == "auto" => S7SubscriptionMode::Auto,
            Some(ref s) if matches!(s.as_str(), "native" | "push" | "hardware" | "subscription") => {
                S7SubscriptionMode::Native
            }
            Some(ref s) if matches!(s.as_str(), "poll" | "poll_rbe" | "polling") => {
                S7SubscriptionMode::Poll
            }
            Some(other) => {
                return Err(DriverError::InvalidConfig(format!(
                    "invalid S7CommPlus `subscription_mode` `{other}` (expected auto | native | poll)"
                )));
            }
        };

        let native_max_items_per_sub = cfg
            .extra
            .get("native_max_items_per_sub")
            .and_then(|v| v.as_u64())
            .map(|n| (n as usize).clamp(1, 2000))
            .unwrap_or(DEFAULT_NATIVE_MAX_ITEMS_PER_SUB);

        Ok(Self {
            host,
            port,
            local_tsap,
            remote_tsap,
            connect_timeout_ms,
            io_timeout_ms,
            scan_classes,
            max_reconnect_backoff_ms,
            transport_mode,
            tls_mode,
            username,
            password,
            session_key_fingerprint,
            max_request_bytes,
            subscription_mode,
            native_max_items_per_sub,
        })
    }

    /// Return `host:port` TCP target address string.
    pub fn socket_addr(&self) -> String {
        if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    /// Build [`ConnectOptions`] for `s7commplus_rs::S7CommPlusClient::connect`.
    pub fn to_connect_options(&self) -> ConnectOptions {
        ConnectOptions {
            local_tsap: self.local_tsap,
            remote_tsap: self.remote_tsap.clone(),
            connect_timeout: Duration::from_millis(self.connect_timeout_ms),
            io_timeout: Duration::from_millis(self.io_timeout_ms),
            tls_verify: self.tls_mode.to_wire_verify_mode(),
            transport_mode: self.transport_mode.to_wire_mode(),
            password: self.password.clone(),
            username: self.username.clone(),
            session_key_fingerprint: self.session_key_fingerprint.clone(),
            max_request_bytes: self.max_request_bytes,
            ..ConnectOptions::default()
        }
    }
}

fn parse_sha256_pin(raw: &str) -> Result<[u8; 32]> {
    let cleaned: String = raw
        .chars()
        .filter(|c| !matches!(c, ':' | ' ' | '-'))
        .collect();
    if cleaned.len() != 64 {
        return Err(DriverError::InvalidConfig(format!(
            "tls_cert_sha256 must be 64 hex characters (32 bytes), got `{raw}`"
        )));
    }
    let mut out = [0u8; 32];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&cleaned[2 * i..2 * i + 2], 16).map_err(|_| {
            DriverError::InvalidConfig(format!("invalid hex in tls_cert_sha256 `{raw}`"))
        })?;
    }
    Ok(out)
}

fn parse_u16_flex(s: &str) -> Option<u16> {
    let trimmed = s.trim();
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        u16::from_str_radix(hex, 16).ok()
    } else {
        trimmed.parse::<u16>().ok()
    }
}

fn parse_host_port(authority: &str, default_port: u16) -> Result<(String, u16)> {
    if let Some(rest) = authority.strip_prefix('[') {
        let Some((host, tail)) = rest.split_once(']') else {
            return Err(DriverError::InvalidConfig(format!(
                "unterminated IPv6 host in `{authority}`"
            )));
        };
        if host.is_empty() {
            return Err(DriverError::InvalidConfig(format!(
                "empty IPv6 host in `{authority}`"
            )));
        }
        if tail.is_empty() {
            return Ok((host.to_string(), default_port));
        }
        let port_str = tail.strip_prefix(':').ok_or_else(|| {
            DriverError::InvalidConfig(format!("invalid port suffix in `{authority}`"))
        })?;
        let port = port_str.parse::<u16>().map_err(|_| {
            DriverError::InvalidConfig(format!("invalid port `{port_str}` in `{authority}`"))
        })?;
        return Ok((host.to_string(), port));
    }

    if let Some((host, port_str)) = authority.rsplit_once(':') {
        if host.is_empty() {
            return Err(DriverError::InvalidConfig(format!(
                "missing host in `{authority}`"
            )));
        }
        let port = port_str.parse::<u16>().map_err(|_| {
            DriverError::InvalidConfig(format!("invalid port `{port_str}` in `{authority}`"))
        })?;
        Ok((host.to_string(), port))
    } else {
        Ok((authority.to_string(), default_port))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_driver_sdk::ProtocolKind;

    #[test]
    fn parses_endpoint_config_with_defaults_and_overrides() {
        let mut ep = DriverEndpointConfig::new(
            "plc-1",
            "BodyShop S7-1500",
            ProtocolKind::S7CommPlus,
            "s7plus://10.10.10.25",
        );
        let cfg = S7PlusConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(cfg.host, "10.10.10.25");
        assert_eq!(cfg.port, 102);
        assert_eq!(cfg.local_tsap, 0x0600);
        assert_eq!(cfg.remote_tsap, b"SIMATIC-ROOT-HMI");
        assert_eq!(cfg.scan_classes.len(), 3);
        assert_eq!(cfg.socket_addr(), "10.10.10.25:102");
        assert_eq!(cfg.transport_mode, S7TransportMode::Auto);
        assert_eq!(cfg.tls_mode, S7TlsMode::InsecureSkipVerify);

        ep.endpoint_url = "s7plus://10.0.1.50:1102".to_string();
        ep.extra
            .insert("local_tsap".into(), serde_json::json!("0x0700"));
        ep.extra
            .insert("remote_tsap".into(), serde_json::json!("SIMATIC-HMI-02"));
        ep.extra
            .insert("connect_timeout_ms".into(), serde_json::json!(2500));
        ep.extra
            .insert("io_timeout_ms".into(), serde_json::json!(8000));
        ep.extra
            .insert("max_reconnect_backoff_ms".into(), serde_json::json!(10000));
        ep.extra.insert("tls".into(), serde_json::json!("verify"));
        ep.extra
            .insert("tls_ca_pem".into(), serde_json::json!("/etc/ssl/plc-ca.pem"));
        ep.extra.insert(
            "scan_classes".into(),
            serde_json::json!([
                {"name": "ultra", "interval_ms": 50, "mode": "poll_rbe"},
                {"name": "normal", "interval_ms": 500, "mode": "poll_rbe"}
            ]),
        );

        let custom = S7PlusConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(custom.host, "10.0.1.50");
        assert_eq!(custom.port, 1102);
        assert_eq!(custom.transport_mode, S7TransportMode::Tls);
        assert_eq!(
            custom.tls_mode,
            S7TlsMode::VerifyWithCaPem(PathBuf::from("/etc/ssl/plc-ca.pem"))
        );
        assert_eq!(
            custom.to_connect_options().tls_verify,
            TlsVerifyMode::VerifyWithCaPem(PathBuf::from("/etc/ssl/plc-ca.pem"))
        );
    }

    #[test]
    fn parses_tls_nontls_v3_csi_pin_and_password_auth() {
        let mut ep = DriverEndpointConfig::new(
            "plc-v3",
            "Non-TLS V3 CSI PLC",
            ProtocolKind::S7CommPlus,
            "s7plus://10.10.10.25",
        );

        // Non-TLS V3 CSI / Plain V1 via boolean or string aliases
        ep.extra.insert("tls".into(), serde_json::json!(false));
        let c1 = S7PlusConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(c1.transport_mode, S7TransportMode::NonTls);
        assert_eq!(c1.to_connect_options().transport_mode, TransportMode::NonTls);

        ep.extra.insert("tls".into(), serde_json::json!("v3_nontls"));
        ep.extra.insert(
            "session_key_fingerprint".into(),
            serde_json::json!("00:0448ACCBD5A0BFD2"),
        );
        ep.auth = DriverAuth::UsernamePassword {
            username: "engineer".to_string(),
            password: "secret".to_string(),
        };
        let c2 = S7PlusConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(c2.transport_mode, S7TransportMode::NonTls);
        assert_eq!(c2.username.as_deref(), Some("engineer"));
        assert_eq!(c2.password.as_deref(), Some("secret"));
        assert_eq!(
            c2.session_key_fingerprint.as_deref(),
            Some("00:0448ACCBD5A0BFD2")
        );

        // SHA-256 certificate pinning
        ep.extra.insert("tls".into(), serde_json::json!("pin"));
        ep.extra.insert(
            "tls_cert_sha256".into(),
            serde_json::json!("aa".repeat(32)),
        );
        let c3 = S7PlusConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(c3.transport_mode, S7TransportMode::Tls);
        assert_eq!(c3.tls_mode, S7TlsMode::VerifySha256Pin([0xAA; 32]));
    }

    #[test]
    fn rejects_invalid_endpoint_configs() {
        let ep = DriverEndpointConfig::new("plc", "Bad", ProtocolKind::S7CommPlus, "s7plus://");
        assert!(S7PlusConfig::from_endpoint_config(&ep).is_err());

        let ep2 = DriverEndpointConfig::new(
            "plc",
            "BadPort",
            ProtocolKind::S7CommPlus,
            "s7plus://10.0.0.1:99999",
        );
        assert!(S7PlusConfig::from_endpoint_config(&ep2).is_err());

        let mut ep3 = DriverEndpointConfig::new(
            "plc",
            "BadSubMode",
            ProtocolKind::S7CommPlus,
            "s7plus://10.0.0.1:102",
        );
        ep3.extra
            .insert("subscription_mode".into(), serde_json::json!("bogus"));
        assert!(S7PlusConfig::from_endpoint_config(&ep3).is_err());
    }

    #[test]
    fn parses_subscription_modes_and_native_chunk_limit() {
        let mut ep = DriverEndpointConfig::new(
            "plc",
            "S7-1516",
            ProtocolKind::S7CommPlus,
            "s7plus://10.10.10.25",
        );
        let def = S7PlusConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(def.subscription_mode, S7SubscriptionMode::Auto);
        assert_eq!(def.native_max_items_per_sub, DEFAULT_NATIVE_MAX_ITEMS_PER_SUB);

        ep.extra
            .insert("subscription_mode".into(), serde_json::json!("native"));
        ep.extra
            .insert("native_max_items_per_sub".into(), serde_json::json!(250));
        let native = S7PlusConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(native.subscription_mode, S7SubscriptionMode::Native);
        assert_eq!(native.native_max_items_per_sub, 250);

        ep.extra
            .insert("subscription_mode".into(), serde_json::json!("poll_rbe"));
        let poll = S7PlusConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(poll.subscription_mode, S7SubscriptionMode::Poll);
    }
}

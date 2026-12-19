//! Validated OPC UA endpoint, security policy, and identity token configuration.

use opcua::client::IdentityToken;
use opcua::crypto::SecurityPolicy;
use opcua::types::{
    EndpointDescription, MessageSecurityMode, UAString, UserTokenPolicy, UserTokenType,
};
use std::path::PathBuf;
use std::str::FromStr;
use suremimi_driver_sdk::{DriverAuth, DriverEndpointConfig, DriverError, Result};

/// Parsed and validated OPC UA connection parameters derived from [`DriverEndpointConfig`].
#[derive(Clone, Debug)]
pub struct OpcUaConfig {
    pub endpoint_url: String,
    pub security_policy: SecurityPolicy,
    pub security_mode: MessageSecurityMode,
    pub auth: DriverAuth,
    pub timeout_ms: u64,
    pub application_name: String,
    pub application_uri: String,
    pub pki_dir: PathBuf,
    pub trust_server_certs: bool,
    pub verify_server_certs: bool,
    pub session_retry_limit: i32,
    pub keep_alive_ms: u64,
}

impl OpcUaConfig {
    /// Validate and normalize a [`DriverEndpointConfig`] for OPC UA.
    pub fn from_endpoint_config(cfg: &DriverEndpointConfig) -> Result<Self> {
        let url = cfg.endpoint_url.trim();
        if !url.starts_with("opc.tcp://") || url.len() <= "opc.tcp://".len() {
            return Err(DriverError::InvalidConfig(format!(
                "OPC UA endpoint_url must start with `opc.tcp://`, got `{url}`"
            )));
        }

        let security_policy = parse_security_policy(cfg.security_policy.as_deref())?;
        let security_mode = parse_security_mode(cfg.security_mode.as_deref(), security_policy)?;

        if security_policy == SecurityPolicy::None && security_mode != MessageSecurityMode::None {
            return Err(DriverError::InvalidConfig(format!(
                "security_mode `{security_mode}` is incompatible with security_policy `None`"
            )));
        }
        if security_policy != SecurityPolicy::None && security_mode == MessageSecurityMode::None {
            return Err(DriverError::InvalidConfig(format!(
                "security_policy `{security_policy}` requires security_mode `Sign` or `SignAndEncrypt`"
            )));
        }

        let application_name = cfg
            .extra
            .get("application_name")
            .and_then(|v| v.as_str())
            .unwrap_or("SureMimi OPC UA Client")
            .to_string();

        let application_uri = cfg
            .extra
            .get("application_uri")
            .and_then(|v| v.as_str())
            .unwrap_or("urn:suremimi:opcua-client")
            .to_string();

        let pki_dir = cfg
            .extra
            .get("pki_dir")
            .and_then(|v| v.as_str())
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join("suremimi-opcua-pki"));

        let trust_server_certs = cfg
            .extra
            .get("trust_server_certs")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);

        let verify_server_certs = cfg
            .extra
            .get("verify_server_certs")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let session_retry_limit = cfg
            .extra
            .get("session_retry_limit")
            .and_then(|v| v.as_i64())
            .map(|n| n.clamp(-1, 100) as i32)
            .unwrap_or(3);

        let keep_alive_ms = cfg
            .extra
            .get("keep_alive_ms")
            .and_then(|v| v.as_u64())
            .unwrap_or(10_000)
            .max(1_000);

        Ok(Self {
            endpoint_url: url.to_string(),
            security_policy,
            security_mode,
            auth: cfg.auth.clone(),
            timeout_ms: cfg.timeout_ms.max(500),
            application_name,
            application_uri,
            pki_dir,
            trust_server_certs,
            verify_server_certs,
            session_retry_limit,
            keep_alive_ms,
        })
    }

    /// Build the `async-opcua` [`EndpointDescription`] for matching against server discovery.
    pub fn to_endpoint_description(&self) -> EndpointDescription {
        let policy_uri = self.security_policy.to_uri();
        let token_policy = match &self.auth {
            DriverAuth::Anonymous => UserTokenPolicy::anonymous(),
            DriverAuth::UsernamePassword { .. } => UserTokenPolicy {
                policy_id: UAString::from("username"),
                token_type: UserTokenType::UserName,
                issued_token_type: UAString::null(),
                issuer_endpoint_url: UAString::null(),
                security_policy_uri: UAString::null(),
            },
            DriverAuth::X509Certificate { .. } => UserTokenPolicy {
                policy_id: UAString::from("x509"),
                token_type: UserTokenType::Certificate,
                issued_token_type: UAString::null(),
                issuer_endpoint_url: UAString::null(),
                security_policy_uri: UAString::null(),
            },
        };

        EndpointDescription::from((
            self.endpoint_url.as_str(),
            policy_uri,
            self.security_mode,
            token_policy,
        ))
    }

    /// Build the `async-opcua` [`IdentityToken`] from configured authentication credentials.
    pub fn to_identity_token(&self) -> Result<IdentityToken> {
        match &self.auth {
            DriverAuth::Anonymous => Ok(IdentityToken::Anonymous),
            DriverAuth::UsernamePassword { username, password } => {
                if username.is_empty() {
                    return Err(DriverError::InvalidConfig(
                        "username cannot be empty for UsernamePassword auth".to_string(),
                    ));
                }
                Ok(IdentityToken::new_user_name(
                    username.clone(),
                    password.clone(),
                ))
            }
            DriverAuth::X509Certificate {
                cert_path,
                key_path,
            } => IdentityToken::new_x509_path(cert_path, key_path).map_err(|e| {
                DriverError::InvalidConfig(format!(
                    "failed to load X509 client identity certificate `{cert_path}`: {e}"
                ))
            }),
        }
    }
}

/// Parse an optional security policy name or OPC UA URI into [`SecurityPolicy`].
pub fn parse_security_policy(raw: Option<&str>) -> Result<SecurityPolicy> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(SecurityPolicy::None);
    };

    if let Ok(policy) = SecurityPolicy::from_str(s) {
        if policy != SecurityPolicy::Unknown {
            return Ok(policy);
        }
    }

    match s.to_ascii_lowercase().as_str() {
        "none" => Ok(SecurityPolicy::None),
        "basic256sha256" => Ok(SecurityPolicy::Basic256Sha256),
        "aes128_sha256_rsaoaep" | "aes128sha256rsaoaep" => Ok(SecurityPolicy::Aes128Sha256RsaOaep),
        "aes256_sha256_rsapss" | "aes256sha256rsapss" => Ok(SecurityPolicy::Aes256Sha256RsaPss),
        "basic256" => Ok(SecurityPolicy::Basic256),
        "basic128rsa15" => Ok(SecurityPolicy::Basic128Rsa15),
        other => Err(DriverError::InvalidConfig(format!(
            "unsupported OPC UA security_policy `{other}`"
        ))),
    }
}

/// Parse an optional message security mode name into [`MessageSecurityMode`].
pub fn parse_security_mode(
    raw: Option<&str>,
    policy: SecurityPolicy,
) -> Result<MessageSecurityMode> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(if policy == SecurityPolicy::None {
            MessageSecurityMode::None
        } else {
            MessageSecurityMode::SignAndEncrypt
        });
    };

    match s.to_ascii_lowercase().as_str() {
        "none" => Ok(MessageSecurityMode::None),
        "sign" => Ok(MessageSecurityMode::Sign),
        "signandencrypt" | "sign_and_encrypt" => Ok(MessageSecurityMode::SignAndEncrypt),
        other => Err(DriverError::InvalidConfig(format!(
            "unsupported OPC UA security_mode `{other}`"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_driver_sdk::ProtocolKind;

    #[test]
    fn validates_opcua_url_and_security_combinations() {
        let mut cfg = DriverEndpointConfig::new(
            "plc-1",
            "Test PLC",
            ProtocolKind::OpcUa,
            "http://127.0.0.1:4840",
        );
        assert!(OpcUaConfig::from_endpoint_config(&cfg).is_err());

        cfg.endpoint_url = "opc.tcp://127.0.0.1:4840".to_string();
        let ok = OpcUaConfig::from_endpoint_config(&cfg).unwrap();
        assert_eq!(ok.security_policy, SecurityPolicy::None);
        assert_eq!(ok.security_mode, MessageSecurityMode::None);

        // Policy Basic256Sha256 defaults to SignAndEncrypt when mode omitted
        cfg.security_policy = Some("Basic256Sha256".to_string());
        cfg.security_mode = None;
        let enc = OpcUaConfig::from_endpoint_config(&cfg).unwrap();
        assert_eq!(enc.security_policy, SecurityPolicy::Basic256Sha256);
        assert_eq!(enc.security_mode, MessageSecurityMode::SignAndEncrypt);

        // Policy None with SignAndEncrypt must be rejected
        cfg.security_policy = Some("None".to_string());
        cfg.security_mode = Some("SignAndEncrypt".to_string());
        assert!(OpcUaConfig::from_endpoint_config(&cfg).is_err());

        // Aes128Sha256RsaOaep + Sign is accepted
        cfg.security_policy = Some("Aes128Sha256RsaOaep".to_string());
        cfg.security_mode = Some("Sign".to_string());
        let aes = OpcUaConfig::from_endpoint_config(&cfg).unwrap();
        assert_eq!(aes.security_policy, SecurityPolicy::Aes128Sha256RsaOaep);
        assert_eq!(aes.security_mode, MessageSecurityMode::Sign);
    }

    #[test]
    fn builds_anonymous_and_username_identity_tokens() {
        let mut cfg = DriverEndpointConfig::new(
            "plc-2",
            "Auth PLC",
            ProtocolKind::OpcUa,
            "opc.tcp://10.0.0.5:4840",
        );
        let anon = OpcUaConfig::from_endpoint_config(&cfg).unwrap();
        assert!(matches!(
            anon.to_identity_token().unwrap(),
            IdentityToken::Anonymous
        ));

        cfg.auth = DriverAuth::UsernamePassword {
            username: "operator".to_string(),
            password: "secret".to_string(),
        };
        let user = OpcUaConfig::from_endpoint_config(&cfg).unwrap();
        assert!(matches!(
            user.to_identity_token().unwrap(),
            IdentityToken::UserName(_, _)
        ));
    }
}

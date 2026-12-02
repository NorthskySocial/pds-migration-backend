use crate::{
    build_agent, login_helper, recommended_plc, sign_plc, submit_plc, MigrationError,
    RecommendedDidOutputData, REDACTED,
};
use serde::{Deserialize, Serialize};
use std::fmt;

fn build_migration_plc_input(
    recommended: RecommendedDidOutputData,
    plc_token: &str,
    user_recovery_key: Option<&str>,
) -> Result<bsky_sdk::api::com::atproto::identity::sign_plc_operation::InputData, MigrationError> {
    let mut rotation_keys = recommended.rotation_keys.unwrap_or_default();
    if let Some(recovery_key) = user_recovery_key {
        rotation_keys.insert(0, recovery_key.to_string());
    }
    Ok(
        bsky_sdk::api::com::atproto::identity::sign_plc_operation::InputData {
            also_known_as: recommended.also_known_as,
            rotation_keys: Some(rotation_keys),
            services: recommended.services,
            token: Some(plc_token.to_string()),
            verification_methods: recommended.verification_methods,
        },
    )
}

#[derive(Deserialize, Serialize)]
pub struct MigratePlcRequest {
    pub destination: String,
    pub destination_token: String,
    pub origin: String,
    pub did: String,
    pub origin_token: String,
    pub plc_signing_token: String,
    #[serde(skip_serializing_if = "core::option::Option::is_none")]
    pub user_recovery_key: Option<String>,
}

impl fmt::Debug for MigratePlcRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MigratePlcRequest")
            .field("destination", &self.destination)
            .field("destination_token", &REDACTED)
            .field("origin", &self.origin)
            .field("did", &self.did)
            .field("origin_token", &REDACTED)
            .field("plc_signing_token", &REDACTED)
            .field(
                "user_recovery_key",
                &self.user_recovery_key.as_ref().map(|_| REDACTED),
            )
            .finish()
    }
}

#[tracing::instrument(skip(req), fields(did = %req.did, origin = %req.origin, destination = %req.destination))]
pub async fn migrate_plc_api(req: MigratePlcRequest) -> Result<(), MigrationError> {
    let did = req.did.as_str();
    tracing::info!(
        "[{}] Starting PLC migration from {} to {}",
        did,
        req.origin,
        req.destination
    );
    let agent = build_agent().await?;
    tracing::debug!("[{}] Logging in to destination {}", did, req.destination);
    login_helper(
        &agent,
        req.destination.as_str(),
        req.did.as_str(),
        req.destination_token.as_str(),
    )
    .await?;
    tracing::info!("[{}] Fetching recommended PLC credentials", did);
    let recommended_did = recommended_plc(&agent).await?;
    let new_plc = build_migration_plc_input(
        recommended_did,
        &req.plc_signing_token,
        req.user_recovery_key.as_deref(),
    )?;
    tracing::debug!(
        "[{}] Logging in to origin {} to sign PLC op",
        did,
        req.origin
    );
    login_helper(
        &agent,
        req.origin.as_str(),
        req.did.as_str(),
        req.origin_token.as_str(),
    )
    .await?;
    tracing::info!("[{}] Signing PLC operation", did);
    let output = sign_plc(&agent, new_plc.clone()).await?;
    tracing::info!("[{}] PLC operation signed; submitting to destination", did);
    login_helper(
        &agent,
        req.destination.as_str(),
        req.did.as_str(),
        req.destination_token.as_str(),
    )
    .await?;
    submit_plc(&agent, output).await?;
    tracing::info!("[{}] PLC migration completed successfully", did);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bsky_sdk::api::types::Unknown;
    use std::collections::BTreeMap;

    fn sample_request(user_recovery_key: Option<String>) -> MigratePlcRequest {
        MigratePlcRequest {
            destination: "https://dst.example.com".to_string(),
            destination_token: "dst-secret".to_string(),
            origin: "https://src.example.com".to_string(),
            did: "did:plc:abc123".to_string(),
            origin_token: "src-secret".to_string(),
            plc_signing_token: "plc-signing-secret".to_string(),
            user_recovery_key,
        }
    }

    #[test]
    fn migrate_plc_request_redacts_all_secrets() {
        let req = sample_request(Some("recovery-secret".to_string()));
        let dbg = format!("{:?}", req);
        assert!(dbg.contains(REDACTED));
        for secret in [
            "dst-secret",
            "src-secret",
            "plc-signing-secret",
            "recovery-secret",
        ] {
            assert!(!dbg.contains(secret), "leaked secret: {secret}");
        }
    }

    #[test]
    fn migrate_plc_request_with_no_recovery_key_still_safe() {
        let req = sample_request(None);
        let dbg = format!("{:?}", req);
        assert!(dbg.contains(REDACTED));
        assert!(dbg.contains("None"));
    }

    #[test]
    fn migration_plc_input_preserves_atproto_kem_verification_method() {
        let kem = serde_json::from_value(serde_json::json!("did:key:kem-test"))
            .expect("test DataModel value");
        let verification_methods = Unknown::Object(BTreeMap::from([
            (
                "atproto".to_string(),
                serde_json::from_value(serde_json::json!("did:key:atproto-test"))
                    .expect("test DataModel value"),
            ),
            ("atproto_kem".to_string(), kem),
        ]));
        let recommended = RecommendedDidOutputData {
            also_known_as: Some(vec!["at://alice.test".to_string()]),
            rotation_keys: Some(vec!["did:key:old".to_string()]),
            services: None,
            verification_methods: Some(verification_methods),
        };

        let input = build_migration_plc_input(recommended, "plc-token", Some("did:key:recovery"))
            .expect("PLC input should build");
        let serialized = serde_json::to_value(input).expect("PLC input should serialize");

        assert_eq!(serialized["rotationKeys"][0], "did:key:recovery");
        assert_eq!(
            serialized["verificationMethods"]["atproto_kem"],
            "did:key:kem-test"
        );
    }
}

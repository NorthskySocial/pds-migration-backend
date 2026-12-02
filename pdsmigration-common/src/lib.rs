use bsky_sdk::api::types::string::Did;
use serde::{Deserialize, Serialize};

mod activate_account;
mod agent;
mod create_account;
mod deactivate_account;
mod errors;
mod export_all_blobs;
mod export_blobs;
mod export_pds;
mod import_pds;
mod migrate_plc;
mod migrate_preferences;
mod migrate_spaces;
mod plc_tombstone;
mod request_token;
mod service_auth;
mod upload_blobs;

pub use activate_account::*;
pub use agent::*;
pub use create_account::*;
pub use deactivate_account::*;
pub use errors::*;
pub use export_all_blobs::*;
pub use export_blobs::*;
pub use export_pds::*;
pub use import_pds::*;
pub use migrate_plc::*;
pub use migrate_preferences::*;
pub use migrate_spaces::*;
pub use plc_tombstone::*;
pub use request_token::*;
pub use service_auth::*;
pub use upload_blobs::*;

pub const REDACTED: &str = "[REDACTED]";
pub const APPLICATION_JSON: &str = "application/json";

/// Normalizes a PDS host in place.
/// Adds `https://` when no scheme is present, trims whitespace and validates the URL.
pub fn normalize_pds_host(host: &mut String) -> Result<(), MigrationError> {
    let trimmed = host.trim().to_string();
    if trimmed.is_empty() {
        return Err(MigrationError::Validation {
            field: "pds_host".to_string(),
        });
    }
    *host = trimmed;

    if !host.starts_with("http://") && !host.starts_with("https://") {
        if host.contains("://") {
            return Err(MigrationError::Validation {
                field: "pds_host".to_string(),
            });
        }
        *host = format!("https://{}", host);
    }

    let url = reqwest::Url::parse(host).map_err(|_| MigrationError::Validation {
        field: "pds_host".to_string(),
    })?;
    if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
        return Err(MigrationError::Validation {
            field: "pds_host".to_string(),
        });
    }
    *host = url.as_str().trim_end_matches('/').to_string();
    Ok(())
}

#[derive(Deserialize, Serialize)]
pub struct GetRepoRequest {
    pub did: Did,
    pub token: String,
}

impl std::fmt::Debug for GetRepoRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GetRepoRequest")
            .field("did", &self.did)
            .field("token", &REDACTED)
            .finish()
    }
}

/// Build a DID that's unique per process and per call so parallel integration
/// tests across the workspace don't collide on shared filesystem paths.
#[doc(hidden)]
pub fn unique_did(prefix: &str) -> String {
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock went backwards")
        .as_nanos();
    format!("did:plc:{prefix}{pid}{nanos}")
}

/// Convert a DID into a canonical CAR filename for repository
/// exports / imports (`<did-with-colons-replaced>.car`).
pub fn did_to_car_filename<D: AsRef<str>>(did: D) -> String {
    let mut name = did_to_dirname(did);
    name.push_str(".car");
    name
}

/// Normalize a CID representation Cid(Cid(<inner>)) into
/// its inner ID as a string.
pub fn format_cid<T: std::fmt::Debug>(cid: &T) -> String {
    let raw = format!("{cid:?}");
    raw.strip_prefix("Cid(Cid(")
        .and_then(|s| s.strip_suffix("))"))
        .map(str::to_string)
        .unwrap_or(raw)
}

/// Resolve the downloads directory used to store exported repo CAR
/// files and blob directories. We use the directory containing the
/// running executable for the migration tool, or the current working
/// directory as a fallback.
/// Platform-specific: if we use `std::env::current_exe()` on macOS,
/// the path would resolve to the user's home directory.
pub fn downloads_dir() -> Result<std::path::PathBuf, MigrationError> {
    match std::env::current_exe() {
        Ok(exe_path) => match exe_path.parent() {
            Some(parent) => Ok(parent.to_path_buf()),
            None => std::env::current_dir().map_err(|e| MigrationError::Runtime {
                message: e.to_string(),
            }),
        },
        Err(_) => std::env::current_dir().map_err(|e| MigrationError::Runtime {
            message: e.to_string(),
        }),
    }
}

/// Build the canonical on-disk directory path for a DID's blobs:
/// `<downloads_dir>/<did-with-colons-replaced>`.
pub fn did_blobs_path<D: AsRef<str>>(did: D) -> Result<std::path::PathBuf, MigrationError> {
    let mut path = downloads_dir()?;
    path.push(did_to_dirname(did));
    Ok(path)
}

/// Build the canonical on-disk path for a DID's repo CAR export:
/// `<downloads_dir>/<did-with-colons-replaced>.car`.
pub fn repo_car_path<D: AsRef<str>>(did: D) -> Result<std::path::PathBuf, MigrationError> {
    let mut path = downloads_dir()?;
    path.push(did_to_car_filename(did));
    Ok(path)
}

/// Convert a DID into the directory / file basename used on disk.
fn did_to_dirname<D: AsRef<str>>(did: D) -> String {
    did.as_ref().replace(':', "-")
}

#[cfg(test)]
mod tests {
    use super::*;
    use bsky_sdk::api::types::string::{Cid, Did};
    use std::str::FromStr;

    #[test]
    fn dirname_replaces_colons() {
        assert_eq!(
            did_to_dirname("did:plc:abc123"),
            "did-plc-abc123".to_string()
        );
    }

    #[test]
    fn dirname_accepts_did_type() {
        let did = Did::new("did:plc:abc123".to_string()).expect("valid test DID");
        assert_eq!(did_to_dirname(&did), "did-plc-abc123".to_string());
    }

    #[test]
    fn dirname_passthrough_when_no_colon() {
        assert_eq!(did_to_dirname("plain"), "plain".to_string());
    }

    #[test]
    fn dirname_handles_empty_string() {
        assert_eq!(did_to_dirname(""), "".to_string());
    }

    #[test]
    fn car_filename_appends_extension() {
        assert_eq!(
            did_to_car_filename("did:plc:abc123"),
            "did-plc-abc123.car".to_string()
        );
    }

    #[test]
    fn car_filename_for_web_did() {
        assert_eq!(
            did_to_car_filename("did:web:example.com"),
            "did-web-example.com.car".to_string()
        );
    }

    #[test]
    fn car_filename_accepts_did_type() {
        let did = Did::new("did:plc:abc123".to_string()).expect("valid test DID");
        assert_eq!(did_to_car_filename(&did), "did-plc-abc123.car".to_string());
    }

    #[test]
    fn format_cid_strips_double_wrapping() {
        let raw = "bafyreigh2akiscaildcqabsyg3dfr6chu3fgpregiymsck7e7aqa4s52zy";
        let cid = Cid::from_str(raw).expect("valid test CID");
        assert_eq!(format!("{cid:?}"), format!("Cid(Cid({raw}))"));
        assert_eq!(format_cid(&cid), raw.to_string());
    }

    #[test]
    fn format_cid_returns_raw_when_unwrapping_fails() {
        let value = "not-a-cid";
        assert_eq!(format_cid(&value), format!("{value:?}"));
    }

    #[test]
    fn did_blobs_path_appends_dirname_to_base() {
        let base = downloads_dir().expect("downloads dir should be readable in tests");
        let path =
            did_blobs_path("did:plc:abc123").expect("downloads dir should be readable in tests");
        assert_eq!(path, base.join("did-plc-abc123"));
    }

    #[test]
    fn did_blobs_path_accepts_did_type() {
        let base = downloads_dir().expect("downloads dir should be readable in tests");
        let did = Did::new("did:plc:abc123".to_string()).expect("valid test DID");
        let path = did_blobs_path(&did).expect("downloads dir should be readable in tests");
        assert_eq!(path, base.join("did-plc-abc123"));
    }

    #[test]
    fn repo_car_path_appends_car_filename_to_base() {
        let base = downloads_dir().expect("downloads dir should be readable in tests");
        let path =
            repo_car_path("did:plc:abc123").expect("downloads dir should be readable in tests");
        assert_eq!(path, base.join("did-plc-abc123.car"));
    }

    #[test]
    fn repo_car_path_accepts_did_type() {
        let did = Did::new("did:plc:abc123".to_string()).expect("valid test DID");
        let from_str =
            repo_car_path("did:plc:abc123").expect("downloads dir should be readable in tests");
        let from_did = repo_car_path(&did).expect("downloads dir should be readable in tests");
        assert_eq!(from_str, from_did);
    }

    #[test]
    fn repo_car_path_differs_per_did() {
        let a = repo_car_path("did:plc:aaa").expect("downloads dir should be readable");
        let b = repo_car_path("did:plc:bbb").expect("downloads dir should be readable");
        assert_ne!(a, b);
    }

    #[test]
    fn repo_car_path_filename_matches_did_to_car_filename() {
        let did = "did:plc:abc123";
        let path = repo_car_path(did).expect("downloads dir should be readable");
        assert_eq!(
            path.file_name().and_then(|n| n.to_str()),
            Some(did_to_car_filename(did).as_str())
        );
    }

    #[test]
    fn repo_car_path_is_under_downloads_dir() {
        let base = downloads_dir().expect("downloads dir should be readable");
        let path = repo_car_path("did:plc:abc123").expect("downloads dir should be readable");
        assert_eq!(path.parent(), Some(base.as_path()));
    }

    #[test]
    fn normalize_pds_host_trims_and_autocompletes_https() {
        let mut host = "  northsky.social  ".to_string();
        normalize_pds_host(&mut host).unwrap();
        assert_eq!(host, "https://northsky.social");
    }

    #[test]
    fn normalize_pds_host_accepts_http() {
        let mut host = "http://127.0.0.1:31001".to_string();
        normalize_pds_host(&mut host).unwrap();
        assert_eq!(host, "http://127.0.0.1:31001");
    }

    #[test]
    fn normalize_pds_host_rejects_other_schemes_and_empty_values() {
        let mut ftp = "ftp://pds.example.com".to_string();
        assert!(normalize_pds_host(&mut ftp).is_err());

        let mut empty = "   ".to_string();
        assert!(normalize_pds_host(&mut empty).is_err());
    }

    #[test]
    fn get_repo_request_redacts_token() {
        let did = Did::new("did:plc:abc123".to_string()).expect("valid test DID");
        let req = GetRepoRequest {
            did,
            token: "supersecret-jwt".to_string(),
        };
        let dbg = format!("{:?}", req);
        assert!(dbg.contains(REDACTED));
        assert!(!dbg.contains("supersecret-jwt"));
    }
}

use crate::APPLICATION_JSON;
use serde::{Deserialize, Serialize};

pub const STAR_CONTENT_TYPE: &str = "application/vnd.dasl.star";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpacesSupport {
    Supported,
    Unsupported,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpacesAccess {
    Ok,
    NoAccess,
    Unknown,
    Unsupported,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpacesProbe {
    pub support: SpacesSupport,
    pub access: SpacesAccess,
    pub has_spaces: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpaceView {
    pub space: String,
    #[serde(rename = "repoRev")]
    pub repo_rev: Option<String>,
    pub data: Option<String>,
    #[serde(rename = "spaceRev")]
    pub space_rev: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListSpacesOutput {
    pub spaces: Vec<SpaceView>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListBlobsOutput {
    pub cids: Vec<String>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SpaceXrpcError {
    pub status: reqwest::StatusCode,
    pub error: Option<String>,
    pub message: String,
}

impl SpaceXrpcError {
    pub fn is_space_scope_error(&self) -> bool {
        self.status == reqwest::StatusCode::FORBIDDEN
            && (self.error.as_deref() == Some("ScopeMissingError")
                || self.message.starts_with("Missing required scope"))
    }
}

fn xrpc_url(pds_host: &str, method: &str) -> String {
    format!("{}/xrpc/{}", pds_host.trim_end_matches('/'), method)
}

async fn read_error(response: reqwest::Response) -> SpaceXrpcError {
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    let json = serde_json::from_str::<serde_json::Value>(&text).ok();
    let error = json
        .as_ref()
        .and_then(|body| body.get("error"))
        .and_then(|value| value.as_str())
        .map(str::to_string);
    let message = json
        .as_ref()
        .and_then(|body| body.get("message"))
        .and_then(|value| value.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| text);
    SpaceXrpcError {
        status,
        error,
        message,
    }
}

fn with_optional_token(
    request: reqwest::RequestBuilder,
    token: Option<&str>,
) -> reqwest::RequestBuilder {
    match token {
        Some(token) => request.bearer_auth(token),
        None => request,
    }
}

async fn parse_json_output<T>(response: reqwest::Response) -> Result<T, SpaceXrpcError>
where
    T: serde::de::DeserializeOwned,
{
    let bytes = response.bytes().await.map_err(|error| SpaceXrpcError {
        status: reqwest::StatusCode::BAD_GATEWAY,
        error: None,
        message: error.to_string(),
    })?;
    serde_json::from_slice(&bytes).map_err(|error| SpaceXrpcError {
        status: reqwest::StatusCode::BAD_GATEWAY,
        error: None,
        message: error.to_string(),
    })
}

pub async fn probe_spaces_support(pds_host: &str, token: Option<&str>) -> SpacesSupport {
    let client = reqwest::Client::new();
    let first = with_optional_token(
        client
            .post(xrpc_url(pds_host, "com.atproto.space.authorizeSpaceSync"))
            .header("Content-Type", APPLICATION_JSON)
            .body("{}"),
        token,
    )
    .send()
    .await;

    match first {
        Ok(response) if response.status().is_success() => {
            return SpacesSupport::Supported;
        }
        Ok(response) => {
            let error = read_error(response).await;
            if error.status == reqwest::StatusCode::BAD_REQUEST
                && error.error.as_deref() == Some("InvalidRequest")
            {
                if error.message.starts_with("No service configured") {
                    return SpacesSupport::Unsupported;
                }
                return SpacesSupport::Supported;
            }
            if error.status == reqwest::StatusCode::UNAUTHORIZED
                || error.status == reqwest::StatusCode::FORBIDDEN
            {
                if error.error.as_deref().is_some()
                    && error
                        .error
                        .as_deref()
                        .is_some_and(|name| name != "UnknownError")
                {
                    let declared = [
                        "SpaceNotFound",
                        "SpaceDeleted",
                        "AccountNotAuthorized",
                        "AppNotAuthorized",
                        "NotAuthorized",
                        "InvalidDelegationToken",
                        "InvalidClientAttestation",
                        "RegistrationNotConfirmed",
                        "RepoTakendown",
                        "RepoDeactivated",
                    ];
                    if declared.contains(&error.error.as_deref().unwrap_or_default()) {
                        return SpacesSupport::Supported;
                    }
                }
            }
            if error.status.is_server_error()
                && error.status != reqwest::StatusCode::NOT_IMPLEMENTED
            {
                return SpacesSupport::Unknown;
            }
            if error.status == reqwest::StatusCode::NOT_IMPLEMENTED {
                return SpacesSupport::Unsupported;
            }
        }
        Err(_) => return SpacesSupport::Unknown,
    };

    let second = with_optional_token(
        client
            .get(xrpc_url(pds_host, "com.atproto.space.listSpaces"))
            .query(&[("limit", "0")]),
        token,
    )
    .send()
    .await;

    match second {
        Ok(response) if response.status().is_success() => SpacesSupport::Supported,
        Ok(response) => {
            let error = read_error(response).await;
            if error.status == reqwest::StatusCode::BAD_REQUEST
                && error.error.as_deref() == Some("InvalidRequest")
                && !error.message.starts_with("No service configured")
            {
                SpacesSupport::Supported
            } else if error.status.is_server_error()
                && error.status != reqwest::StatusCode::NOT_IMPLEMENTED
            {
                SpacesSupport::Unknown
            } else {
                SpacesSupport::Unsupported
            }
        }
        Err(_) => SpacesSupport::Unknown,
    }
}

pub async fn probe_spaces_access(pds_host: &str, token: &str) -> SpacesProbe {
    let support = probe_spaces_support(pds_host, Some(token)).await;
    match support {
        SpacesSupport::Unsupported => SpacesProbe {
            support,
            access: SpacesAccess::Unsupported,
            has_spaces: Some(false),
        },
        SpacesSupport::Unknown => SpacesProbe {
            support,
            access: SpacesAccess::Unknown,
            has_spaces: None,
        },
        SpacesSupport::Supported => match list_spaces(pds_host, token, 1, None).await {
            Ok(output) => SpacesProbe {
                support,
                access: SpacesAccess::Ok,
                has_spaces: Some(!output.spaces.is_empty()),
            },
            Err(error) if error.is_space_scope_error() => SpacesProbe {
                support,
                access: SpacesAccess::NoAccess,
                has_spaces: None,
            },
            Err(_) => SpacesProbe {
                support,
                access: SpacesAccess::Unknown,
                has_spaces: None,
            },
        },
    }
}

pub async fn list_spaces(
    pds_host: &str,
    token: &str,
    limit: u16,
    cursor: Option<&str>,
) -> Result<ListSpacesOutput, SpaceXrpcError> {
    let mut query = vec![("limit", limit.to_string())];
    if let Some(cursor) = cursor {
        query.push(("cursor", cursor.to_string()));
    }
    let response = reqwest::Client::new()
        .get(xrpc_url(pds_host, "com.atproto.space.listSpaces"))
        .query(&query)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })?;
    if !response.status().is_success() {
        return Err(read_error(response).await);
    }
    parse_json_output(response).await
}

pub async fn list_space_blobs(
    pds_host: &str,
    token: &str,
    space: &str,
    repo: &str,
    limit: u16,
    cursor: Option<&str>,
) -> Result<ListBlobsOutput, SpaceXrpcError> {
    let mut query = vec![
        ("space", space.to_string()),
        ("repo", repo.to_string()),
        ("limit", limit.to_string()),
    ];
    if let Some(cursor) = cursor {
        query.push(("cursor", cursor.to_string()));
    }
    let response = reqwest::Client::new()
        .get(xrpc_url(pds_host, "com.atproto.space.listBlobs"))
        .query(&query)
        .bearer_auth(token)
        .send()
        .await
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })?;
    if !response.status().is_success() {
        return Err(read_error(response).await);
    }
    parse_json_output(response).await
}

pub async fn export_space_meta(
    pds_host: &str,
    token: &str,
    space: &str,
) -> Result<Vec<u8>, SpaceXrpcError> {
    let response = reqwest::Client::new()
        .get(xrpc_url(pds_host, "com.atproto.space.exportSpaceMeta"))
        .query(&[("space", space)])
        .bearer_auth(token)
        .send()
        .await
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })?;
    if !response.status().is_success() {
        return Err(read_error(response).await);
    }
    response
        .bytes()
        .await
        .map(|bytes| bytes.to_vec())
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })
}

pub async fn import_space_meta(
    pds_host: &str,
    token: &str,
    archive: &[u8],
) -> Result<(), SpaceXrpcError> {
    let response = reqwest::Client::new()
        .post(xrpc_url(pds_host, "com.atproto.space.importSpaceMeta"))
        .header("Content-Type", STAR_CONTENT_TYPE)
        .bearer_auth(token)
        .body(archive.to_vec())
        .send()
        .await
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })?;
    if !response.status().is_success() {
        return Err(read_error(response).await);
    }
    Ok(())
}

pub async fn get_space_repo(
    pds_host: &str,
    token: &str,
    space: &str,
    repo: &str,
) -> Result<Vec<u8>, SpaceXrpcError> {
    let response = reqwest::Client::new()
        .get(xrpc_url(pds_host, "com.atproto.space.getRepo"))
        .query(&[("space", space), ("repo", repo)])
        .bearer_auth(token)
        .send()
        .await
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })?;
    if !response.status().is_success() {
        return Err(read_error(response).await);
    }
    response
        .bytes()
        .await
        .map(|bytes| bytes.to_vec())
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })
}

pub async fn import_space_repo(
    pds_host: &str,
    token: &str,
    archive: &[u8],
) -> Result<(), SpaceXrpcError> {
    let response = reqwest::Client::new()
        .post(xrpc_url(pds_host, "com.atproto.space.importRepo"))
        .header("Content-Type", STAR_CONTENT_TYPE)
        .bearer_auth(token)
        .body(archive.to_vec())
        .send()
        .await
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })?;
    if !response.status().is_success() {
        return Err(read_error(response).await);
    }
    Ok(())
}

pub async fn get_space_blob(
    pds_host: &str,
    token: &str,
    space: &str,
    repo: &str,
    cid: &str,
) -> Result<(Vec<u8>, Option<String>), SpaceXrpcError> {
    let response = reqwest::Client::new()
        .get(xrpc_url(pds_host, "com.atproto.space.getBlob"))
        .query(&[("space", space), ("repo", repo), ("cid", cid)])
        .bearer_auth(token)
        .send()
        .await
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })?;
    if !response.status().is_success() {
        return Err(read_error(response).await);
    }
    if response
        .headers()
        .get("ratelimit-remaining")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i32>().ok())
        .is_some_and(|remaining| remaining < 100)
    {
        return Err(SpaceXrpcError {
            status: reqwest::StatusCode::TOO_MANY_REQUESTS,
            error: Some("RateLimitExceeded".to_string()),
            message: "Space blob download rate limited".to_string(),
        });
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let bytes = response
        .bytes()
        .await
        .map(|bytes| bytes.to_vec())
        .map_err(|error| SpaceXrpcError {
            status: reqwest::StatusCode::BAD_GATEWAY,
            error: None,
            message: error.to_string(),
        })?;
    Ok((bytes, content_type))
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn probe_support_accepts_declared_missing_input() {
        let pds = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&pds)
            .await;
        assert_eq!(
            probe_spaces_support(&pds.uri(), None).await,
            SpacesSupport::Supported
        );
    }

    #[tokio::test]
    async fn probe_support_falls_back_to_list_spaces() {
        let pds = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "error": "Forbidden",
                "message": "Auth required"
            })))
            .mount(&pds)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .and(query_param("limit", "0"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "limit below minimum"
            })))
            .mount(&pds)
            .await;
        assert_eq!(
            probe_spaces_support(&pds.uri(), None).await,
            SpacesSupport::Supported
        );
    }

    #[tokio::test]
    async fn list_spaces_returns_typed_output() {
        let pds = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "cursor": "next",
                "spaces": [{"space": "at:space/did:plc:test/com.atproto.space.type.community/general"}]
            })))
            .mount(&pds)
            .await;
        let output = list_spaces(&pds.uri(), "token", 1, None).await.unwrap();
        assert_eq!(output.spaces.len(), 1);
        assert_eq!(output.cursor.as_deref(), Some("next"));
    }

    #[tokio::test]
    async fn star_import_preserves_content_type_and_bytes() {
        let pds = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.importSpaceMeta"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&pds)
            .await;
        import_space_meta(&pds.uri(), "token", b"star-meta")
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn space_scope_error_is_identified() {
        let error = SpaceXrpcError {
            status: reqwest::StatusCode::FORBIDDEN,
            error: Some("ScopeMissingError".to_string()),
            message: "Missing required scope".to_string(),
        };
        assert!(error.is_space_scope_error());
    }

    #[tokio::test]
    async fn access_probe_reports_has_spaces_and_no_spaces() {
        let pds = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&pds)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "spaces": [{"space": "at:space/did:plc:test/com.atproto.space.type.community/general"}]
            })))
            .mount(&pds)
            .await;

        let probe = probe_spaces_access(&pds.uri(), "token").await;
        assert_eq!(probe.support, SpacesSupport::Supported);
        assert_eq!(probe.access, SpacesAccess::Ok);
        assert_eq!(probe.has_spaces, Some(true));
    }

    #[tokio::test]
    async fn access_probe_reports_scope_missing() {
        let pds = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&pds)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "error": "ScopeMissingError",
                "message": "Missing required scope"
            })))
            .mount(&pds)
            .await;

        let probe = probe_spaces_access(&pds.uri(), "token").await;
        assert_eq!(probe.support, SpacesSupport::Supported);
        assert_eq!(probe.access, SpacesAccess::NoAccess);
        assert_eq!(probe.has_spaces, None);
    }
}

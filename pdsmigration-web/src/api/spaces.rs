use crate::errors::{ApiError, ApiErrorBody};
use crate::post;
use actix_web::{web, HttpResponse};
use pdsmigration_common::{
    normalize_pds_host, probe_spaces_access, probe_spaces_support, SpacesAccess, SpacesProbe,
    SpacesSupport,
};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Deserialize, ToSchema)]
pub struct ProbeSpacesApiRequest {
    #[serde(deserialize_with = "super::deserialize_trimmed")]
    #[schema(example = "https://pds.example.com")]
    pub pds_host: String,
    #[serde(default)]
    #[serde(deserialize_with = "super::deserialize_trimmed_option")]
    #[schema(example = "eyJhbGciOiJIUzI1NiJ9.example")]
    pub token: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub struct ProbeSpacesApiResponse {
    pub support: String,
    pub access: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_spaces: Option<bool>,
}

#[utoipa::path(
    post,
    path = "/probe-spaces",
    request_body = ProbeSpacesApiRequest,
    responses(
        (status = 200, description = "Spaces support and optional source-account access", body = ProbeSpacesApiResponse),
        (status = 400, description = "Invalid PDS host", body = ApiErrorBody)
    ),
    tag = "pdsmigration-web"
)]
#[tracing::instrument(skip(req), fields(pds_host = %req.pds_host, has_token = req.token.is_some()))]
#[post("/probe-spaces")]
pub async fn probe_spaces_api(
    req: web::Json<ProbeSpacesApiRequest>,
) -> Result<HttpResponse, ApiError> {
    let req = req.into_inner();
    let mut pds_host = req.pds_host;
    normalize_pds_host(&mut pds_host).map_err(ApiError::from)?;

    let probe = match req.token.as_deref() {
        Some(token) => probe_spaces_access(&pds_host, token).await,
        None => {
            let support = probe_spaces_support(&pds_host, None).await;
            let access = match support {
                SpacesSupport::Supported => SpacesAccess::Ok,
                SpacesSupport::Unsupported => SpacesAccess::Unsupported,
                SpacesSupport::Unknown => SpacesAccess::Unknown,
            };
            SpacesProbe {
                support,
                access,
                has_spaces: None,
            }
        }
    };

    Ok(HttpResponse::Ok().json(ProbeSpacesApiResponse {
        support: match probe.support {
            SpacesSupport::Supported => "supported".to_string(),
            SpacesSupport::Unsupported => "unsupported".to_string(),
            SpacesSupport::Unknown => "unknown".to_string(),
        },
        access: match probe.access {
            SpacesAccess::Ok => "ok".to_string(),
            SpacesAccess::NoAccess => "no_access".to_string(),
            SpacesAccess::Unknown => "unknown".to_string(),
            SpacesAccess::Unsupported => "unsupported".to_string(),
        },
        has_spaces: probe.has_spaces,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::{test, App};
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    async fn call_probe(
        body: serde_json::Value,
    ) -> (actix_web::http::StatusCode, serde_json::Value) {
        let app = test::init_service(App::new().service(probe_spaces_api)).await;
        let request = test::TestRequest::post()
            .uri("/probe-spaces")
            .set_json(body)
            .to_request();
        let response = test::call_service(&app, request).await;
        let status = response.status();
        let body = test::read_body_json(response).await;
        (status, body)
    }

    #[actix_rt::test]
    async fn validates_http_and_https_hosts() {
        let mut https = "https://pds.example.com".to_string();
        assert!(normalize_pds_host(&mut https).is_ok());
        let mut bare = "pds.example.com".to_string();
        assert!(normalize_pds_host(&mut bare).is_ok());
        let mut ftp = "ftp://pds.example.com".to_string();
        assert!(normalize_pds_host(&mut ftp).is_err());
        let mut malformed = "https://".to_string();
        assert!(normalize_pds_host(&mut malformed).is_err());
    }

    #[actix_rt::test]
    async fn unauthenticated_probe_returns_destination_support() {
        let pds = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&pds)
            .await;

        let (status, body) = call_probe(json!({ "pds_host": pds.uri() })).await;
        assert_eq!(status, actix_web::http::StatusCode::OK);
        assert_eq!(body["support"], "supported");
        assert_eq!(body["access"], "ok");
        assert!(body.get("has_spaces").is_none());
    }

    #[actix_rt::test]
    async fn authenticated_probe_reports_missing_scope() {
        let pds = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&pds)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .respond_with(ResponseTemplate::new(403).set_body_json(json!({
                "error": "ScopeMissingError",
                "message": "Missing required scope"
            })))
            .mount(&pds)
            .await;

        let (status, body) =
            call_probe(json!({ "pds_host": pds.uri(), "token": "source-token" })).await;
        assert_eq!(status, actix_web::http::StatusCode::OK);
        assert_eq!(body["support"], "supported");
        assert_eq!(body["access"], "no_access");
        assert!(body.get("has_spaces").is_none());
    }

    #[actix_rt::test]
    async fn authenticated_probe_reports_has_spaces() {
        let pds = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&pds)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "spaces": [{"space": "at:space/did:plc:test/com.atproto.space.type.community/general"}]
            })))
            .mount(&pds)
            .await;

        let (status, body) =
            call_probe(json!({ "pds_host": pds.uri(), "token": "source-token" })).await;
        assert_eq!(status, actix_web::http::StatusCode::OK);
        assert_eq!(body["support"], "supported");
        assert_eq!(body["access"], "ok");
        assert_eq!(body["has_spaces"], true);
    }

    #[actix_rt::test]
    async fn invalid_host_returns_validation_error() {
        let (status, body) = call_probe(json!({ "pds_host": "ftp://pds.example.com" })).await;
        assert_eq!(status, actix_web::http::StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], "Validation");
        assert_eq!(body["message"], "pds_host");
    }
}

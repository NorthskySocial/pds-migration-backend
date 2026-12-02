use crate::background_jobs::JobManager;
use crate::errors::{ApiError, ApiErrorBody};
use crate::post;
use actix_web::{web, HttpResponse};
use pdsmigration_common::{MigrateSpacesRequest, REDACTED};
use serde::{Deserialize, Serialize};
use std::fmt;
use utoipa::ToSchema;

#[derive(Deserialize, Serialize, ToSchema)]
pub struct MigrateSpacesApiRequest {
    pub origin: String,
    pub origin_token: String,
    pub destination: String,
    pub destination_token: String,
    pub did: String,
}

impl fmt::Debug for MigrateSpacesApiRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MigrateSpacesApiRequest")
            .field("origin", &self.origin)
            .field("origin_token", &REDACTED)
            .field("destination", &self.destination)
            .field("destination_token", &REDACTED)
            .field("did", &self.did)
            .finish()
    }
}

impl From<MigrateSpacesApiRequest> for MigrateSpacesRequest {
    fn from(req: MigrateSpacesApiRequest) -> Self {
        Self {
            origin: req.origin,
            origin_token: req.origin_token,
            destination: req.destination,
            destination_token: req.destination_token,
            did: req.did,
        }
    }
}

#[utoipa::path(
    post,
    path = "/jobs/migrate-spaces",
    request_body = MigrateSpacesApiRequest,
    responses(
        (status = 202, description = "Spaces migration job queued", body = crate::api::EnqueueJobResponse),
        (status = 400, description = "Invalid request", body = ApiErrorBody)
    ),
    tag = "pdsmigration-web"
)]
#[tracing::instrument(skip(jobs, req), fields(did = %req.did))]
#[post("/jobs/migrate-spaces")]
pub async fn enqueue_migrate_spaces_job_api(
    jobs: web::Data<JobManager>,
    req: web::Json<MigrateSpacesApiRequest>,
) -> Result<HttpResponse, ApiError> {
    let req = req.into_inner();
    if req.did.is_empty()
        || req.origin.is_empty()
        || req.destination.is_empty()
        || req.origin_token.is_empty()
        || req.destination_token.is_empty()
    {
        return Err(ApiError::Validation {
            field: "did, origin, or destination".to_string(),
        });
    }
    let id = jobs.spawn_migrate_spaces(req.into()).await?;
    Ok(
        HttpResponse::Accepted().json(crate::api::EnqueueJobResponse {
            job_id: id.to_string(),
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrate_spaces_api_request_redacts_tokens() {
        let req = MigrateSpacesApiRequest {
            origin: "https://src.example.com".to_string(),
            origin_token: "origin-secret".to_string(),
            destination: "https://dst.example.com".to_string(),
            destination_token: "destination-secret".to_string(),
            did: "did:plc:abc123".to_string(),
        };
        let debug = format!("{:?}", req);
        assert!(debug.contains(REDACTED));
        assert!(!debug.contains("origin-secret"));
        assert!(!debug.contains("destination-secret"));
    }
}

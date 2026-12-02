use crate::errors::ApiError;
use crate::errors::ApiErrorBody;
use crate::migration_tracker::MigrationStatus;
use utoipa::openapi::security::{ApiKey, ApiKeyValue, SecurityScheme};
use utoipa::{Modify, OpenApi};

use crate::api::*;

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_default();
        components.security_schemes.insert(
            "x_auth_token".to_string(),
            utoipa::openapi::RefOr::T(SecurityScheme::ApiKey(ApiKey::Header(
                ApiKeyValue::with_description("X-Auth-Token", "Server authentication token"),
            ))),
        );
    }
}

#[derive(OpenApi)]
#[openapi(
    paths(
        health_check,
        check_handle_api,
        activate_account_api,
        create_account_api,
        deactivate_account_api,
        export_pds_api,
        import_pds_api,
        request_token_api,
        migrate_preferences_api,
        migrate_plc_api,
        get_latest_plc_operation_api,
        submit_plc_tombstone_api,
        sign_and_submit_plc_tombstone_api,
        get_migrations_api,
        get_service_auth_api,
        probe_spaces_api,
        enqueue_migrate_spaces_job_api,
        enqueue_export_blobs_job_api,
        enqueue_export_repo_job_api,
        enqueue_upload_blobs_job_api,
        get_job_api,
    ),
    components(
        schemas(
            ActivateAccountApiRequest,
            CreateAccountApiRequest,
            CheckHandleApiRequest,
            CheckHandleApiResponse,
            DeactivateAccountApiRequest,
            ExportPDSApiRequest,
            ImportPDSApiRequest,
            RequestTokenApiRequest,
            ExportBlobsApiRequest,
            UploadBlobsApiRequest,
            MigratePreferencesApiRequest,
            MigratePlcApiRequest,
            PlcLatestOperationResponse,
            SubmitPlcTombstoneApiRequest,
            SignAndSubmitPlcTombstoneApiRequest,
            MigrationStatus,
            ServiceAuthApiRequest,
            ServiceAuthResponse,
            ProbeSpacesApiRequest,
            ProbeSpacesApiResponse,
            MigrateSpacesApiRequest,
            // Jobs
            crate::background_jobs::JobKind,
            crate::background_jobs::JobStatus,
            crate::background_jobs::JobProgress,
            crate::background_jobs::JobRecord,
            crate::api::EnqueueJobResponse,
            ApiError,
            ApiErrorBody
        ),
    ),
    modifiers(&SecurityAddon),
    security(("x_auth_token" = [])),
    tags(
        (name = "pdsmigration-web", description = "PDS Migration Web API")
    )
)]
pub struct ApiDoc;

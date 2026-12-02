mod api;
mod background_jobs;
mod config;
mod errors;
mod metrics;
mod middleware;
mod migration_tracker;
mod openapi;
mod storage_gc;

use crate::api::{
    activate_account_api, check_handle_api, create_account_api, deactivate_account_api,
    enqueue_export_blobs_job_api, enqueue_export_repo_job_api, enqueue_migrate_spaces_job_api,
    enqueue_upload_blobs_job_api, export_pds_api, get_job_api, get_latest_plc_operation_api,
    get_migrations_api, get_service_auth_api, health_check, import_pds_api, migrate_plc_api,
    migrate_preferences_api, probe_spaces_api, request_token_api,
    sign_and_submit_plc_tombstone_api, submit_plc_tombstone_api,
};
use crate::background_jobs::JobManager;
use crate::config::AppConfig;
use crate::middleware::rate_limit::RateLimiter;
use crate::openapi::ApiDoc;
use actix_web::dev::Server;
use actix_web::web::Json;
use actix_web::ResponseError;
use actix_web::{post, web, App, HttpResponse, HttpServer};
use actix_web_prom::PrometheusMetricsBuilder;
use dotenvy::dotenv;
use std::io;
use std::time::Duration;
use tracing_actix_web::TracingLogger;
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

/*
 * Initialize the HTTP server
 *
 * @param app_config: The application configuration
 * @param job_manager: The job manager instance
 * @return: The initialized HTTP server
 * @throws: io::Error if the server fails to start
 */
fn init_http_server(app_config: AppConfig, job_manager: JobManager) -> io::Result<Server> {
    let server_port = app_config.port;
    let worker_count = app_config.workers;
    let prometheus = PrometheusMetricsBuilder::new("pdsmigration")
        .endpoint("/metrics")
        .registry(job_manager.metrics_registry())
        .build()
        .expect("Failed to build prometheus metrics");
    let server = HttpServer::new(move || {
        App::new()
            .wrap(prometheus.clone())
            .wrap(TracingLogger::default())
            .wrap(RateLimiter::new(
                app_config.rate_limit_max_requests,
                Duration::from_secs(app_config.rate_limit_window_secs),
            ))
            .wrap(middleware::auth_token::AuthToken::new())
            .app_data(web::Data::new(app_config.clone()))
            .app_data(web::Data::new(job_manager.clone()))
            .app_data(web::JsonConfig::default().error_handler(|err, _req| {
                let api_err = errors::ApiError::Validation {
                    field: "body".to_string(),
                };
                let resp = api_err.error_response();
                actix_web::error::InternalError::from_response(err, resp).into()
            }))
            .service(request_token_api)
            .service(create_account_api)
            .service(check_handle_api)
            .service(export_pds_api)
            .service(import_pds_api)
            .service(enqueue_export_blobs_job_api)
            .service(enqueue_export_repo_job_api)
            .service(enqueue_upload_blobs_job_api)
            .service(enqueue_migrate_spaces_job_api)
            .service(get_job_api)
            .service(activate_account_api)
            .service(deactivate_account_api)
            .service(migrate_preferences_api)
            .service(migrate_plc_api)
            .service(get_latest_plc_operation_api)
            .service(submit_plc_tombstone_api)
            .service(sign_and_submit_plc_tombstone_api)
            .service(get_migrations_api)
            .service(get_service_auth_api)
            .service(probe_spaces_api)
            .service(health_check)
            .service(
                SwaggerUi::new("/swagger-ui/{_:.*}")
                    .url("/api-docs/openapi.json", ApiDoc::openapi()),
            )
    })
    .bind(format!("0.0.0.0:{server_port}"))?
    .workers(worker_count)
    .run();

    Ok(server)
}

#[actix_rt::main]
async fn main() -> io::Result<()> {
    dotenv().ok();

    // Initialize tracing subscriber with better formatting
    let subscriber = tracing_subscriber::fmt()
        .with_target(true)
        .with_thread_ids(true)
        .with_level(true)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                tracing_subscriber::EnvFilter::new("info,pdsmigration_web=debug")
            }),
        )
        .finish();

    tracing::subscriber::set_global_default(subscriber)
        .map_err(|e| io::Error::other(format!("Failed to set tracing subscriber: {}", e)))?;

    // Load App Config
    let app_config = AppConfig::from_env();

    let job_manager = JobManager::new(Duration::from_secs(app_config.job_retention_secs))
        .with_migration_tracker(app_config.migration_tracker.clone());

    // Periodically delete local migration artifacts left behind by finished jobs
    tokio::spawn(storage_gc::run_periodic_gc(
        job_manager.clone(),
        Duration::from_secs(app_config.artifact_retention_secs),
        Duration::from_secs(app_config.artifact_gc_interval_secs),
    ));

    tokio::spawn(migration_tracker::run_periodic_cleanup(
        app_config.migration_tracker.clone(),
        Duration::from_secs(app_config.artifact_gc_interval_secs),
    ));

    // Start Http Server
    let server = init_http_server(app_config.clone(), job_manager)?;
    tracing::info!("Server started successfully on 0.0.0.0:{}", app_config.port);

    server.await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AppConfig;
    use crate::migration_tracker::MigrationTracker;

    #[test]
    fn test_init_http_server_success() {
        let app_config = AppConfig {
            port: 0,
            workers: 2,
            concurrent_tasks_per_job: 3,
            upload_max_attempts: 4,
            rate_limit_window_secs: 60,
            rate_limit_max_requests: 60,
            job_retention_secs: 3600,
            artifact_retention_secs: 86400,
            artifact_gc_interval_secs: 3600,
            auth_token: None,
            migration_tracker: MigrationTracker::default(),
        };

        let result = init_http_server(app_config, JobManager::default());
        assert!(result.is_ok(), "Expected successful server initialization");
    }

    // Integration test for server routes (without actually starting the server)
    #[actix_rt::test]
    async fn test_server_routes_configuration() {
        let app_config = AppConfig {
            port: 8080,
            workers: 1,
            concurrent_tasks_per_job: 3,
            upload_max_attempts: 4,
            rate_limit_window_secs: 60,
            rate_limit_max_requests: 60,
            job_retention_secs: 3600,
            artifact_retention_secs: 86400,
            artifact_gc_interval_secs: 3600,
            auth_token: None,
            migration_tracker: MigrationTracker::default(),
        };

        // Test that we can create an app with all routes
        let app = actix_web::test::init_service(
            App::new()
                .app_data(web::Data::new(app_config.clone()))
                .service(request_token_api)
                .service(create_account_api)
                .service(check_handle_api)
                .service(export_pds_api)
                .service(import_pds_api)
                .service(activate_account_api)
                .service(deactivate_account_api)
                .service(migrate_preferences_api)
                .service(migrate_plc_api)
                .service(get_migrations_api)
                .service(get_service_auth_api)
                .service(health_check),
        )
        .await;

        // Test health endpoint
        let req = actix_web::test::TestRequest::get()
            .uri("/health")
            .to_request();

        let resp = actix_web::test::call_service(&app, req).await;
        assert_eq!(resp.status(), actix_web::http::StatusCode::OK);
    }
}

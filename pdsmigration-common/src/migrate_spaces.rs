use crate::agent::{
    export_space_meta, get_space_blob, get_space_repo, import_space_meta, import_space_repo,
    list_space_blobs, list_spaces, login_helper, probe_spaces_access, probe_spaces_support,
    upload_blob, SpaceXrpcError, SpacesAccess, SpacesSupport,
};
use crate::{build_agent, MigrationError, REDACTED};
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Deserialize, Serialize, Clone)]
pub struct MigrateSpacesRequest {
    pub origin: String,
    pub origin_token: String,
    pub destination: String,
    pub destination_token: String,
    pub did: String,
}

impl fmt::Debug for MigrateSpacesRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MigrateSpacesRequest")
            .field("origin", &self.origin)
            .field("origin_token", &REDACTED)
            .field("destination", &self.destination)
            .field("destination_token", &REDACTED)
            .field("did", &self.did)
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpacesMigrationKind {
    Done,
    Skipped,
    NoAccess,
    Unavailable,
    RateLimited,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpaceLeftBehind {
    pub space: String,
    pub authority: bool,
    pub message: String,
    #[serde(default)]
    pub failed_cids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrateSpacesOutcome {
    pub kind: SpacesMigrationKind,
    #[serde(default)]
    pub moved: Vec<String>,
    #[serde(default)]
    pub left_behind: Vec<SpaceLeftBehind>,
    #[serde(default)]
    pub uploaded_cids: Vec<String>,
    #[serde(default)]
    pub failed_cids: Vec<String>,
    pub rate_limited: bool,
}

impl MigrateSpacesOutcome {
    fn empty(kind: SpacesMigrationKind) -> Self {
        Self {
            kind,
            moved: Vec::new(),
            left_behind: Vec::new(),
            uploaded_cids: Vec::new(),
            failed_cids: Vec::new(),
            rate_limited: kind == SpacesMigrationKind::RateLimited,
        }
    }
}

#[derive(Debug, Clone)]
struct ParsedSpaceRef {
    authority: String,
}

fn parse_space_ref(space: &str) -> Option<ParsedSpaceRef> {
    let parts: Vec<&str> = if let Some(rest) = space.strip_prefix("at:space/") {
        rest.split('/').collect()
    } else if let Some(rest) = space.strip_prefix("at://") {
        let parts: Vec<&str> = rest.split('/').collect();
        if parts.len() == 4 && parts[1] == "space" {
            vec![parts[0], parts[2], parts[3]]
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    if parts.len() != 3 || parts[0].is_empty() || parts[1].is_empty() || parts[2].is_empty() {
        return None;
    }
    Some(ParsedSpaceRef {
        authority: parts[0].to_string(),
    })
}

fn is_own_space(space: &str, did: &str) -> bool {
    parse_space_ref(space)
        .map(|parsed| parsed.authority == did)
        .unwrap_or(false)
}

fn describe_space_error(error: &SpaceXrpcError) -> String {
    match error.error.as_deref() {
        Some("SpaceNotFound") => "The Space could not be found".to_string(),
        Some("RepoNotFound") => "Your records for this Space could not be found".to_string(),
        Some("InvalidRepoFile") => "The Space archive was invalid".to_string(),
        Some("UnsupportedPolicy") => {
            "The destination does not support this Space policy".to_string()
        }
        Some("RepoMismatch") => "The Space archive did not belong to this account".to_string(),
        _ if error.status == reqwest::StatusCode::TOO_MANY_REQUESTS => {
            "The destination rate limited blob uploads".to_string()
        }
        _ => "The Space could not be moved".to_string(),
    }
}

async fn list_all_spaces(
    origin: &str,
    token: &str,
) -> Result<Vec<crate::agent::SpaceView>, SpaceXrpcError> {
    let mut all = Vec::new();
    let mut cursor = None;
    loop {
        let page = list_spaces(origin, token, 100, cursor.as_deref()).await?;
        all.extend(page.spaces);
        match page.cursor {
            Some(next) if !next.is_empty() => cursor = Some(next),
            _ => break,
        }
    }
    Ok(all)
}

pub async fn migrate_spaces(
    req: MigrateSpacesRequest,
) -> Result<MigrateSpacesOutcome, MigrationError> {
    let mut req = req;
    crate::normalize_pds_host(&mut req.origin)?;
    crate::normalize_pds_host(&mut req.destination)?;

    let destination_support = probe_spaces_support(
        req.destination.as_str(),
        Some(req.destination_token.as_str()),
    )
    .await;
    let source = probe_spaces_access(req.origin.as_str(), req.origin_token.as_str()).await;

    match source.access {
        SpacesAccess::NoAccess => {
            return Ok(MigrateSpacesOutcome::empty(SpacesMigrationKind::NoAccess))
        }
        SpacesAccess::Unsupported => {
            return Ok(MigrateSpacesOutcome::empty(
                SpacesMigrationKind::Unavailable,
            ))
        }
        SpacesAccess::Unknown => {
            return Ok(MigrateSpacesOutcome::empty(
                SpacesMigrationKind::Unavailable,
            ))
        }
        SpacesAccess::Ok => {}
    }

    match destination_support {
        SpacesSupport::Unsupported => {
            return Ok(MigrateSpacesOutcome::empty(SpacesMigrationKind::Skipped))
        }
        SpacesSupport::Unknown => {
            return Ok(MigrateSpacesOutcome::empty(
                SpacesMigrationKind::Unavailable,
            ))
        }
        SpacesSupport::Supported => {}
    }

    let views = match list_all_spaces(req.origin.as_str(), req.origin_token.as_str()).await {
        Ok(views) => views,
        Err(error) if error.is_space_scope_error() => {
            return Ok(MigrateSpacesOutcome::empty(SpacesMigrationKind::NoAccess))
        }
        Err(_) => {
            return Ok(MigrateSpacesOutcome::empty(
                SpacesMigrationKind::Unavailable,
            ))
        }
    };

    if views.is_empty() {
        return Ok(MigrateSpacesOutcome::empty(SpacesMigrationKind::Done));
    }

    let mut outcome = MigrateSpacesOutcome::empty(SpacesMigrationKind::Done);
    let mut work = Vec::new();
    for view in views {
        let own = is_own_space(&view.space, req.did.as_str());
        work.push((view, own));
    }
    work.sort_by_key(|(_, own)| !*own);

    let mut meta_moved = Vec::new();
    for (view, _own) in work.iter().filter(|(_, own)| *own) {
        match export_space_meta(req.origin.as_str(), req.origin_token.as_str(), &view.space).await {
            Ok(archive) => {
                if let Err(error) = import_space_meta(
                    req.destination.as_str(),
                    req.destination_token.as_str(),
                    &archive,
                )
                .await
                {
                    return Err(MigrationError::Runtime {
                        message: format!(
                            "Could not move one of the Spaces you host: {}",
                            describe_space_error(&error)
                        ),
                    });
                }
                meta_moved.push(view.space.clone());
            }
            Err(error) => {
                return Err(MigrationError::Runtime {
                    message: format!(
                        "Could not move one of the Spaces you host: {}",
                        describe_space_error(&error)
                    ),
                });
            }
        }
    }

    let mut repos_moved = Vec::new();
    for (view, own) in &work {
        if view.repo_rev.is_none() {
            continue;
        }
        match get_space_repo(
            req.origin.as_str(),
            req.origin_token.as_str(),
            &view.space,
            &req.did,
        )
        .await
        {
            Ok(archive) => {
                match import_space_repo(
                    req.destination.as_str(),
                    req.destination_token.as_str(),
                    &archive,
                )
                .await
                {
                    Ok(()) => repos_moved.push(view.space.clone()),
                    Err(error) if *own => {
                        return Err(MigrationError::Runtime {
                            message: format!(
                                "Could not move your records in one of the Spaces you host: {}",
                                describe_space_error(&error)
                            ),
                        });
                    }
                    Err(error) => outcome.left_behind.push(SpaceLeftBehind {
                        space: view.space.clone(),
                        authority: false,
                        message: describe_space_error(&error),
                        failed_cids: Vec::new(),
                    }),
                }
            }
            Err(error) if *own => {
                return Err(MigrationError::Runtime {
                    message: format!(
                        "Could not move your records in one of the Spaces you host: {}",
                        describe_space_error(&error)
                    ),
                });
            }
            Err(error) => outcome.left_behind.push(SpaceLeftBehind {
                space: view.space.clone(),
                authority: false,
                message: describe_space_error(&error),
                failed_cids: Vec::new(),
            }),
        }
    }

    for (view, own) in &work {
        if *own && view.repo_rev.is_none() && meta_moved.iter().any(|space| space == &view.space) {
            outcome.moved.push(view.space.clone());
        }
    }

    let destination_agent = if repos_moved.is_empty() {
        None
    } else {
        let agent = build_agent().await?;
        login_helper(
            &agent,
            req.destination.as_str(),
            req.did.as_str(),
            req.destination_token.as_str(),
        )
        .await?;
        Some(agent)
    };

    for (view, own) in &work {
        if !repos_moved.iter().any(|space| space == &view.space) {
            continue;
        }
        let mut cursor = None;
        let mut space_failed_cids = Vec::new();
        loop {
            let page = match list_space_blobs(
                req.origin.as_str(),
                req.origin_token.as_str(),
                &view.space,
                &req.did,
                100,
                cursor.as_deref(),
            )
            .await
            {
                Ok(page) => page,
                Err(error) => {
                    let message = describe_space_error(&error);
                    outcome.left_behind.push(SpaceLeftBehind {
                        space: view.space.clone(),
                        authority: *own,
                        message,
                        failed_cids: Vec::new(),
                    });
                    break;
                }
            };
            for cid in page.cids {
                let bytes = match get_space_blob(
                    req.origin.as_str(),
                    req.origin_token.as_str(),
                    &view.space,
                    &req.did,
                    &cid,
                )
                .await
                {
                    Ok((bytes, _)) => bytes,
                    Err(error) if error.status == reqwest::StatusCode::TOO_MANY_REQUESTS => {
                        outcome.kind = SpacesMigrationKind::RateLimited;
                        outcome.rate_limited = true;
                        return Ok(outcome);
                    }
                    Err(_error) => {
                        outcome.failed_cids.push(cid.clone());
                        space_failed_cids.push(cid);
                        continue;
                    }
                };

                let destination_agent = destination_agent
                    .as_ref()
                    .expect("destination agent exists when Space repos moved");
                match upload_blob(destination_agent, bytes, &cid).await {
                    Ok(()) => outcome.uploaded_cids.push(cid),
                    Err(MigrationError::RateLimitReached) => {
                        outcome.kind = SpacesMigrationKind::RateLimited;
                        outcome.rate_limited = true;
                        return Ok(outcome);
                    }
                    Err(_error) => {
                        outcome.failed_cids.push(cid.clone());
                        space_failed_cids.push(cid);
                    }
                }
            }
            match page.cursor {
                Some(next) if !next.is_empty() => cursor = Some(next),
                _ => break,
            }
        }
        if !space_failed_cids.is_empty() {
            outcome.left_behind.push(SpaceLeftBehind {
                space: view.space.clone(),
                authority: *own,
                message: format!(
                    "{} blob{} could not be moved",
                    space_failed_cids.len(),
                    if space_failed_cids.len() == 1 {
                        ""
                    } else {
                        "s"
                    }
                ),
                failed_cids: space_failed_cids,
            });
        } else {
            outcome.moved.push(view.space.clone());
        }
    }

    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn own_ref() -> String {
        "at:space/did:plc:test/com.atproto.space.type.community/general".to_string()
    }

    #[test]
    fn parses_canonical_and_legacy_space_refs() {
        assert!(is_own_space(&own_ref(), "did:plc:test"));
        assert!(is_own_space(
            "at://did:plc:test/space/com.atproto.space.type.community/general",
            "did:plc:test"
        ));
        assert!(!is_own_space(&own_ref(), "did:plc:other"));
    }

    #[tokio::test]
    async fn returns_no_access_when_source_scope_is_missing() {
        let origin = MockServer::start().await;
        let destination = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&destination)
            .await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&origin)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "error": "ScopeMissingError",
                "message": "Missing required scope"
            })))
            .mount(&origin)
            .await;

        let outcome = migrate_spaces(MigrateSpacesRequest {
            origin: origin.uri(),
            origin_token: "origin-token".to_string(),
            destination: destination.uri(),
            destination_token: "destination-token".to_string(),
            did: "did:plc:test".to_string(),
        })
        .await
        .unwrap();
        assert_eq!(outcome.kind, SpacesMigrationKind::NoAccess);
    }

    #[tokio::test]
    async fn skips_when_destination_does_not_support_spaces() {
        let origin = MockServer::start().await;
        let destination = MockServer::start().await;

        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&origin)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "spaces": []
            })))
            .mount(&origin)
            .await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "No service configured"
            })))
            .mount(&destination)
            .await;

        let outcome = migrate_spaces(MigrateSpacesRequest {
            origin: origin.uri(),
            origin_token: "origin-token".to_string(),
            destination: destination.uri(),
            destination_token: "destination-token".to_string(),
            did: "did:plc:test".to_string(),
        })
        .await
        .unwrap();
        assert_eq!(outcome.kind, SpacesMigrationKind::Skipped);
    }

    #[tokio::test]
    async fn migrates_own_space_meta_repo_and_blob() {
        let origin = MockServer::start().await;
        let destination = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.server.getSession"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "did": "did:plc:test",
                "handle": "test.example",
                "active": true
            })))
            .mount(&destination)
            .await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&origin)
            .await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.authorizeSpaceSync"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "InvalidRequest",
                "message": "Missing required field: space"
            })))
            .mount(&destination)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .and(query_param("limit", "1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "spaces": [{"space": own_ref(), "repoRev": "3test"}]
            })))
            .mount(&origin)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listSpaces"))
            .and(query_param("limit", "100"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "spaces": [{"space": own_ref(), "repoRev": "3test"}]
            })))
            .mount(&origin)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.exportSpaceMeta"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"star-meta"))
            .mount(&origin)
            .await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.importSpaceMeta"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&destination)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.getRepo"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"star-repo"))
            .mount(&origin)
            .await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.space.importRepo"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&destination)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.listBlobs"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "cids": ["bafycid"]
            })))
            .mount(&origin)
            .await;
        Mock::given(method("GET"))
            .and(path("/xrpc/com.atproto.space.getBlob"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"blob"))
            .mount(&origin)
            .await;
        Mock::given(method("POST"))
            .and(path("/xrpc/com.atproto.repo.uploadBlob"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"blob": {}})))
            .mount(&destination)
            .await;

        let outcome = migrate_spaces(MigrateSpacesRequest {
            origin: origin.uri(),
            origin_token: "origin-token".to_string(),
            destination: destination.uri(),
            destination_token: "destination-token".to_string(),
            did: "did:plc:test".to_string(),
        })
        .await
        .unwrap();

        assert_eq!(outcome.kind, SpacesMigrationKind::Done);
        assert_eq!(outcome.moved, vec![own_ref()]);
        assert_eq!(outcome.uploaded_cids, vec!["bafycid"]);
        assert!(outcome.left_behind.is_empty());
    }
}

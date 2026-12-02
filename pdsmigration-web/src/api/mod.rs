mod activate_account;
mod check_handle;
mod create_account;
mod deactivate_account;
mod export_blobs;
mod export_repo;
mod health;
mod import_repo;
mod jobs;
mod migrate_plc;
mod migrate_preferences;
mod migrate_spaces_job;
mod migrations;
mod plc_tombstone;
mod request_token;
mod service_auth;
mod spaces;
mod upload_blobs;

use serde::{Deserialize, Deserializer};

fn deserialize_trimmed<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    String::deserialize(deserializer).map(|value| value.trim().to_string())
}

fn deserialize_trimmed_option<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(|value| {
        value
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    })
}

pub use activate_account::*;
pub use check_handle::*;
pub use create_account::*;
pub use deactivate_account::*;
pub use export_blobs::*;
pub use export_repo::*;
pub use health::*;
pub use import_repo::*;
pub use jobs::*;
pub use migrate_plc::*;
pub use migrate_preferences::*;
pub use migrate_spaces_job::*;
pub use migrations::*;
pub use plc_tombstone::*;
pub use request_token::*;
pub use service_auth::*;
pub use spaces::*;
pub use upload_blobs::*;

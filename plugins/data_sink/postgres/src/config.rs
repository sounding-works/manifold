use serde_derive::{Deserialize, Serialize};
use mfd_runtime_sdk::ManifoldConfig;

/// Runtime / pipeline config for the Postgres data sink.
#[derive(Debug, Deserialize, ManifoldConfig, Serialize, Clone)]
pub struct DataSinkPostgresPluginConfig {
    #[serde(default = "default_postgres_host")]
    pub host: String,
    pub port: Option<u16>,
    pub user: String,
    #[serde(default)]
    #[mfd(secret)]
    pub password: Option<String>,
    pub database: String,
    #[serde(default = "default_postgres_schema")]
    pub schema: String,
    pub sslmode: Option<String>,
}

fn default_postgres_host() -> String {
    "localhost".to_string()
}

fn default_postgres_schema() -> String {
    "public".to_string()
}

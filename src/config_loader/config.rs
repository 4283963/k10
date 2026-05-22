use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub clusters: Vec<Cluster>,
    pub git: GitRepo,
    pub remediation: Option<Remediation>,
    pub logging: Option<Logging>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cluster {
    pub name: String,
    pub provider: String,
    pub region: Option<String>,
    pub kubeconfig: Option<KubeConfig>,
    pub credentials: Option<Credentials>,
    pub namespaces: Option<Vec<String>>,
    pub resources: Option<Vec<String>>,
    pub excluded_resources: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KubeConfig {
    pub path: Option<PathBuf>,
    pub context: Option<String>,
    pub cluster: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Credentials {
    pub env_vars: Option<std::collections::HashMap<String, String>>,
    pub file_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitRepo {
    pub url: String,
    pub branch: String,
    pub path: PathBuf,
    pub local_path: Option<PathBuf>,
    pub credentials: Option<GitCredentials>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitCredentials {
    pub username: Option<String>,
    pub password: Option<String>,
    pub token: Option<String>,
    pub ssh_key: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Remediation {
    pub auto_apply: bool,
    pub strategy: String,
    pub dry_run: bool,
    #[serde(default = "default_true")]
    pub create_snapshot: bool,
    pub notify: Option<Notification>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Notification {
    pub slack_webhook: Option<String>,
    pub emails: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Logging {
    pub level: String,
    pub file: Option<PathBuf>,
}

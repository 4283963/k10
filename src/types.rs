use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum CloudProvider {
    #[serde(rename = "aws")]
    Aws,
    #[serde(rename = "gcp")]
    Gcp,
    #[serde(rename = "azure")]
    Azure,
    #[serde(rename = "on-prem")]
    OnPrem,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub name: String,
    pub provider: CloudProvider,
    pub region: String,
    pub kubeconfig_path: Option<String>,
    pub credentials: Option<Credentials>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Credentials {
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub token: Option<String>,
    pub service_account: Option<String>,
    pub env_vars: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitConfig {
    pub repo_url: String,
    pub branch: String,
    pub path: String,
    pub credentials: Option<GitCredentials>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitCredentials {
    pub username: Option<String>,
    pub token: Option<String>,
    pub ssh_key_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub clusters: Vec<ClusterConfig>,
    pub git: GitConfig,
    pub remediation: Option<RemediationConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemediationConfig {
    pub auto_apply: bool,
    pub notify: Option<NotifyConfig>,
    pub strategies: Vec<RemediationStrategy>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotifyConfig {
    pub slack_webhook: Option<String>,
    pub email: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RemediationStrategy {
    #[serde(rename = "replace")]
    Replace,
    #[serde(rename = "merge")]
    Merge,
    #[serde(rename = "annotate")]
    Annotate,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum ResourceType {
    #[serde(rename = "ConfigMap")]
    ConfigMap,
    #[serde(rename = "Secret")]
    Secret,
    #[serde(rename = "Deployment")]
    Deployment,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct K8sResource {
    pub kind: ResourceType,
    pub name: String,
    pub namespace: String,
    pub content: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriftDifference {
    pub field: String,
    pub expected: serde_json::Value,
    pub actual: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriftResult {
    pub cluster: String,
    pub resource: K8sResource,
    pub has_drift: bool,
    pub differences: Vec<DriftDifference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckReport {
    pub cluster: String,
    pub total_resources: usize,
    pub drifted_resources: usize,
    pub results: Vec<DriftResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemediationResult {
    pub cluster: String,
    pub resource: K8sResource,
    pub success: bool,
    pub message: String,
}

#[derive(Debug, thiserror::Error)]
pub enum KubeDriftError {
    #[error("Configuration error: {0}")]
    ConfigError(String),

    #[error("Kubernetes API error: {0}")]
    KubeApiError(String),

    #[error("Cloud provider error: {0}")]
    CloudProviderError(String),

    #[error("Git error: {0}")]
    GitError(String),

    #[error("Diff error: {0}")]
    DiffError(String),

    #[error("Remediation error: {0}")]
    RemediationError(String),

    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    SerializationError(#[from] serde_yaml::Error),

    #[error("JSON error: {0}")]
    JsonError(#[from] serde_json::Error),
}

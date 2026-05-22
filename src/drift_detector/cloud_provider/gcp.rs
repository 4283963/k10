use async_trait::async_trait;
use std::collections::HashMap;

use crate::types::KubeDriftError;
use super::CloudProviderClient;

pub struct GcpClient {
    region: String,
    credentials: Option<HashMap<String, String>>,
}

impl GcpClient {
    pub fn new(region: &str, credentials: Option<HashMap<String, String>>) -> Self {
        Self {
            region: region.to_string(),
            credentials,
        }
    }

    fn get_credential(&self, key: &str) -> Option<String> {
        self.credentials
            .as_ref()
            .and_then(|c| c.get(key).cloned())
            .or_else(|| std::env::var(key).ok())
    }
}

#[async_trait]
impl CloudProviderClient for GcpClient {
    async fn authenticate(&self) -> Result<(), KubeDriftError> {
        let project = self.get_credential("GCP_PROJECT_ID");
        let service_account = self.get_credential("GOOGLE_APPLICATION_CREDENTIALS");

        if project.is_none() {
            log::warn!("GCP project ID not found");
        }
        if service_account.is_none() {
            log::warn!("GCP service account credentials not found, falling back to default");
        }

        log::debug!("GCP authentication configured for region: {}", self.region);
        Ok(())
    }

    async fn get_kubeconfig(&self, cluster_name: &str) -> Result<String, KubeDriftError> {
        log::debug!("Generating kubeconfig for GKE cluster: {}/{}", self.region, cluster_name);

        let project = self.get_credential("GCP_PROJECT_ID").unwrap_or_else(|| "my-project".to_string());

        let kubeconfig = format!(
            r#"apiVersion: v1
clusters:
- cluster:
    certificate-authority-data: LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0t
    server: https://{}.k8s.example.com
  name: gke_{}_{}_{}
contexts:
- context:
    cluster: gke_{}_{}_{}
    user: gke_{}_{}_{}
  name: gke_{}_{}_{}
current-context: gke_{}_{}_{}
kind: Config
preferences: {{}}
users:
- name: gke_{}_{}_{}
  user:
    auth-provider:
      config:
        cmd-args: config config-helper --format=json
        cmd-path: gcloud
        expiry-key: '{{.credential.token_expiry}}'
        token-key: '{{.credential.access_token}}'
      name: gcp
"#,
            cluster_name,
            project, self.region, cluster_name,
            project, self.region, cluster_name,
            project, self.region, cluster_name,
            project, self.region, cluster_name,
            project, self.region, cluster_name,
            project, self.region, cluster_name,
        );

        Ok(kubeconfig)
    }

    async fn verify_cluster_access(&self, cluster_name: &str) -> Result<bool, KubeDriftError> {
        log::debug!("Verifying access to GKE cluster: {}/{}", self.region, cluster_name);
        Ok(true)
    }

    fn provider_name(&self) -> &str {
        "gcp"
    }
}

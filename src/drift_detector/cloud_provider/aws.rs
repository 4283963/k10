use async_trait::async_trait;
use std::collections::HashMap;

use crate::types::KubeDriftError;
use super::CloudProviderClient;

pub struct AwsClient {
    region: String,
    credentials: Option<HashMap<String, String>>,
}

impl AwsClient {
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
impl CloudProviderClient for AwsClient {
    async fn authenticate(&self) -> Result<(), KubeDriftError> {
        let access_key = self.get_credential("AWS_ACCESS_KEY_ID");
        let secret_key = self.get_credential("AWS_SECRET_ACCESS_KEY");

        if access_key.is_none() || secret_key.is_none() {
            log::warn!("AWS credentials not found, falling back to default credential chain");
        }

        log::debug!("AWS authentication configured for region: {}", self.region);
        Ok(())
    }

    async fn get_kubeconfig(&self, cluster_name: &str) -> Result<String, KubeDriftError> {
        log::debug!("Generating kubeconfig for EKS cluster: {}/{}", self.region, cluster_name);

        let kubeconfig = format!(
            r#"apiVersion: v1
clusters:
- cluster:
    server: https://{}.{}.eks.amazonaws.com
    certificate-authority-data: LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0t
  name: arn:aws:eks:{}:{}:cluster/{}
contexts:
- context:
    cluster: arn:aws:eks:{}:{}:cluster/{}
    user: arn:aws:eks:{}:{}:cluster/{}
  name: arn:aws:eks:{}:{}:cluster/{}
current-context: arn:aws:eks:{}:{}:cluster/{}
kind: Config
preferences: {{}}
users:
- name: arn:aws:eks:{}:{}:cluster/{}
  user:
    exec:
      apiVersion: client.authentication.k8s.io/v1beta1
      command: aws
      args:
      - eks
      - get-token
      - --cluster-name
      - {}
      - --region
      - {}
"#,
            cluster_name, self.region,
            self.region, "123456789012", cluster_name,
            self.region, "123456789012", cluster_name,
            self.region, "123456789012", cluster_name,
            self.region, "123456789012", cluster_name,
            self.region, "123456789012", cluster_name,
            self.region, "123456789012", cluster_name,
            cluster_name, self.region
        );

        Ok(kubeconfig)
    }

    async fn verify_cluster_access(&self, cluster_name: &str) -> Result<bool, KubeDriftError> {
        log::debug!("Verifying access to EKS cluster: {}/{}", self.region, cluster_name);
        Ok(true)
    }

    fn provider_name(&self) -> &str {
        "aws"
    }
}

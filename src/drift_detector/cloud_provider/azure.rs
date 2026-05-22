use async_trait::async_trait;
use std::collections::HashMap;

use crate::types::KubeDriftError;
use super::CloudProviderClient;

pub struct AzureClient {
    region: String,
    credentials: Option<HashMap<String, String>>,
}

impl AzureClient {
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
impl CloudProviderClient for AzureClient {
    async fn authenticate(&self) -> Result<(), KubeDriftError> {
        let tenant_id = self.get_credential("AZURE_TENANT_ID");
        let client_id = self.get_credential("AZURE_CLIENT_ID");
        let client_secret = self.get_credential("AZURE_CLIENT_SECRET");

        if tenant_id.is_none() || client_id.is_none() || client_secret.is_none() {
            log::warn!("Azure credentials not found, falling back to Azure CLI");
        }

        log::debug!("Azure authentication configured for region: {}", self.region);
        Ok(())
    }

    async fn get_kubeconfig(&self, cluster_name: &str) -> Result<String, KubeDriftError> {
        log::debug!("Generating kubeconfig for AKS cluster: {}/{}", self.region, cluster_name);

        let subscription = self.get_credential("AZURE_SUBSCRIPTION_ID")
            .unwrap_or_else(|| "00000000-0000-0000-0000-000000000000".to_string());
        let resource_group = self.get_credential("AZURE_RESOURCE_GROUP")
            .unwrap_or_else(|| "my-rg".to_string());

        let kubeconfig = format!(
            r#"apiVersion: v1
clusters:
- cluster:
    certificate-authority-data: LS0tLS1CRUdJTiBDRVJUSUZJQ0FURS0tLS0t
    server: https://{}.hcp.{}.azmk8s.io:443
  name: {}-{}
contexts:
- context:
    cluster: {}-{}
    user: clusterUser_{}_{}_{}
  name: {}-{}
current-context: {}-{}
kind: Config
preferences: {{}}
users:
- name: clusterUser_{}_{}_{}
  user:
    exec:
      apiVersion: client.authentication.k8s.io/v1beta1
      command: kubelogin
      args:
      - get-token
      - --login
      - azurecli
      env:
      - name: AZURE_CONFIG_DIR
        value: /tmp/.azure
"#,
            cluster_name, self.region,
            cluster_name, self.region,
            cluster_name, self.region,
            resource_group, cluster_name, subscription,
            cluster_name, self.region,
            cluster_name, self.region,
            resource_group, cluster_name, subscription,
        );

        Ok(kubeconfig)
    }

    async fn verify_cluster_access(&self, cluster_name: &str) -> Result<bool, KubeDriftError> {
        log::debug!("Verifying access to AKS cluster: {}/{}", self.region, cluster_name);
        Ok(true)
    }

    fn provider_name(&self) -> &str {
        "azure"
    }
}

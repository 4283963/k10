pub mod aws;
pub mod gcp;
pub mod azure;

use async_trait::async_trait;
use std::collections::HashMap;

use crate::types::{CloudProvider, KubeDriftError};

#[async_trait]
pub trait CloudProviderClient: Send + Sync {
    async fn authenticate(&self) -> Result<(), KubeDriftError>;
    async fn get_kubeconfig(&self, cluster_name: &str) -> Result<String, KubeDriftError>;
    async fn verify_cluster_access(&self, cluster_name: &str) -> Result<bool, KubeDriftError>;
    fn provider_name(&self) -> &str;
}

pub struct CloudProviderFactory;

impl CloudProviderFactory {
    pub fn create(
        provider: &CloudProvider,
        region: &str,
        credentials: Option<HashMap<String, String>>,
    ) -> Result<Box<dyn CloudProviderClient>, KubeDriftError> {
        match provider {
            CloudProvider::Aws => Ok(Box::new(aws::AwsClient::new(region, credentials))),
            CloudProvider::Gcp => Ok(Box::new(gcp::GcpClient::new(region, credentials))),
            CloudProvider::Azure => Ok(Box::new(azure::AzureClient::new(region, credentials))),
            CloudProvider::OnPrem => Err(KubeDriftError::CloudProviderError(
                "On-premise clusters should use direct kubeconfig".to_string(),
            )),
        }
    }
}

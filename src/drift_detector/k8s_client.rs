use anyhow::{Context, Result};
use async_trait::async_trait;
use kube::{
    api::{Api, ListParams},
    Client, Config,
};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{ConfigMap, Secret};
use std::collections::HashMap;
use std::fs;
use std::path::Path;

use crate::types::{K8sResource, ResourceType, KubeDriftError};

#[async_trait]
pub trait K8sClient: Send + Sync {
    async fn list_configmaps(&self, namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError>;
    async fn list_secrets(&self, namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError>;
    async fn list_deployments(&self, namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError>;
    async fn list_all_resources(&self, namespaces: Option<Vec<String>>) -> Result<Vec<K8sResource>, KubeDriftError>;
}

pub struct KubeClient {
    client: Client,
}

impl KubeClient {
    pub async fn new(kubeconfig_path: Option<&str>, context: Option<&str>) -> Result<Self, KubeDriftError> {
        let client = if let Some(path) = kubeconfig_path {
            let config = load_kubeconfig(path, context)
                .await
                .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to load kubeconfig: {}", e)))?;
            Client::try_from(config)
                .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to create client: {}", e)))?
        } else {
            Client::try_default()
                .await
                .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to create default client: {}", e)))?
        };

        Ok(Self { client })
    }

    fn resource_type_to_string(rt: &ResourceType) -> &'static str {
        match rt {
            ResourceType::ConfigMap => "ConfigMap",
            ResourceType::Secret => "Secret",
            ResourceType::Deployment => "Deployment",
        }
    }
}

async fn load_kubeconfig(path: &str, context: Option<&str>) -> Result<Config> {
    let path = Path::new(path);
    let content = fs::read_to_string(path)
        .with_context(|| format!("Failed to read kubeconfig file: {:?}", path))?;

    let kubeconfig = kube::config::Kubeconfig::from_yaml(&content)
        .with_context(|| "Failed to parse kubeconfig YAML")?;

    let options = kube::config::KubeConfigOptions {
        context: context.map(|s| s.to_string()),
        cluster: None,
        user: None,
    };

    Config::from_custom_kubeconfig(kubeconfig, &options)
        .await
        .with_context(|| "Failed to build Config from kubeconfig")
}

#[async_trait]
impl K8sClient for KubeClient {
    async fn list_configmaps(&self, namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError> {
        let api: Api<ConfigMap> = match namespace {
            Some(ns) => Api::namespaced(self.client.clone(), ns),
            None => Api::all(self.client.clone()),
        };

        let lp = ListParams::default();
        let configmaps = api
            .list(&lp)
            .await
            .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to list ConfigMaps: {}", e)))?;

        let mut resources = Vec::new();
        for cm in configmaps.items {
            let name = cm.metadata.name.clone().unwrap_or_default();
            let namespace = cm.metadata.namespace.clone().unwrap_or_default();
            let content = serde_json::to_value(&cm)
                .map_err(|e| KubeDriftError::JsonError(e))?;

            resources.push(K8sResource {
                kind: ResourceType::ConfigMap,
                name,
                namespace,
                content,
            });
        }

        Ok(resources)
    }

    async fn list_secrets(&self, namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError> {
        let api: Api<Secret> = match namespace {
            Some(ns) => Api::namespaced(self.client.clone(), ns),
            None => Api::all(self.client.clone()),
        };

        let lp = ListParams::default();
        let secrets = api
            .list(&lp)
            .await
            .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to list Secrets: {}", e)))?;

        let mut resources = Vec::new();
        for secret in secrets.items {
            let name = secret.metadata.name.clone().unwrap_or_default();
            let namespace = secret.metadata.namespace.clone().unwrap_or_default();
            let content = serde_json::to_value(&secret)
                .map_err(|e| KubeDriftError::JsonError(e))?;

            resources.push(K8sResource {
                kind: ResourceType::Secret,
                name,
                namespace,
                content,
            });
        }

        Ok(resources)
    }

    async fn list_deployments(&self, namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError> {
        let api: Api<Deployment> = match namespace {
            Some(ns) => Api::namespaced(self.client.clone(), ns),
            None => Api::all(self.client.clone()),
        };

        let lp = ListParams::default();
        let deployments = api
            .list(&lp)
            .await
            .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to list Deployments: {}", e)))?;

        let mut resources = Vec::new();
        for deploy in deployments.items {
            let name = deploy.metadata.name.clone().unwrap_or_default();
            let namespace = deploy.metadata.namespace.clone().unwrap_or_default();
            let content = serde_json::to_value(&deploy)
                .map_err(|e| KubeDriftError::JsonError(e))?;

            resources.push(K8sResource {
                kind: ResourceType::Deployment,
                name,
                namespace,
                content,
            });
        }

        Ok(resources)
    }

    async fn list_all_resources(&self, namespaces: Option<Vec<String>>) -> Result<Vec<K8sResource>, KubeDriftError> {
        let mut all_resources = Vec::new();

        match namespaces {
            Some(nss) => {
                for ns in &nss {
                    let mut cms = self.list_configmaps(Some(ns)).await?;
                    let mut secrets = self.list_secrets(Some(ns)).await?;
                    let mut deploys = self.list_deployments(Some(ns)).await?;
                    all_resources.append(&mut cms);
                    all_resources.append(&mut secrets);
                    all_resources.append(&mut deploys);
                }
            }
            None => {
                let mut cms = self.list_configmaps(None).await?;
                let mut secrets = self.list_secrets(None).await?;
                let mut deploys = self.list_deployments(None).await?;
                all_resources.append(&mut cms);
                all_resources.append(&mut secrets);
                all_resources.append(&mut deploys);
            }
        }

        Ok(all_resources)
    }
}

pub struct MockK8sClient {
    resources: Vec<K8sResource>,
}

impl MockK8sClient {
    pub fn new(resources: Vec<K8sResource>) -> Self {
        Self { resources }
    }
}

#[async_trait]
impl K8sClient for MockK8sClient {
    async fn list_configmaps(&self, _namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError> {
        Ok(self.resources
            .iter()
            .filter(|r| r.kind == ResourceType::ConfigMap)
            .cloned()
            .collect())
    }

    async fn list_secrets(&self, _namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError> {
        Ok(self.resources
            .iter()
            .filter(|r| r.kind == ResourceType::Secret)
            .cloned()
            .collect())
    }

    async fn list_deployments(&self, _namespace: Option<&str>) -> Result<Vec<K8sResource>, KubeDriftError> {
        Ok(self.resources
            .iter()
            .filter(|r| r.kind == ResourceType::Deployment)
            .cloned()
            .collect())
    }

    async fn list_all_resources(&self, _namespaces: Option<Vec<String>>) -> Result<Vec<K8sResource>, KubeDriftError> {
        Ok(self.resources.clone())
    }
}

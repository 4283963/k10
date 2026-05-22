use anyhow::Context;
use async_trait::async_trait;
use kube::{
    api::{Api, DeleteParams, Patch, PatchParams, PostParams},
    Client, Config,
};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{ConfigMap, Secret};
use std::fs;
use std::path::Path;
use std::time::Duration;
use tokio::time::timeout;

use crate::types::{K8sResource, KubeDriftError, ResourceType, RemediationResult};

const API_TIMEOUT: Duration = Duration::from_secs(60);

#[async_trait]
pub trait RemediationExecutor: Send + Sync {
    async fn apply_resource(&self, resource: &K8sResource, strategy: &RemediationStrategy) -> Result<RemediationResult, KubeDriftError>;
    async fn delete_resource(&self, resource: &K8sResource) -> Result<RemediationResult, KubeDriftError>;
}

#[derive(Debug, Clone, PartialEq)]
pub enum RemediationStrategy {
    Replace,
    Merge,
    Annotate,
}

impl RemediationStrategy {
    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "replace" => Some(Self::Replace),
            "merge" => Some(Self::Merge),
            "annotate" => Some(Self::Annotate),
            _ => None,
        }
    }
}

pub struct K8sRemediationExecutor {
    client: Client,
    dry_run: bool,
}

impl K8sRemediationExecutor {
    pub async fn new(kubeconfig_path: Option<&str>, context: Option<&str>, dry_run: bool) -> Result<Self, KubeDriftError> {
        let client = timeout(
            API_TIMEOUT,
            async {
                if let Some(path) = kubeconfig_path {
                    let config = load_kubeconfig(path, context)
                        .await
                        .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to load kubeconfig: {}", e)))?;
                    Client::try_from(config)
                        .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to create client: {}", e)))
                } else {
                    Client::try_default()
                        .await
                        .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to create default client: {}", e)))
                }
            }
        ).await
        .map_err(|_| KubeDriftError::KubeApiError(format!(
            "Timeout creating Kubernetes client ({}s)",
            API_TIMEOUT.as_secs()
        )))??;

        Ok(Self { client, dry_run })
    }

    fn patch_params(&self) -> PatchParams {
        let mut params = PatchParams::apply("kube-drift");
        params.force = true;
        if self.dry_run {
            params.dry_run = true;
        }
        params
    }

    fn delete_params(&self) -> DeleteParams {
        let mut params = DeleteParams::default();
        if self.dry_run {
            params.dry_run = true;
        }
        params
    }

    async fn resource_exists_with_timeout(
        &self,
        namespace: &str,
        name: &str,
        resource_type: &str,
    ) -> Result<bool, KubeDriftError> {
        let namespace = namespace.to_string();
        let name = name.to_string();
        let client = self.client.clone();

        timeout(
            API_TIMEOUT,
            async move {
                match resource_type {
                    "ConfigMap" => {
                        let api: Api<ConfigMap> = Api::namespaced(client, &namespace);
                        Ok(api.get(&name).await.is_ok())
                    }
                    "Secret" => {
                        let api: Api<Secret> = Api::namespaced(client, &namespace);
                        Ok(api.get(&name).await.is_ok())
                    }
                    "Deployment" => {
                        let api: Api<Deployment> = Api::namespaced(client, &namespace);
                        Ok(api.get(&name).await.is_ok())
                    }
                    _ => Ok(false),
                }
            }
        ).await
        .map_err(|_| KubeDriftError::KubeApiError(format!(
            "Timeout checking if {}/{} exists",
            resource_type, name
        )))?
    }

    async fn apply_configmap(&self, resource: &K8sResource, strategy: &RemediationStrategy) -> Result<RemediationResult, KubeDriftError> {
        let api: Api<ConfigMap> = Api::namespaced(self.client.clone(), &resource.namespace);
        let configmap: ConfigMap = serde_json::from_value(resource.content.clone())
            .map_err(|e| KubeDriftError::JsonError(e))?;

        let params = self.patch_params();
        let exists = self.resource_exists_with_timeout(
            &resource.namespace,
            &resource.name,
            "ConfigMap"
        ).await?;

        let namespace = resource.namespace.clone();
        let name = resource.name.clone();
        let api_clone = api.clone();
        let params_clone = params.clone();
        let configmap_clone = configmap.clone();
        let dry_run = self.dry_run;

        let result = timeout(
            API_TIMEOUT,
            async move {
                match strategy {
                    RemediationStrategy::Replace => {
                        if exists {
                            api_clone.replace(&name, &params_clone, &configmap_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to replace ConfigMap {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &configmap_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create ConfigMap {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                    RemediationStrategy::Merge => {
                        let patch = Patch::Merge(&configmap_clone);
                        if exists {
                            api_clone.patch(&name, &params_clone, &patch)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to merge ConfigMap {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &configmap_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create ConfigMap {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                    RemediationStrategy::Annotate => {
                        let mut annotated = configmap_clone.clone();
                        if annotated.metadata.annotations.is_none() {
                            annotated.metadata.annotations = Some(std::collections::BTreeMap::new());
                        }
                        if let Some(anns) = annotated.metadata.annotations.as_mut() {
                            anns.insert(
                                "kube-drift.io/drift-detected".to_string(),
                                chrono::Utc::now().to_rfc3339(),
                            );
                            anns.insert(
                                "kube-drift.io/managed".to_string(),
                                "true".to_string(),
                            );
                        }
                        if exists {
                            let patch = Patch::Merge(&annotated);
                            api_clone.patch(&name, &params_clone, &patch)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to annotate ConfigMap {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &annotated)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create ConfigMap {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                }
                Ok::<(), KubeDriftError>(())
            }
        ).await
        .map_err(|_| KubeDriftError::KubeApiError(format!(
            "Timeout applying ConfigMap {}/{}",
            resource.namespace, resource.name
        )))?;

        if let Err(e) = result {
            return Err(e);
        }

        Ok(RemediationResult {
            cluster: "".to_string(),
            resource: resource.clone(),
            success: true,
            message: format!(
                "ConfigMap {}/{} {} successfully with strategy: {:?}",
                resource.namespace,
                resource.name,
                if exists { "updated" } else { "created" },
                strategy
            ),
        })
    }

    async fn apply_secret(&self, resource: &K8sResource, strategy: &RemediationStrategy) -> Result<RemediationResult, KubeDriftError> {
        let api: Api<Secret> = Api::namespaced(self.client.clone(), &resource.namespace);
        let secret: Secret = serde_json::from_value(resource.content.clone())
            .map_err(|e| KubeDriftError::JsonError(e))?;

        let params = self.patch_params();
        let exists = self.resource_exists_with_timeout(
            &resource.namespace,
            &resource.name,
            "Secret"
        ).await?;

        let namespace = resource.namespace.clone();
        let name = resource.name.clone();
        let api_clone = api.clone();
        let params_clone = params.clone();
        let secret_clone = secret.clone();
        let dry_run = self.dry_run;

        let result = timeout(
            API_TIMEOUT,
            async move {
                match strategy {
                    RemediationStrategy::Replace => {
                        if exists {
                            api_clone.replace(&name, &params_clone, &secret_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to replace Secret {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &secret_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create Secret {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                    RemediationStrategy::Merge => {
                        let patch = Patch::Merge(&secret_clone);
                        if exists {
                            api_clone.patch(&name, &params_clone, &patch)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to merge Secret {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &secret_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create Secret {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                    RemediationStrategy::Annotate => {
                        let mut annotated = secret_clone.clone();
                        if annotated.metadata.annotations.is_none() {
                            annotated.metadata.annotations = Some(std::collections::BTreeMap::new());
                        }
                        if let Some(anns) = annotated.metadata.annotations.as_mut() {
                            anns.insert(
                                "kube-drift.io/drift-detected".to_string(),
                                chrono::Utc::now().to_rfc3339(),
                            );
                            anns.insert(
                                "kube-drift.io/managed".to_string(),
                                "true".to_string(),
                            );
                        }
                        if exists {
                            let patch = Patch::Merge(&annotated);
                            api_clone.patch(&name, &params_clone, &patch)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to annotate Secret {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &annotated)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create Secret {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                }
                Ok::<(), KubeDriftError>(())
            }
        ).await
        .map_err(|_| KubeDriftError::KubeApiError(format!(
            "Timeout applying Secret {}/{}",
            resource.namespace, resource.name
        )))?;

        if let Err(e) = result {
            return Err(e);
        }

        Ok(RemediationResult {
            cluster: "".to_string(),
            resource: resource.clone(),
            success: true,
            message: format!(
                "Secret {}/{} {} successfully with strategy: {:?}",
                resource.namespace,
                resource.name,
                if exists { "updated" } else { "created" },
                strategy
            ),
        })
    }

    async fn apply_deployment(&self, resource: &K8sResource, strategy: &RemediationStrategy) -> Result<RemediationResult, KubeDriftError> {
        let api: Api<Deployment> = Api::namespaced(self.client.clone(), &resource.namespace);
        let deployment: Deployment = serde_json::from_value(resource.content.clone())
            .map_err(|e| KubeDriftError::JsonError(e))?;

        let params = self.patch_params();
        let exists = self.resource_exists_with_timeout(
            &resource.namespace,
            &resource.name,
            "Deployment"
        ).await?;

        let namespace = resource.namespace.clone();
        let name = resource.name.clone();
        let api_clone = api.clone();
        let params_clone = params.clone();
        let deployment_clone = deployment.clone();
        let dry_run = self.dry_run;

        let result = timeout(
            API_TIMEOUT,
            async move {
                match strategy {
                    RemediationStrategy::Replace => {
                        if exists {
                            api_clone.replace(&name, &params_clone, &deployment_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to replace Deployment {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &deployment_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create Deployment {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                    RemediationStrategy::Merge => {
                        let patch = Patch::Merge(&deployment_clone);
                        if exists {
                            api_clone.patch(&name, &params_clone, &patch)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to merge Deployment {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &deployment_clone)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create Deployment {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                    RemediationStrategy::Annotate => {
                        let mut annotated = deployment_clone.clone();
                        if annotated.metadata.annotations.is_none() {
                            annotated.metadata.annotations = Some(std::collections::BTreeMap::new());
                        }
                        if let Some(anns) = annotated.metadata.annotations.as_mut() {
                            anns.insert(
                                "kube-drift.io/drift-detected".to_string(),
                                chrono::Utc::now().to_rfc3339(),
                            );
                            anns.insert(
                                "kube-drift.io/managed".to_string(),
                                "true".to_string(),
                            );
                        }
                        if exists {
                            let patch = Patch::Merge(&annotated);
                            api_clone.patch(&name, &params_clone, &patch)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to annotate Deployment {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        } else {
                            let pp = PostParams { dry_run, ..Default::default() };
                            api_clone.create(&pp, &annotated)
                                .await
                                .map_err(|e| KubeDriftError::KubeApiError(format!(
                                    "Failed to create Deployment {}/{}: {}",
                                    namespace, name, e
                                )))?;
                        }
                    }
                }
                Ok::<(), KubeDriftError>(())
            }
        ).await
        .map_err(|_| KubeDriftError::KubeApiError(format!(
            "Timeout applying Deployment {}/{}",
            resource.namespace, resource.name
        )))?;

        if let Err(e) = result {
            return Err(e);
        }

        Ok(RemediationResult {
            cluster: "".to_string(),
            resource: resource.clone(),
            success: true,
            message: format!(
                "Deployment {}/{} {} successfully with strategy: {:?}",
                resource.namespace,
                resource.name,
                if exists { "updated" } else { "created" },
                strategy
            ),
        })
    }
}

async fn load_kubeconfig(path: &str, context: Option<&str>) -> anyhow::Result<Config> {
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
impl RemediationExecutor for K8sRemediationExecutor {
    async fn apply_resource(&self, resource: &K8sResource, strategy: &RemediationStrategy) -> Result<RemediationResult, KubeDriftError> {
        match resource.kind {
            ResourceType::ConfigMap => self.apply_configmap(resource, strategy).await,
            ResourceType::Secret => self.apply_secret(resource, strategy).await,
            ResourceType::Deployment => self.apply_deployment(resource, strategy).await,
        }
    }

    async fn delete_resource(&self, resource: &K8sResource) -> Result<RemediationResult, KubeDriftError> {
        let params = self.delete_params();
        let namespace = resource.namespace.clone();
        let name = resource.name.clone();
        let client = self.client.clone();
        let kind = format!("{:?}", resource.kind);

        let result = timeout(
            API_TIMEOUT,
            async move {
                match resource.kind {
                    ResourceType::ConfigMap => {
                        let api: Api<ConfigMap> = Api::namespaced(client, &namespace);
                        api.delete(&name, &params)
                            .await
                            .map_err(|e| KubeDriftError::KubeApiError(format!(
                                "Failed to delete ConfigMap {}/{}: {}",
                                namespace, name, e
                            )))?;
                    }
                    ResourceType::Secret => {
                        let api: Api<Secret> = Api::namespaced(client, &namespace);
                        api.delete(&name, &params)
                            .await
                            .map_err(|e| KubeDriftError::KubeApiError(format!(
                                "Failed to delete Secret {}/{}: {}",
                                namespace, name, e
                            )))?;
                    }
                    ResourceType::Deployment => {
                        let api: Api<Deployment> = Api::namespaced(client, &namespace);
                        api.delete(&name, &params)
                            .await
                            .map_err(|e| KubeDriftError::KubeApiError(format!(
                                "Failed to delete Deployment {}/{}: {}",
                                namespace, name, e
                            )))?;
                    }
                }
                Ok::<(), KubeDriftError>(())
            }
        ).await
        .map_err(|_| KubeDriftError::KubeApiError(format!(
            "Timeout deleting {}/{}",
            kind, name
        )))?;

        if let Err(e) = result {
            return Err(e);
        }

        Ok(RemediationResult {
            cluster: "".to_string(),
            resource: resource.clone(),
            success: true,
            message: format!(
                "Resource {}/{} deleted successfully",
                resource.namespace, resource.name
            ),
        })
    }
}

pub struct MockRemediationExecutor;

#[async_trait]
impl RemediationExecutor for MockRemediationExecutor {
    async fn apply_resource(&self, resource: &K8sResource, _strategy: &RemediationStrategy) -> Result<RemediationResult, KubeDriftError> {
        Ok(RemediationResult {
            cluster: "mock".to_string(),
            resource: resource.clone(),
            success: true,
            message: format!("Mock applied {}/{}", resource.namespace, resource.name),
        })
    }

    async fn delete_resource(&self, resource: &K8sResource) -> Result<RemediationResult, KubeDriftError> {
        Ok(RemediationResult {
            cluster: "mock".to_string(),
            resource: resource.clone(),
            success: true,
            message: format!("Mock deleted {}/{}", resource.namespace, resource.name),
        })
    }
}

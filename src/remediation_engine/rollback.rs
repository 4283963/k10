use anyhow::{Context, Result};
use async_trait::async_trait;
use kube::{
    api::{Api, ListParams, Patch, PatchParams, PostParams},
    Client,
};
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{ConfigMap, Secret};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::timeout;

use crate::remediation_engine::snapshot::{Snapshot, SnapshotManager, SnapshotResource};
use crate::types::{K8sResource, KubeDriftError, ResourceType};

const ROLLBACK_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub struct RollbackResult {
    pub resource: String,
    pub namespace: String,
    pub kind: String,
    pub success: bool,
    pub message: String,
}

pub struct RollbackEngine {
    client: Client,
    dry_run: bool,
}

impl RollbackEngine {
    pub async fn new(kubeconfig_path: Option<&str>, context: Option<&str>, dry_run: bool) -> Result<Self, KubeDriftError> {
        let client = timeout(
            ROLLBACK_TIMEOUT,
            async {
                if let Some(path) = kubeconfig_path {
                    let config = load_kubeconfig(path, context).await?;
                    Client::try_from(config)
                        .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to create client: {}", e)))
                } else {
                    Client::try_default()
                        .await
                        .map_err(|e| KubeDriftError::KubeApiError(format!("Failed to create default client: {}", e)))
                }
            },
        )
        .await
        .map_err(|_| {
            KubeDriftError::KubeApiError(format!(
                "Timeout creating Kubernetes client ({}s)",
                ROLLBACK_TIMEOUT.as_secs()
            ))
        })??;

        Ok(Self { client, dry_run })
    }

    pub async fn rollback_snapshot(&self, snapshot: &Snapshot) -> Result<Vec<RollbackResult>> {
        let mut results = Vec::new();

        println!("\n🔄 Rolling back cluster: {}", snapshot.cluster);
        println!("   Snapshot ID: {}", snapshot.id);
        println!("   Created:     {}", snapshot.timestamp);
        println!("   Description: {}", snapshot.description);
        println!("   Resources:   {}", snapshot.resources.len());
        println!("");

        for resource in &snapshot.resources {
            let result = self.rollback_resource(resource).await;
            results.push(result);
        }

        let success_count = results.iter().filter(|r| r.success).count();
        let fail_count = results.iter().filter(|r| !r.success).count();

        println!("\n📊 Rollback Summary:");
        println!("   Successful: {}", success_count);
        println!("   Failed:     {}", fail_count);

        Ok(results)
    }

    async fn rollback_resource(&self, resource: &SnapshotResource) -> RollbackResult {
        let kind = resource.kind.as_str();
        let name = &resource.name;
        let namespace = &resource.namespace;
        let full_name = format!("{}/{}/{}", kind, namespace, name);

        println!("   🔄 Rolling back {}...", full_name);

        let result = timeout(
            ROLLBACK_TIMEOUT,
            async {
                match kind {
                    "ConfigMap" => self.rollback_configmap(resource).await,
                    "Secret" => self.rollback_secret(resource).await,
                    "Deployment" => self.rollback_deployment(resource).await,
                    _ => Err(KubeDriftError::RemediationError(format!(
                        "Unsupported resource type: {}",
                        kind
                    ))),
                }
            },
        )
        .await;

        match result {
            Ok(Ok(())) => RollbackResult {
                resource: name.clone(),
                namespace: namespace.clone(),
                kind: kind.to_string(),
                success: true,
                message: format!("Successfully rolled back to snapshot state"),
            },
            Ok(Err(e)) => RollbackResult {
                resource: name.clone(),
                namespace: namespace.clone(),
                kind: kind.to_string(),
                success: false,
                message: format!("Failed: {}", e),
            },
            Err(_) => RollbackResult {
                resource: name.clone(),
                namespace: namespace.clone(),
                kind: kind.to_string(),
                success: false,
                message: format!(
                    "Timeout after {}s",
                    ROLLBACK_TIMEOUT.as_secs()
                ),
            },
        }
    }

    async fn rollback_configmap(&self, resource: &SnapshotResource) -> Result<(), KubeDriftError> {
        let api: Api<ConfigMap> = Api::namespaced(self.client.clone(), &resource.namespace);
        let configmap: ConfigMap = serde_json::from_value(resource.content.clone())
            .map_err(|e| KubeDriftError::JsonError(e))?;

        let exists = api.get(&resource.name).await.is_ok();

        let params = self.patch_params();

        if self.dry_run {
            log::info!("[DRY RUN] Would rollback ConfigMap {}/{}", resource.namespace, resource.name);
            return Ok(());
        }

        if exists {
            api.replace(&resource.name, &params, &configmap)
                .await
                .map_err(|e| {
                    KubeDriftError::KubeApiError(format!(
                        "Failed to rollback ConfigMap {}/{}: {}",
                        resource.namespace, resource.name, e
                    ))
                })?;
        } else {
            let pp = PostParams::default();
            api.create(&pp, &configmap)
                .await
                .map_err(|e| {
                    KubeDriftError::KubeApiError(format!(
                        "Failed to create ConfigMap {}/{}: {}",
                        resource.namespace, resource.name, e
                    ))
                })?;
        }

        log::info!("ConfigMap {}/{} rolled back successfully", resource.namespace, resource.name);
        Ok(())
    }

    async fn rollback_secret(&self, resource: &SnapshotResource) -> Result<(), KubeDriftError> {
        let api: Api<Secret> = Api::namespaced(self.client.clone(), &resource.namespace);
        let secret: Secret = serde_json::from_value(resource.content.clone())
            .map_err(|e| KubeDriftError::JsonError(e))?;

        let exists = api.get(&resource.name).await.is_ok();

        let params = self.patch_params();

        if self.dry_run {
            log::info!("[DRY RUN] Would rollback Secret {}/{}", resource.namespace, resource.name);
            return Ok(());
        }

        if exists {
            api.replace(&resource.name, &params, &secret)
                .await
                .map_err(|e| {
                    KubeDriftError::KubeApiError(format!(
                        "Failed to rollback Secret {}/{}: {}",
                        resource.namespace, resource.name, e
                    ))
                })?;
        } else {
            let pp = PostParams::default();
            api.create(&pp, &secret)
                .await
                .map_err(|e| {
                    KubeDriftError::KubeApiError(format!(
                        "Failed to create Secret {}/{}: {}",
                        resource.namespace, resource.name, e
                    ))
                })?;
        }

        log::info!("Secret {}/{} rolled back successfully", resource.namespace, resource.name);
        Ok(())
    }

    async fn rollback_deployment(&self, resource: &SnapshotResource) -> Result<(), KubeDriftError> {
        let api: Api<Deployment> = Api::namespaced(self.client.clone(), &resource.namespace);
        let deployment: Deployment = serde_json::from_value(resource.content.clone())
            .map_err(|e| KubeDriftError::JsonError(e))?;

        let exists = api.get(&resource.name).await.is_ok();

        let params = self.patch_params();

        if self.dry_run {
            log::info!("[DRY RUN] Would rollback Deployment {}/{}", resource.namespace, resource.name);
            return Ok(());
        }

        if exists {
            api.replace(&resource.name, &params, &deployment)
                .await
                .map_err(|e| {
                    KubeDriftError::KubeApiError(format!(
                        "Failed to rollback Deployment {}/{}: {}",
                        resource.namespace, resource.name, e
                    ))
                })?;
        } else {
            let pp = PostParams::default();
            api.create(&pp, &deployment)
                .await
                .map_err(|e| {
                    KubeDriftError::KubeApiError(format!(
                        "Failed to create Deployment {}/{}: {}",
                        resource.namespace, resource.name, e
                    ))
                })?;
        }

        log::info!("Deployment {}/{} rolled back successfully", resource.namespace, resource.name);
        Ok(())
    }

    fn patch_params(&self) -> PatchParams {
        let mut params = PatchParams::apply("kube-drift-rollback");
        params.force = true;
        if self.dry_run {
            params.dry_run = true;
        }
        params
    }

    pub async fn create_rollback_snapshot(
        &self,
        cluster: &str,
        namespaces: Option<Vec<String>>,
        description: Option<&str>,
    ) -> Result<Snapshot, KubeDriftError> {
        log::info!("Creating pre-rollback snapshot for cluster: {}", cluster);

        let ns_list = namespaces.unwrap_or_else(|| vec!["default".to_string()]);

        let mut resources: Vec<SnapshotResource> = Vec::new();

        for ns in &ns_list {
            let mut ns_resources = self.collect_resources(ns).await?;
            resources.append(&mut ns_resources);
        }

        let snapshot_manager = SnapshotManager::new();
        let snapshot = snapshot_manager.create_snapshot_from_resources(
            cluster,
            &resources_to_k8s_resources(&resources),
            Some(description.unwrap_or("Pre-rollback snapshot")),
        )?;

        let path = snapshot_manager.save_snapshot(&snapshot)?;
        log::info!("Pre-rollback snapshot saved: {:?}", path);

        Ok(snapshot)
    }

    async fn collect_resources(&self, namespace: &str) -> Result<Vec<SnapshotResource>, KubeDriftError> {
        let mut resources = Vec::new();

        let cm_api: Api<ConfigMap> = Api::namespaced(self.client.clone(), namespace);
        let configmaps = cm_api
            .list(&ListParams::default())
            .await
            .map_err(|e| {
                KubeDriftError::KubeApiError(format!(
                    "Failed to list ConfigMaps in {}: {}",
                    namespace, e
                ))
            })?;

        for cm in configmaps.items {
            if let Some(name) = cm.metadata.name.clone() {
                let content = serde_json::to_value(&cm)
                    .map_err(|e| KubeDriftError::JsonError(e))?;
                resources.push(SnapshotResource {
                    kind: "ConfigMap".to_string(),
                    name,
                    namespace: namespace.to_string(),
                    content,
                });
            }
        }

        let secret_api: Api<Secret> = Api::namespaced(self.client.clone(), namespace);
        let secrets = secret_api
            .list(&ListParams::default())
            .await
            .map_err(|e| {
                KubeDriftError::KubeApiError(format!(
                    "Failed to list Secrets in {}: {}",
                    namespace, e
                ))
            })?;

        for secret in secrets.items {
            if let Some(name) = secret.metadata.name.clone() {
                let content = serde_json::to_value(&secret)
                    .map_err(|e| KubeDriftError::JsonError(e))?;
                resources.push(SnapshotResource {
                    kind: "Secret".to_string(),
                    name,
                    namespace: namespace.to_string(),
                    content,
                });
            }
        }

        let deploy_api: Api<Deployment> = Api::namespaced(self.client.clone(), namespace);
        let deployments = deploy_api
            .list(&ListParams::default())
            .await
            .map_err(|e| {
                KubeDriftError::KubeApiError(format!(
                    "Failed to list Deployments in {}: {}",
                    namespace, e
                ))
            })?;

        for deploy in deployments.items {
            if let Some(name) = deploy.metadata.name.clone() {
                let content = serde_json::to_value(&deploy)
                    .map_err(|e| KubeDriftError::JsonError(e))?;
                resources.push(SnapshotResource {
                    kind: "Deployment".to_string(),
                    name,
                    namespace: namespace.to_string(),
                    content,
                });
            }
        }

        Ok(resources)
    }
}

fn resources_to_k8s_resources(resources: &[SnapshotResource]) -> Vec<K8sResource> {
    resources
        .iter()
        .map(|r| K8sResource {
            kind: match r.kind.as_str() {
                "ConfigMap" => ResourceType::ConfigMap,
                "Secret" => ResourceType::Secret,
                "Deployment" => ResourceType::Deployment,
                _ => ResourceType::ConfigMap,
            },
            name: r.name.clone(),
            namespace: r.namespace.clone(),
            content: r.content.clone(),
        })
        .collect()
}

async fn load_kubeconfig(path: &str, context: Option<&str>) -> Result<kube::Config> {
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

    kube::Config::from_custom_kubeconfig(kubeconfig, &options)
        .await
        .with_context(|| "Failed to build Config from kubeconfig")
}

pub fn list_snapshots(snapshot_dir: Option<PathBuf>, cluster_filter: Option<&str>) -> Result<Vec<crate::remediation_engine::snapshot::SnapshotMetadata>> {
    let manager = match snapshot_dir {
        Some(dir) => SnapshotManager::new().with_snapshot_dir(dir),
        None => SnapshotManager::new(),
    };

    manager.list_snapshots(cluster_filter)
}

pub fn load_snapshot(snapshot_id: &str, snapshot_dir: Option<PathBuf>) -> Result<Snapshot> {
    let manager = match snapshot_dir {
        Some(dir) => SnapshotManager::new().with_snapshot_dir(dir),
        None => SnapshotManager::new(),
    };

    manager.load_snapshot(snapshot_id)
}

pub fn delete_snapshot(snapshot_id: &str, snapshot_dir: Option<PathBuf>) -> Result<()> {
    let manager = match snapshot_dir {
        Some(dir) => SnapshotManager::new().with_snapshot_dir(dir),
        None => SnapshotManager::new(),
    };

    manager.delete_snapshot(snapshot_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remediation_engine::snapshot::SnapshotManager;
    use tempfile::tempdir;

    fn create_test_snapshot() -> Snapshot {
        Snapshot {
            id: "test-rollback-123".to_string(),
            cluster: "test-cluster".to_string(),
            timestamp: chrono::Utc::now(),
            description: "Test rollback snapshot".to_string(),
            resources: vec![
                SnapshotResource {
                    kind: "ConfigMap".to_string(),
                    name: "test-config".to_string(),
                    namespace: "default".to_string(),
                    content: serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "ConfigMap",
                        "metadata": {
                            "name": "test-config",
                            "namespace": "default"
                        },
                        "data": {
                            "key": "original-value"
                        }
                    }),
                },
                SnapshotResource {
                    kind: "Deployment".to_string(),
                    name: "test-deploy".to_string(),
                    namespace: "default".to_string(),
                    content: serde_json::json!({
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {
                            "name": "test-deploy",
                            "namespace": "default"
                        },
                        "spec": {
                            "replicas": 3
                        }
                    }),
                },
            ],
        }
    }

    #[test]
    fn test_snapshot_save_and_load() {
        let dir = tempdir().unwrap();
        let manager = SnapshotManager::new()
            .with_snapshot_dir(dir.path())
            .with_passphrase("test-key");

        let snapshot = create_test_snapshot();
        let path = manager.save_snapshot(&snapshot).unwrap();
        assert!(path.exists());

        let loaded = manager.load_snapshot("test-rollback-123").unwrap();
        assert_eq!(loaded.id, snapshot.id);
        assert_eq!(loaded.resources.len(), 2);
        assert_eq!(loaded.resources[0].kind, "ConfigMap");
        assert_eq!(loaded.resources[1].kind, "Deployment");
    }

    #[test]
    fn test_list_snapshots_with_filter() {
        let dir = tempdir().unwrap();
        let manager = SnapshotManager::new()
            .with_snapshot_dir(dir.path())
            .with_passphrase("test-key");

        let mut snapshot1 = create_test_snapshot();
        snapshot1.cluster = "cluster-a".to_string();
        manager.save_snapshot(&snapshot1).unwrap();

        let mut snapshot2 = create_test_snapshot();
        snapshot2.id = "test-rollback-456".to_string();
        snapshot2.cluster = "cluster-b".to_string();
        manager.save_snapshot(&snapshot2).unwrap();

        let all_snapshots = manager.list_snapshots(None).unwrap();
        assert_eq!(all_snapshots.len(), 2);

        let cluster_a_snapshots = manager.list_snapshots(Some("cluster-a")).unwrap();
        assert_eq!(cluster_a_snapshots.len(), 1);
        assert_eq!(cluster_a_snapshots[0].cluster, "cluster-a");
    }

    #[test]
    fn test_snapshot_metadata() {
        let dir = tempdir().unwrap();
        let manager = SnapshotManager::new()
            .with_snapshot_dir(dir.path())
            .with_passphrase("test-key");

        let snapshot = create_test_snapshot();
        manager.save_snapshot(&snapshot).unwrap();

        let metadata = manager.list_snapshots(None).unwrap();
        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata[0].resource_count, 2);
        assert!(metadata[0].size_bytes > 0);
    }
}

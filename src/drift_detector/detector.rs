use anyhow::Result;
use futures::future::join_all;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

use crate::config_loader::config::Config;
use crate::types::{CheckReport, K8sResource, KubeDriftError};
use crate::drift_detector::diff_engine::DiffEngine;
use crate::drift_detector::git_reader::GitReader;
use crate::drift_detector::k8s_client::{K8sClient, KubeClient};
use crate::drift_detector::cloud_provider::CloudProviderFactory;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);

pub struct DriftDetector {
    config: Arc<Config>,
    diff_engine: Arc<DiffEngine>,
}

impl DriftDetector {
    pub fn new(config: Config) -> Self {
        Self {
            config: Arc::new(config),
            diff_engine: Arc::new(DiffEngine::new()),
        }
    }

    pub fn with_diff_engine(mut self, diff_engine: DiffEngine) -> Self {
        self.diff_engine = Arc::new(diff_engine);
        self
    }

    pub async fn check_cluster(&self, cluster_name: &str) -> Result<CheckReport, KubeDriftError> {
        log::info!("Checking drift for cluster: {}", cluster_name);

        let cluster_config = self.config.clusters
            .iter()
            .find(|c| c.name == cluster_name)
            .ok_or_else(|| KubeDriftError::ConfigError(format!(
                "Cluster '{}' not found in configuration",
                cluster_name
            )))?;

        let k8s_client = timeout(
            DEFAULT_TIMEOUT,
            self.create_k8s_client(cluster_config)
        ).await
            .map_err(|_| KubeDriftError::KubeApiError(format!(
                "Timeout connecting to cluster '{}': operation exceeded {}s timeout",
                cluster_name, DEFAULT_TIMEOUT.as_secs()
            )))??;

        let local_path = self.config.git.local_path.clone()
            .unwrap_or_else(|| PathBuf::from("/tmp/kube-drift/repos").join(cluster_name));

        let git_reader = GitReader::new(
            &self.config.git.url,
            &self.config.git.branch,
            local_path,
            self.config.git.path.clone(),
        );

        if std::env::var("KUBE_DRIFT_SKIP_GIT").unwrap_or_else(|_| "false".to_string()) != "true" {
            timeout(
                DEFAULT_TIMEOUT,
                async {
                    git_reader.clone_or_pull()?;
                    git_reader.checkout_branch()?;
                    Ok::<(), KubeDriftError>(())
                }
            ).await
            .map_err(|_| KubeDriftError::GitError(format!(
                "Timeout accessing git repository for cluster '{}'",
                cluster_name
            )))??;
        }

        let expected_resources = timeout(
            DEFAULT_TIMEOUT,
            async { git_reader.load_resources() }
        ).await
        .map_err(|_| KubeDriftError::GitError(format!(
            "Timeout loading resources from git for cluster '{}'",
            cluster_name
        )))??;
        
        log::info!("Loaded {} expected resources from git", expected_resources.len());

        let actual_resources = timeout(
            DEFAULT_TIMEOUT,
            k8s_client.list_all_resources(cluster_config.namespaces.clone())
        ).await
        .map_err(|_| KubeDriftError::KubeApiError(format!(
            "Timeout listing resources from cluster '{}'",
            cluster_name
        )))??;
        
        log::info!("Loaded {} actual resources from cluster", actual_resources.len());

        let report = self.generate_report(
            cluster_name,
            &expected_resources,
            &actual_resources,
        );

        Ok(report)
    }

    pub async fn check_all_clusters(&self) -> Result<Vec<CheckReport>, KubeDriftError> {
        let cluster_names: Vec<String> = self.config.clusters
            .iter()
            .map(|c| c.name.clone())
            .collect();

        self.check_clusters(&cluster_names).await
    }

    pub async fn check_clusters(&self, cluster_names: &[String]) -> Result<Vec<CheckReport>, KubeDriftError> {
        let handles: Vec<_> = cluster_names
            .iter()
            .map(|cluster_name| {
                let detector = self.clone();
                let cluster_name = cluster_name.clone();
                tokio::spawn(async move {
                    log::info!("Starting async check for cluster: {}", cluster_name);
                    
                    match detector.check_cluster(&cluster_name).await {
                        Ok(report) => {
                            log::info!("Successfully checked cluster: {}", cluster_name);
                            Ok(report)
                        }
                        Err(e) => {
                            log::error!("Failed to check cluster '{}': {}", cluster_name, e);
                            
                            Ok(CheckReport {
                                cluster: cluster_name,
                                total_resources: 0,
                                drifted_resources: 0,
                                results: Vec::new(),
                            })
                        }
                    }
                })
            })
            .collect();

        let results = join_all(handles).await;

        let mut reports = Vec::new();
        let mut errors = Vec::new();

        for result in results {
            match result {
                Ok(Ok(report)) => reports.push(report),
                Ok(Err(e)) => errors.push(e),
                Err(e) => {
                    log::error!("Task join error: {}", e);
                    errors.push(KubeDriftError::ConfigError(format!(
                        "Internal error checking cluster: {}",
                        e
                    )));
                }
            }
        }

        if !errors.is_empty() && reports.is_empty() {
            return Err(KubeDriftError::ConfigError(format!(
                "Failed to check any clusters. Errors: {:?}",
                errors
            )));
        }

        Ok(reports)
    }

    async fn create_k8s_client(
        &self,
        cluster_config: &crate::config_loader::config::Cluster,
    ) -> Result<Box<dyn K8sClient>, KubeDriftError> {
        let cloud_provider = match cluster_config.provider.as_str() {
            "aws" => crate::types::CloudProvider::Aws,
            "gcp" => crate::types::CloudProvider::Gcp,
            "azure" => crate::types::CloudProvider::Azure,
            "on-prem" => crate::types::CloudProvider::OnPrem,
            _ => {
                return Err(KubeDriftError::ConfigError(format!(
                    "Unsupported cloud provider: {}",
                    cluster_config.provider
                )));
            }
        };

        let kubeconfig_path = cluster_config
            .kubeconfig
            .as_ref()
            .and_then(|k| k.path.as_ref());

        let context = cluster_config
            .kubeconfig
            .as_ref()
            .and_then(|k| k.context.as_ref());

        if matches!(cloud_provider, crate::types::CloudProvider::OnPrem) || kubeconfig_path.is_some() {
            let kubeconfig_str = kubeconfig_path.map(|p| p.to_string_lossy().to_string());
            
            let client = timeout(
                Duration::from_secs(30),
                KubeClient::new(
                    kubeconfig_str.as_deref(),
                    context.map(|s| s.as_str()),
                )
            ).await
            .map_err(|_| KubeDriftError::KubeApiError(format!(
                "Timeout creating K8s client for cluster '{}'",
                cluster_config.name
            )))??;
            
            return Ok(Box::new(client));
        }

        let credentials = cluster_config
            .credentials
            .as_ref()
            .and_then(|c| c.env_vars.clone());

        let cloud_client = CloudProviderFactory::create(
            &cloud_provider,
            cluster_config.region.as_deref().unwrap_or("us-east-1"),
            credentials,
        )?;

        timeout(
            Duration::from_secs(30),
            cloud_client.authenticate()
        ).await
        .map_err(|_| KubeDriftError::CloudProviderError(format!(
            "Timeout authenticating with cloud provider for cluster '{}'",
            cluster_config.name
        )))??;

        let kubeconfig = timeout(
            Duration::from_secs(30),
            cloud_client.get_kubeconfig(&cluster_config.name)
        ).await
        .map_err(|_| KubeDriftError::CloudProviderError(format!(
            "Timeout getting kubeconfig for cluster '{}'",
            cluster_config.name
        )))??;

        let temp_path = PathBuf::from(format!("/tmp/kube-drift/kubeconfig-{}.yaml", cluster_config.name));
        std::fs::create_dir_all(temp_path.parent().unwrap())?;
        std::fs::write(&temp_path, kubeconfig)?;

        let client = timeout(
            Duration::from_secs(30),
            KubeClient::new(
                Some(temp_path.to_string_lossy().as_ref()),
                None,
            )
        ).await
        .map_err(|_| KubeDriftError::KubeApiError(format!(
            "Timeout creating K8s client for cluster '{}'",
            cluster_config.name
        )))??;

        Ok(Box::new(client))
    }

    fn generate_report(
        &self,
        cluster_name: &str,
        expected: &[K8sResource],
        actual: &[K8sResource],
    ) -> CheckReport {
        let actual_map: HashMap<(String, String, String), &K8sResource> = actual
            .iter()
            .map(|r| {
                (
                    (format!("{:?}", r.kind), r.namespace.clone(), r.name.clone()),
                    r,
                )
            })
            .collect();

        let mut results = Vec::new();

        for exp in expected {
            let key = (
                format!("{:?}", exp.kind),
                exp.namespace.clone(),
                exp.name.clone(),
            );

            match actual_map.get(&key) {
                Some(act) => {
                    let result = self.diff_engine.compare_resources(cluster_name, exp, act);
                    results.push(result);
                }
                None => {
                    results.push(crate::types::DriftResult {
                        cluster: cluster_name.to_string(),
                        resource: exp.clone(),
                        has_drift: true,
                        differences: vec![crate::types::DriftDifference {
                            field: "resource".to_string(),
                            expected: exp.content.clone(),
                            actual: serde_json::Value::Null,
                        }],
                    });
                }
            }
        }

        let drifted_count = results.iter().filter(|r| r.has_drift).count();

        CheckReport {
            cluster: cluster_name.to_string(),
            total_resources: expected.len(),
            drifted_resources: drifted_count,
            results,
        }
    }
}

impl Clone for DriftDetector {
    fn clone(&self) -> Self {
        Self {
            config: self.config.clone(),
            diff_engine: self.diff_engine.clone(),
        }
    }
}

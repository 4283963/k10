use anyhow::Result;
use std::path::PathBuf;

use crate::config_loader::config::Config;
use crate::remediation_engine::executor::{RemediationExecutor, RemediationStrategy};
use crate::remediation_engine::notifier::Notifier;
use crate::remediation_engine::snapshot::SnapshotManager;
use crate::remediation_engine::strategies::{determine_strategy, should_remediate};
use crate::types::{CheckReport, KubeDriftError, RemediationResult};

pub struct RemediationEngine {
    config: Config,
    executor: Box<dyn RemediationExecutor>,
    notifiers: Vec<Box<dyn Notifier>>,
    snapshot_manager: Option<SnapshotManager>,
}

impl RemediationEngine {
    pub fn new(
        config: Config,
        executor: Box<dyn RemediationExecutor>,
        notifiers: Vec<Box<dyn Notifier>>,
    ) -> Self {
        Self {
            config,
            executor,
            notifiers,
            snapshot_manager: None,
        }
    }

    pub fn with_snapshot_dir(mut self, snapshot_dir: PathBuf) -> Self {
        self.snapshot_manager = Some(SnapshotManager::new().with_snapshot_dir(snapshot_dir));
        self
    }

    pub fn with_snapshot_manager(mut self, manager: SnapshotManager) -> Self {
        self.snapshot_manager = Some(manager);
        self
    }

    pub async fn remediate(
        &self,
        report: &CheckReport,
    ) -> Result<Vec<RemediationResult>, KubeDriftError> {
        let auto_apply = self.config
            .remediation
            .as_ref()
            .map(|r| r.auto_apply)
            .unwrap_or(false);

        let default_strategy = self.config
            .remediation
            .as_ref()
            .map(|r| r.strategy.clone())
            .unwrap_or_else(|| "merge".to_string());

        let dry_run = self.config
            .remediation
            .as_ref()
            .map(|r| r.dry_run)
            .unwrap_or(true);

        let create_snapshot = self.config
            .remediation
            .as_ref()
            .map(|r| r.create_snapshot)
            .unwrap_or(true);

        log::info!(
            "Starting remediation for cluster {} (auto_apply={}, strategy={}, dry_run={}, snapshot={})",
            report.cluster,
            auto_apply,
            default_strategy,
            dry_run,
            create_snapshot
        );

        if create_snapshot && !dry_run {
            if let Some(sm) = &self.snapshot_manager {
                match sm.create_snapshot_from_report(
                    &report.cluster,
                    report,
                    Some(format!(
                        "Pre-remediation snapshot - {} drifted resources",
                        report.drifted_resources
                    ).as_str()),
                ) {
                    Ok(snapshot) => {
                        match sm.save_snapshot(&snapshot) {
                            Ok(path) => {
                                log::info!(
                                    "Snapshot saved: {:?} ({} resources)",
                                    path,
                                    snapshot.resources.len()
                                );
                                println!(
                                    "💾 Snapshot saved: {} (use 'kube-drift rollback --snapshot-id {}' to revert)",
                                    path.display(),
                                    snapshot.id
                                );
                            }
                            Err(e) => {
                                log::warn!("Failed to save snapshot: {}", e);
                                eprintln!("⚠️  Warning: Failed to save pre-remediation snapshot: {}", e);
                            }
                        }
                    }
                    Err(e) => {
                        log::warn!("Failed to create snapshot: {}", e);
                        eprintln!("⚠️  Warning: Failed to create pre-remediation snapshot: {}", e);
                    }
                }
            }
        }

        let mut results = Vec::new();

        for drift in &report.results {
            let excluded = self.get_excluded_resources();
            let allowed_namespaces = self.get_allowed_namespaces();

            if !should_remediate(drift, &excluded, &allowed_namespaces) {
                continue;
            }

            let strategy = determine_strategy(drift, &default_strategy)?;

            log::info!(
                "Remediating {:?}/{}/{} with strategy: {:?}",
                drift.resource.kind,
                drift.resource.namespace,
                drift.resource.name,
                strategy
            );

            if auto_apply {
                let result = self.executor.apply_resource(&drift.resource, &strategy).await?;
                results.push(result);
            } else {
                results.push(RemediationResult {
                    cluster: report.cluster.clone(),
                    resource: drift.resource.clone(),
                    success: true,
                    message: format!(
                        "Remediation skipped (auto_apply=false). Would apply with strategy: {:?}",
                        strategy
                    ),
                });
            }
        }

        for notifier in &self.notifiers {
            if let Err(e) = notifier.notify(report).await {
                log::error!("Failed to send notification: {}", e);
            }
        }

        Ok(results)
    }

    fn get_excluded_resources(&self) -> Vec<String> {
        let mut excluded = Vec::new();

        for cluster in &self.config.clusters {
            if let Some(res) = &cluster.excluded_resources {
                excluded.extend(res.clone());
            }
        }

        excluded
    }

    fn get_allowed_namespaces(&self) -> Option<Vec<String>> {
        let mut all_namespaces = Vec::new();

        for cluster in &self.config.clusters {
            if let Some(ns) = &cluster.namespaces {
                all_namespaces.extend(ns.clone());
            }
        }

        if all_namespaces.is_empty() {
            None
        } else {
            Some(all_namespaces)
        }
    }

    pub async fn remediate_all(
        &self,
        reports: &[CheckReport],
    ) -> Result<Vec<RemediationResult>, KubeDriftError> {
        let mut all_results = Vec::new();

        for report in reports {
            let results = self.remediate(report).await?;
            all_results.extend(results);
        }

        Ok(all_results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remediation_engine::executor::{MockRemediationExecutor, RemediationStrategy};
    use crate::remediation_engine::notifier::ConsoleNotifier;
    use crate::types::{CheckReport, DriftResult, K8sResource, ResourceType};
    use serde_json::json;

    fn create_test_config() -> Config {
        Config {
            clusters: vec![],
            git: crate::config_loader::config::GitRepo {
                url: "https://github.com/example/test.git".to_string(),
                branch: "main".to_string(),
                path: std::path::PathBuf::from("k8s"),
                local_path: None,
                credentials: None,
            },
            remediation: Some(crate::config_loader::config::Remediation {
                auto_apply: true,
                strategy: "merge".to_string(),
                dry_run: true,
                create_snapshot: false,
                notify: None,
            }),
            logging: None,
        }
    }

    fn create_test_report(has_drift: bool) -> CheckReport {
        CheckReport {
            cluster: "test-cluster".to_string(),
            total_resources: 1,
            drifted_resources: if has_drift { 1 } else { 0 },
            results: vec![DriftResult {
                cluster: "test-cluster".to_string(),
                resource: K8sResource {
                    kind: ResourceType::ConfigMap,
                    name: "test-config".to_string(),
                    namespace: "default".to_string(),
                    content: json!({}),
                },
                has_drift,
                differences: if has_drift {
                    vec![crate::types::DriftDifference {
                        field: "data.key".to_string(),
                        expected: json!("expected"),
                        actual: json!("actual"),
                    }]
                } else {
                    vec![]
                },
            }],
        }
    }

    #[tokio::test]
    async fn test_remediate_with_drift() {
        let config = create_test_config();
        let executor = Box::new(MockRemediationExecutor);
        let notifiers: Vec<Box<dyn Notifier>> = vec![Box::new(ConsoleNotifier::new())];

        let engine = RemediationEngine::new(config, executor, notifiers);
        let report = create_test_report(true);

        let results = engine.remediate(&report).await.unwrap();
        assert_eq!(results.len(), 1);
        assert!(results[0].success);
    }

    #[test]
    fn test_determine_strategy_from_config() {
        let config = create_test_config();
        assert_eq!(
            config.remediation.as_ref().unwrap().strategy,
            "merge"
        );
    }

    #[test]
    fn test_snapshot_config() {
        let config = create_test_config();
        assert_eq!(
            config.remediation.as_ref().unwrap().create_snapshot,
            false
        );
    }
}

use anyhow::{Context, Result};
use git2::{self, Repository, RepositoryOpenFlags};
use serde::Deserialize;
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

use crate::types::{K8sResource, ResourceType, KubeDriftError};

pub struct GitReader {
    repo_url: String,
    branch: String,
    local_path: PathBuf,
    resources_path: PathBuf,
}

impl GitReader {
    pub fn new(repo_url: &str, branch: &str, local_path: PathBuf, resources_path: PathBuf) -> Self {
        Self {
            repo_url: repo_url.to_string(),
            branch: branch.to_string(),
            local_path,
            resources_path,
        }
    }

    pub fn clone_or_pull(&self) -> Result<(), KubeDriftError> {
        if self.local_path.exists() && self.local_path.join(".git").exists() {
            log::debug!("Pulling latest changes from {}", self.repo_url);
            let repo = Repository::open(&self.local_path)
                .map_err(|e| KubeDriftError::GitError(format!("Failed to open repository: {}", e)))?;

            let mut remote = repo.find_remote("origin")
                .map_err(|e| KubeDriftError::GitError(format!("Failed to find origin remote: {}", e)))?;

            remote.fetch(&[&self.branch], None, None)
                .map_err(|e| KubeDriftError::GitError(format!("Failed to fetch: {}", e)))?;
        } else {
            log::debug!("Cloning repository {} to {:?}", self.repo_url, self.local_path);
            std::fs::create_dir_all(&self.local_path)
                .map_err(|e| KubeDriftError::IoError(e))?;

            Repository::clone(&self.repo_url, &self.local_path)
                .map_err(|e| KubeDriftError::GitError(format!("Failed to clone repository: {}", e)))?;
        }

        Ok(())
    }

    pub fn checkout_branch(&self) -> Result<(), KubeDriftError> {
        let repo = Repository::open(&self.local_path)
            .map_err(|e| KubeDriftError::GitError(format!("Failed to open repository: {}", e)))?;

        let refname = format!("refs/heads/{}", self.branch);
        let obj = repo.revparse_single(&refname)
            .or_else(|_| repo.revparse_single(&format!("origin/{}", self.branch)))
            .map_err(|e| KubeDriftError::GitError(format!("Failed to find branch {}: {}", self.branch, e)))?;

        repo.checkout_tree(&obj, None)
            .map_err(|e| KubeDriftError::GitError(format!("Failed to checkout tree: {}", e)))?;

        Ok(())
    }

    pub fn load_resources(&self) -> Result<Vec<K8sResource>, KubeDriftError> {
        let resources_path = self.local_path.join(&self.resources_path);
        log::debug!("Loading resources from {:?}", resources_path);

        if !resources_path.exists() {
            return Err(KubeDriftError::GitError(format!(
                "Resources path does not exist: {:?}",
                resources_path
            )));
        }

        let mut resources = Vec::new();

        for entry in WalkDir::new(&resources_path)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.file_type().is_file()
                    && (e.path().extension().and_then(|s| s.to_str()) == Some("yaml")
                        || e.path().extension().and_then(|s| s.to_str()) == Some("yml"))
            })
        {
            let file_resources = self.parse_yaml_file(entry.path())?;
            resources.extend(file_resources);
        }

        log::info!("Loaded {} resources from git repository", resources.len());
        Ok(resources)
    }

    fn parse_yaml_file(&self, path: &Path) -> Result<Vec<K8sResource>, KubeDriftError> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| KubeDriftError::IoError(e))?;

        let mut resources = Vec::new();
        let documents = serde_yaml::Deserializer::from_str(&content);

        for doc in documents {
            let value = serde_yaml::Value::deserialize(doc)
                .map_err(|e| KubeDriftError::SerializationError(e))?;

            if let Some(kind) = value.get("kind").and_then(|k| k.as_str()) {
                let resource_type = match kind {
                    "ConfigMap" => ResourceType::ConfigMap,
                    "Secret" => ResourceType::Secret,
                    "Deployment" => ResourceType::Deployment,
                    _ => continue,
                };

                let name = value
                    .get("metadata")
                    .and_then(|m| m.get("name"))
                    .and_then(|n| n.as_str())
                    .unwrap_or_default()
                    .to_string();

                let namespace = value
                    .get("metadata")
                    .and_then(|m| m.get("namespace"))
                    .and_then(|n| n.as_str())
                    .unwrap_or("default")
                    .to_string();

                let json_content = serde_json::to_value(&value)
                    .map_err(|e| KubeDriftError::JsonError(e))?;

                resources.push(K8sResource {
                    kind: resource_type,
                    name,
                    namespace,
                    content: json_content,
                });
            }
        }

        Ok(resources)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_parse_yaml_file() {
        let dir = tempdir().unwrap();
        let git_reader = GitReader::new(
            "https://github.com/example/test.git",
            "main",
            dir.path().to_path_buf(),
            PathBuf::from("k8s"),
        );

        let yaml_path = dir.path().join("test.yaml");
        let yaml_content = r#"
apiVersion: v1
kind: ConfigMap
metadata:
  name: test-config
  namespace: default
data:
  key1: value1
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: test-deploy
  namespace: default
spec:
  replicas: 3
"#;
        std::fs::write(&yaml_path, yaml_content).unwrap();

        let resources = git_reader.parse_yaml_file(&yaml_path).unwrap();
        assert_eq!(resources.len(), 2);
        assert_eq!(resources[0].kind, ResourceType::ConfigMap);
        assert_eq!(resources[0].name, "test-config");
        assert_eq!(resources[1].kind, ResourceType::Deployment);
        assert_eq!(resources[1].name, "test-deploy");
    }
}

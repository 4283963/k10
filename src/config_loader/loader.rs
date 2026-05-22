use anyhow::{Context, Result};
use serde_yaml;
use std::fs;
use std::path::{Path, PathBuf};

use crate::config_loader::config::Config;

pub struct ConfigLoader {
    config_path: PathBuf,
}

impl ConfigLoader {
    pub fn new<P: AsRef<Path>>(config_path: P) -> Self {
        Self {
            config_path: config_path.as_ref().to_path_buf(),
        }
    }

    pub fn load(&self) -> Result<Config> {
        let content = fs::read_to_string(&self.config_path)
            .with_context(|| format!("Failed to read config file: {:?}", self.config_path))?;

        let config: Config = serde_yaml::from_str(&content)
            .with_context(|| format!("Failed to parse config file: {:?}", self.config_path))?;

        self.validate(&config)?;

        Ok(config)
    }

    fn validate(&self, config: &Config) -> Result<()> {
        if config.clusters.is_empty() {
            anyhow::bail!("No clusters defined in configuration");
        }

        for cluster in &config.clusters {
            if cluster.name.is_empty() {
                anyhow::bail!("Cluster name cannot be empty");
            }
            if cluster.provider.is_empty() {
                anyhow::bail!("Cluster provider cannot be empty for cluster: {}", cluster.name);
            }
        }

        if config.git.url.is_empty() {
            anyhow::bail!("Git repository URL cannot be empty");
        }

        Ok(())
    }

    pub fn get_cluster_names(&self) -> Result<Vec<String>> {
        let config = self.load()?;
        Ok(config.clusters.iter().map(|c| c.name.clone()).collect())
    }

    pub fn get_cluster(&self, name: &str) -> Result<Option<crate::config_loader::config::Cluster>> {
        let config = self.load()?;
        Ok(config.clusters.into_iter().find(|c| c.name == name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use std::fs::File;
    use std::io::Write;

    fn create_test_config(dir: &Path, content: &str) -> PathBuf {
        let config_path = dir.join("config.yaml");
        let mut file = File::create(&config_path).unwrap();
        writeln!(file, "{}", content).unwrap();
        config_path
    }

    #[test]
    fn test_load_valid_config() {
        let dir = tempdir().unwrap();
        let content = r#"
clusters:
  - name: prod-aws
    provider: aws
    region: us-east-1
    kubeconfig:
      path: ~/.kube/config
git:
  url: https://github.com/example/k8s-configs
  branch: main
  path: k8s
"#;
        let config_path = create_test_config(dir.path(), content);
        let loader = ConfigLoader::new(&config_path);
        let config = loader.load().unwrap();
        assert_eq!(config.clusters.len(), 1);
        assert_eq!(config.clusters[0].name, "prod-aws");
        assert_eq!(config.clusters[0].provider, "aws");
        assert_eq!(config.git.url, "https://github.com/example/k8s-configs");
    }

    #[test]
    fn test_load_invalid_config() {
        let dir = tempdir().unwrap();
        let content = r#"
clusters: []
git:
  url: https://github.com/example/k8s-configs
  branch: main
  path: k8s
"#;
        let config_path = create_test_config(dir.path(), content);
        let loader = ConfigLoader::new(&config_path);
        let result = loader.load();
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("No clusters defined"));
    }
}

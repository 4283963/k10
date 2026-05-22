use aes_gcm::{
    aead::{Aead, KeyInit, OsRng},
    Aes256Gcm, Nonce,
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs;
use std::path::{Path, PathBuf};
use uuid::Uuid;

use crate::types::{CheckReport, K8sResource, KubeDriftError};

const SNAPSHOT_DIR: &str = "/tmp/kube-drift/snapshots";
const SNAPSHOT_EXT: &str = ".ksnap";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub id: String,
    pub cluster: String,
    pub timestamp: DateTime<Utc>,
    pub description: String,
    pub resources: Vec<SnapshotResource>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotResource {
    pub kind: String,
    pub name: String,
    pub namespace: String,
    pub content: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotMetadata {
    pub id: String,
    pub cluster: String,
    pub timestamp: DateTime<Utc>,
    pub description: String,
    pub resource_count: usize,
    pub size_bytes: usize,
}

pub struct SnapshotManager {
    snapshot_dir: PathBuf,
    encryption_key: [u8; 32],
}

impl SnapshotManager {
    pub fn new() -> Self {
        let default_key = Self::default_key();
        Self {
            snapshot_dir: PathBuf::from(SNAPSHOT_DIR),
            encryption_key: default_key,
        }
    }

    pub fn with_snapshot_dir<P: AsRef<Path>>(mut self, dir: P) -> Self {
        self.snapshot_dir = dir.as_ref().to_path_buf();
        self
    }

    pub fn with_encryption_key(mut self, key: &[u8; 32]) -> Self {
        self.encryption_key = *key;
        self
    }

    pub fn with_passphrase(mut self, passphrase: &str) -> Self {
        self.encryption_key = Self::derive_key(passphrase);
        self
    }

    fn default_key() -> [u8; 32] {
        let passphrase = std::env::var("KUBE_DRIFT_SNAPSHOT_KEY")
            .unwrap_or_else(|_| "kube-drift-default-snapshot-key-2024".to_string());
        Self::derive_key(&passphrase)
    }

    fn derive_key(passphrase: &str) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(passphrase.as_bytes());
        let result = hasher.finalize();
        let mut key = [0u8; 32];
        key.copy_from_slice(&result);
        key
    }

    pub fn create_snapshot_from_report(
        &self,
        cluster: &str,
        report: &CheckReport,
        description: Option<&str>,
    ) -> Result<Snapshot> {
        let id = Uuid::new4().to_string();
        let timestamp = Utc::now();
        let desc = description.unwrap_or("Pre-remediation snapshot");

        let resources: Vec<SnapshotResource> = report
            .results
            .iter()
            .filter(|r| r.has_drift)
            .map(|r| SnapshotResource {
                kind: format!("{:?}", r.resource.kind),
                name: r.resource.name.clone(),
                namespace: r.resource.namespace.clone(),
                content: r.resource.content.clone(),
            })
            .collect();

        let snapshot = Snapshot {
            id,
            cluster: cluster.to_string(),
            timestamp,
            description: desc.to_string(),
            resources,
        };

        Ok(snapshot)
    }

    pub fn create_snapshot_from_resources(
        &self,
        cluster: &str,
        resources: &[K8sResource],
        description: Option<&str>,
    ) -> Result<Snapshot> {
        let id = Uuid::new4().to_string();
        let timestamp = Utc::now();
        let desc = description.unwrap_or("Manual snapshot");

        let snapshot_resources: Vec<SnapshotResource> = resources
            .iter()
            .map(|r| SnapshotResource {
                kind: format!("{:?}", r.kind),
                name: r.name.clone(),
                namespace: r.namespace.clone(),
                content: r.content.clone(),
            })
            .collect();

        let snapshot = Snapshot {
            id,
            cluster: cluster.to_string(),
            timestamp,
            description: desc.to_string(),
            resources: snapshot_resources,
        };

        Ok(snapshot)
    }

    pub fn save_snapshot(&self, snapshot: &Snapshot) -> Result<PathBuf> {
        fs::create_dir_all(&self.snapshot_dir)
            .with_context(|| format!("Failed to create snapshot directory: {:?}", self.snapshot_dir))?;

        let serialized = serde_json::to_vec(snapshot)
            .context("Failed to serialize snapshot")?;

        let encrypted = self.encrypt(&serialized)
            .context("Failed to encrypt snapshot")?;

        let file_name = format!(
            "{}_{}{}",
            snapshot.cluster,
            snapshot.id,
            SNAPSHOT_EXT
        );
        let file_path = self.snapshot_dir.join(file_name);

        fs::write(&file_path, encrypted)
            .with_context(|| format!("Failed to write snapshot file: {:?}", file_path))?;

        log::info!("Snapshot saved: {:?}", file_path);
        Ok(file_path)
    }

    pub fn load_snapshot(&self, snapshot_id: &str) -> Result<Snapshot> {
        let file_path = self.find_snapshot_file(snapshot_id)?;
        let encrypted = fs::read(&file_path)
            .with_context(|| format!("Failed to read snapshot file: {:?}", file_path))?;

        let decrypted = self.decrypt(&encrypted)
            .context("Failed to decrypt snapshot")?;

        let snapshot: Snapshot = serde_json::from_slice(&decrypted)
            .context("Failed to deserialize snapshot")?;

        Ok(snapshot)
    }

    pub fn delete_snapshot(&self, snapshot_id: &str) -> Result<()> {
        let file_path = self.find_snapshot_file(snapshot_id)?;
        fs::remove_file(&file_path)
            .with_context(|| format!("Failed to delete snapshot file: {:?}", file_path))?;
        log::info!("Snapshot deleted: {:?}", file_path);
        Ok(())
    }

    pub fn list_snapshots(&self, cluster_filter: Option<&str>) -> Result<Vec<SnapshotMetadata>> {
        let mut snapshots = Vec::new();

        if !self.snapshot_dir.exists() {
            return Ok(snapshots);
        }

        for entry in fs::read_dir(&self.snapshot_dir)
            .with_context(|| format!("Failed to read snapshot directory: {:?}", self.snapshot_dir))?
        {
            let entry = entry?;
            let path = entry.path();

            if path.extension().and_then(|e| e.to_str()) != Some(SNAPSHOT_EXT.trim_start_matches('.')) {
                continue;
            }

            if let Ok(encrypted) = fs::read(&path) {
                if let Ok(decrypted) = self.decrypt(&encrypted) {
                    if let Ok(snapshot) = serde_json::from_slice::<Snapshot>(&decrypted) {
                        if let Some(cluster) = cluster_filter {
                            if snapshot.cluster != cluster {
                                continue;
                            }
                        }

                        let metadata = SnapshotMetadata {
                            id: snapshot.id,
                            cluster: snapshot.cluster,
                            timestamp: snapshot.timestamp,
                            description: snapshot.description,
                            resource_count: snapshot.resources.len(),
                            size_bytes: encrypted.len(),
                        };
                        snapshots.push(metadata);
                    }
                }
            }
        }

        snapshots.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));
        Ok(snapshots)
    }

    fn find_snapshot_file(&self, snapshot_id: &str) -> Result<PathBuf> {
        if !self.snapshot_dir.exists() {
            anyhow::bail!("Snapshot directory does not exist: {:?}", self.snapshot_dir);
        }

        for entry in fs::read_dir(&self.snapshot_dir)
            .with_context(|| format!("Failed to read snapshot directory: {:?}", self.snapshot_dir))?
        {
            let entry = entry?;
            let path = entry.path();

            if path.to_string_lossy().contains(snapshot_id) {
                return Ok(path);
            }
        }

        anyhow::bail!("Snapshot not found: {}", snapshot_id)
    }

    fn encrypt(&self, data: &[u8]) -> Result<Vec<u8>> {
        let cipher = Aes256Gcm::new_from_slice(&self.encryption_key)
            .map_err(|e| KubeDriftError::RemediationError(format!("Failed to create cipher: {}", e)))?;

        let nonce_bytes = Aes256Gcm::generate_nonce(&mut OsRng);
        let nonce = Nonce::from_slice(&nonce_bytes);

        let ciphertext = cipher
            .encrypt(nonce, data)
            .map_err(|e| KubeDriftError::RemediationError(format!("Encryption failed: {}", e)))?;

        let mut result = Vec::with_capacity(nonce_bytes.len() + ciphertext.len());
        result.extend_from_slice(&nonce_bytes);
        result.extend_from_slice(&ciphertext);

        Ok(result)
    }

    fn decrypt(&self, data: &[u8]) -> Result<Vec<u8>> {
        if data.len() < 12 {
            anyhow::bail!("Encrypted data too short");
        }

        let (nonce_bytes, ciphertext) = data.split_at(12);
        let nonce = Nonce::from_slice(nonce_bytes);

        let cipher = Aes256Gcm::new_from_slice(&self.encryption_key)
            .map_err(|e| KubeDriftError::RemediationError(format!("Failed to create cipher: {}", e)))?;

        let plaintext = cipher
            .decrypt(nonce, ciphertext)
            .map_err(|e| KubeDriftError::RemediationError(format!(
                "Decryption failed (wrong key or corrupted file): {}", e
            )))?;

        Ok(plaintext)
    }
}

impl Default for SnapshotManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn create_test_snapshot() -> Snapshot {
        Snapshot {
            id: "test-id-123".to_string(),
            cluster: "test-cluster".to_string(),
            timestamp: Utc::now(),
            description: "Test snapshot".to_string(),
            resources: vec![
                SnapshotResource {
                    kind: "ConfigMap".to_string(),
                    name: "test-config".to_string(),
                    namespace: "default".to_string(),
                    content: serde_json::json!({"data": {"key": "value"}}),
                },
            ],
        }
    }

    #[test]
    fn test_encrypt_decrypt() {
        let manager = SnapshotManager::new().with_passphrase("test-key");
        let data = b"Hello, world!";
        let encrypted = manager.encrypt(data).unwrap();
        let decrypted = manager.decrypt(&encrypted).unwrap();
        assert_eq!(data, decrypted.as_slice());
    }

    #[test]
    fn test_save_and_load_snapshot() {
        let dir = tempdir().unwrap();
        let manager = SnapshotManager::new()
            .with_snapshot_dir(dir.path())
            .with_passphrase("test-key");

        let snapshot = create_test_snapshot();
        let path = manager.save_snapshot(&snapshot).unwrap();
        assert!(path.exists());

        let loaded = manager.load_snapshot("test-id-123").unwrap();
        assert_eq!(loaded.id, snapshot.id);
        assert_eq!(loaded.cluster, snapshot.cluster);
        assert_eq!(loaded.resources.len(), 1);
    }

    #[test]
    fn test_list_snapshots() {
        let dir = tempdir().unwrap();
        let manager = SnapshotManager::new()
            .with_snapshot_dir(dir.path())
            .with_passphrase("test-key");

        let snapshot = create_test_snapshot();
        manager.save_snapshot(&snapshot).unwrap();

        let snapshots = manager.list_snapshots(None).unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].id, "test-id-123");
    }

    #[test]
    fn test_delete_snapshot() {
        let dir = tempdir().unwrap();
        let manager = SnapshotManager::new()
            .with_snapshot_dir(dir.path())
            .with_passphrase("test-key");

        let snapshot = create_test_snapshot();
        manager.save_snapshot(&snapshot).unwrap();

        manager.delete_snapshot("test-id-123").unwrap();

        let snapshots = manager.list_snapshots(None).unwrap();
        assert!(snapshots.is_empty());
    }
}

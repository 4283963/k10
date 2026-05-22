use serde_json::Value;
use std::collections::HashSet;

use crate::types::{DriftDifference, DriftResult, K8sResource};

pub struct DiffEngine {
    ignore_fields: HashSet<String>,
}

impl DiffEngine {
    pub fn new() -> Self {
        let mut ignore_fields = HashSet::new();
        ignore_fields.insert("metadata.uid".to_string());
        ignore_fields.insert("metadata.resourceVersion".to_string());
        ignore_fields.insert("metadata.generation".to_string());
        ignore_fields.insert("metadata.creationTimestamp".to_string());
        ignore_fields.insert("metadata.managedFields".to_string());
        ignore_fields.insert("status".to_string());
        ignore_fields.insert("metadata.annotations.kubectl.kubernetes.io/last-applied-configuration".to_string());

        Self { ignore_fields }
    }

    pub fn with_ignore_fields(mut self, fields: Vec<String>) -> Self {
        for field in fields {
            self.ignore_fields.insert(field);
        }
        self
    }

    pub fn compare_resources(
        &self,
        cluster_name: &str,
        expected: &K8sResource,
        actual: &K8sResource,
    ) -> DriftResult {
        let mut differences = Vec::new();
        self.compare_values(
            &expected.content,
            &actual.content,
            String::new(),
            &mut differences,
        );

        let has_drift = !differences.is_empty();

        DriftResult {
            cluster: cluster_name.to_string(),
            resource: expected.clone(),
            has_drift,
            differences,
        }
    }

    pub fn find_missing_resources(
        &self,
        cluster_name: &str,
        expected: &[K8sResource],
        actual: &[K8sResource],
    ) -> Vec<DriftResult> {
        let actual_keys: HashSet<(String, String, String)> = actual
            .iter()
            .map(|r| {
                (
                    format!("{:?}", r.kind),
                    r.namespace.clone(),
                    r.name.clone(),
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

            if !actual_keys.contains(&key) {
                results.push(DriftResult {
                    cluster: cluster_name.to_string(),
                    resource: exp.clone(),
                    has_drift: true,
                    differences: vec![DriftDifference {
                        field: "resource".to_string(),
                        expected: exp.content.clone(),
                        actual: Value::Null,
                    }],
                });
            }
        }

        results
    }

    fn compare_values(
        &self,
        expected: &Value,
        actual: &Value,
        path: String,
        differences: &mut Vec<DriftDifference>,
    ) {
        if self.ignore_fields.contains(&path) {
            return;
        }

        match (expected, actual) {
            (Value::Object(exp_obj), Value::Object(act_obj)) => {
                let all_keys: HashSet<String> = exp_obj
                    .keys()
                    .chain(act_obj.keys())
                    .cloned()
                    .collect();

                for key in all_keys {
                    let new_path = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{}.{}", path, key)
                    };

                    if self.ignore_fields.contains(&new_path) {
                        continue;
                    }

                    match (exp_obj.get(&key), act_obj.get(&key)) {
                        (Some(exp_val), Some(act_val)) => {
                            self.compare_values(exp_val, act_val, new_path, differences);
                        }
                        (Some(exp_val), None) => {
                            differences.push(DriftDifference {
                                field: new_path,
                                expected: exp_val.clone(),
                                actual: Value::Null,
                            });
                        }
                        (None, Some(act_val)) => {
                            differences.push(DriftDifference {
                                field: new_path,
                                expected: Value::Null,
                                actual: act_val.clone(),
                            });
                        }
                    }
                }
            }
            (Value::Array(exp_arr), Value::Array(act_arr)) => {
                if exp_arr.len() != act_arr.len() {
                    differences.push(DriftDifference {
                        field: path.clone(),
                        expected: expected.clone(),
                        actual: actual.clone(),
                    });
                    return;
                }

                for (i, (exp_val, act_val)) in exp_arr.iter().zip(act_arr.iter()).enumerate() {
                    let new_path = format!("{}[{}]", path, i);
                    self.compare_values(exp_val, act_val, new_path, differences);
                }
            }
            _ => {
                if expected != actual {
                    differences.push(DriftDifference {
                        field: path,
                        expected: expected.clone(),
                        actual: actual.clone(),
                    });
                }
            }
        }
    }

    pub fn format_diff(&self, result: &DriftResult) -> String {
        if !result.has_drift {
            return format!(
                "✅ No drift detected for {}/{} in cluster {}",
                result.resource.namespace, result.resource.name, result.cluster
            );
        }

        let mut output = format!(
            "⚠️  Drift detected for {}/{} in cluster {}:\n",
            result.resource.namespace, result.resource.name, result.cluster
        );

        for diff in &result.differences {
            output.push_str(&format!(
                "  - {}:\n    expected: {}\n    actual:   {}\n",
                diff.field,
                self.format_value(&diff.expected),
                self.format_value(&diff.actual)
            ));
        }

        output
    }

    fn format_value(&self, value: &Value) -> String {
        match value {
            Value::Null => "null".to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => n.to_string(),
            Value::String(s) => format!("\"{}\"", s),
            Value::Array(arr) => format!("[{} items]", arr.len()),
            Value::Object(obj) => format!("{{{} keys}}", obj.len()),
        }
    }
}

impl Default for DiffEngine {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use crate::types::ResourceType;

    #[test]
    fn test_compare_resources_no_drift() {
        let engine = DiffEngine::new();

        let content = json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": "test",
                "namespace": "default"
            },
            "data": {
                "key": "value"
            }
        });

        let expected = K8sResource {
            kind: ResourceType::ConfigMap,
            name: "test".to_string(),
            namespace: "default".to_string(),
            content: content.clone(),
        };

        let actual = K8sResource {
            kind: ResourceType::ConfigMap,
            name: "test".to_string(),
            namespace: "default".to_string(),
            content,
        };

        let result = engine.compare_resources("test-cluster", &expected, &actual);
        assert!(!result.has_drift);
    }

    #[test]
    fn test_compare_resources_with_drift() {
        let engine = DiffEngine::new();

        let expected = K8sResource {
            kind: ResourceType::ConfigMap,
            name: "test".to_string(),
            namespace: "default".to_string(),
            content: json!({
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": "test",
                    "namespace": "default"
                },
                "data": {
                    "key": "expected-value"
                }
            }),
        };

        let actual = K8sResource {
            kind: ResourceType::ConfigMap,
            name: "test".to_string(),
            namespace: "default".to_string(),
            content: json!({
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": "test",
                    "namespace": "default"
                },
                "data": {
                    "key": "actual-value"
                }
            }),
        };

        let result = engine.compare_resources("test-cluster", &expected, &actual);
        assert!(result.has_drift);
        assert_eq!(result.differences.len(), 1);
        assert_eq!(result.differences[0].field, "data.key");
    }

    #[test]
    fn test_ignore_metadata_fields() {
        let engine = DiffEngine::new();

        let expected = K8sResource {
            kind: ResourceType::ConfigMap,
            name: "test".to_string(),
            namespace: "default".to_string(),
            content: json!({
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": "test",
                    "namespace": "default",
                    "uid": "uid-123",
                    "resourceVersion": "1"
                }
            }),
        };

        let actual = K8sResource {
            kind: ResourceType::ConfigMap,
            name: "test".to_string(),
            namespace: "default".to_string(),
            content: json!({
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": "test",
                    "namespace": "default",
                    "uid": "uid-456",
                    "resourceVersion": "2"
                }
            }),
        };

        let result = engine.compare_resources("test-cluster", &expected, &actual);
        assert!(!result.has_drift);
    }
}

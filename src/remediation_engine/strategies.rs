use crate::types::{DriftResult, KubeDriftError};

pub fn determine_strategy(
    drift: &DriftResult,
    default_strategy: &str,
) -> Result<crate::remediation_engine::executor::RemediationStrategy, KubeDriftError> {
    let strategy_str = if drift.differences.iter().any(|d| d.field == "resource") {
        "replace"
    } else if drift.differences.len() > 5 {
        "replace"
    } else {
        default_strategy
    };

    crate::remediation_engine::executor::RemediationStrategy::from_str(strategy_str)
        .ok_or_else(|| KubeDriftError::RemediationError(format!(
            "Invalid remediation strategy: {}",
            strategy_str
        )))
}

pub fn should_remediate(
    drift: &DriftResult,
    excluded_resources: &[String],
    allowed_namespaces: &Option<Vec<String>>,
) -> bool {
    if !drift.has_drift {
        return false;
    }

    let resource_key = format!(
        "{:?}/{}/{}",
        drift.resource.kind, drift.resource.namespace, drift.resource.name
    );

    if excluded_resources.contains(&resource_key) {
        return false;
    }

    if let Some(allowed) = allowed_namespaces {
        if !allowed.contains(&drift.resource.namespace) {
            return false;
        }
    }

    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{K8sResource, ResourceType};
    use serde_json::json;

    fn create_test_drift(has_drift: bool, field: &str) -> DriftResult {
        DriftResult {
            cluster: "test".to_string(),
            resource: K8sResource {
                kind: ResourceType::ConfigMap,
                name: "test-config".to_string(),
                namespace: "default".to_string(),
                content: json!({}),
            },
            has_drift,
            differences: vec![crate::types::DriftDifference {
                field: field.to_string(),
                expected: json!("expected"),
                actual: json!("actual"),
            }],
        }
    }

    #[test]
    fn test_determine_strategy() {
        let drift = create_test_drift(true, "data.key");
        let strategy = determine_strategy(&drift, "merge").unwrap();
        assert_eq!(strategy, crate::remediation_engine::executor::RemediationStrategy::Merge);
    }

    #[test]
    fn test_should_remediate() {
        let drift = create_test_drift(true, "data.key");
        assert!(should_remediate(&drift, &[], &None));

        let excluded = vec!["ConfigMap/default/test-config".to_string()];
        assert!(!should_remediate(&drift, &excluded, &None));

        let allowed = Some(vec!["production".to_string()]);
        assert!(!should_remediate(&drift, &[], &allowed));
    }
}

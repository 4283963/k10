use anyhow::Result;
use async_trait::async_trait;
use reqwest;
use serde::Serialize;

use crate::types::{CheckReport, KubeDriftError};

#[async_trait]
pub trait Notifier: Send + Sync {
    async fn notify(&self, report: &CheckReport) -> Result<(), KubeDriftError>;
}

#[derive(Serialize)]
struct SlackMessage {
    text: String,
}

pub struct SlackNotifier {
    webhook_url: String,
}

impl SlackNotifier {
    pub fn new(webhook_url: &str) -> Self {
        Self {
            webhook_url: webhook_url.to_string(),
        }
    }

    fn format_message(&self, report: &CheckReport) -> String {
        let drift_icon = if report.drifted_resources > 0 { "⚠️" } else { "✅" };
        let mut message = format!(
            "{} *Kube Drift Report - {}*\n\n",
            drift_icon, report.cluster
        );

        message.push_str(&format!(
            "Total Resources: {}\n",
            report.total_resources
        ));
        message.push_str(&format!(
            "Drifted Resources: {}\n\n",
            report.drifted_resources
        ));

        for result in &report.results {
            if result.has_drift {
                message.push_str(&format!(
                    "• *{:?}/{}/{}* - {} differences\n",
                    result.resource.kind,
                    result.resource.namespace,
                    result.resource.name,
                    result.differences.len()
                ));
            }
        }

        message
    }
}

#[async_trait]
impl Notifier for SlackNotifier {
    async fn notify(&self, report: &CheckReport) -> Result<(), KubeDriftError> {
        let message = self.format_message(report);

        let slack_msg = SlackMessage { text: message };

        let client = reqwest::Client::new();
        let response = client
            .post(&self.webhook_url)
            .json(&slack_msg)
            .send()
            .await
            .map_err(|e| KubeDriftError::RemediationError(format!("Failed to send Slack notification: {}", e)))?;

        if !response.status().is_success() {
            return Err(KubeDriftError::RemediationError(format!(
                "Slack notification failed with status: {}",
                response.status()
            )));
        }

        Ok(())
    }
}

pub struct ConsoleNotifier;

impl ConsoleNotifier {
    pub fn new() -> Self {
        Self
    }

    fn format_message(&self, report: &CheckReport) -> String {
        let drift_icon = if report.drifted_resources > 0 { "⚠️" } else { "✅" };
        let mut message = format!(
            "{} Kube Drift Report - {}\n",
            drift_icon, report.cluster
        );
        message.push_str(&"=".repeat(50));
        message.push_str("\n\n");

        message.push_str(&format!(
            "Total Resources: {}\n",
            report.total_resources
        ));
        message.push_str(&format!(
            "Drifted Resources: {}\n\n",
            report.drifted_resources
        ));

        for result in &report.results {
            if result.has_drift {
                message.push_str(&format!(
                    "⚠️  Drift in {:?}/{}/{}:\n",
                    result.resource.kind,
                    result.resource.namespace,
                    result.resource.name
                ));
                for diff in &result.differences {
                    message.push_str(&format!(
                        "  - {}: expected {:?}, got {:?}\n",
                        diff.field, diff.expected, diff.actual
                    ));
                }
                message.push_str("\n");
            }
        }

        message
    }
}

impl Default for ConsoleNotifier {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Notifier for ConsoleNotifier {
    async fn notify(&self, report: &CheckReport) -> Result<(), KubeDriftError> {
        println!("{}", self.format_message(report));
        Ok(())
    }
}

pub struct EmailNotifier {
    recipients: Vec<String>,
    smtp_config: Option<SmtpConfig>,
}

#[derive(Clone)]
pub struct SmtpConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
}

impl EmailNotifier {
    pub fn new(recipients: Vec<String>, smtp_config: Option<SmtpConfig>) -> Self {
        Self {
            recipients,
            smtp_config,
        }
    }

    fn format_message(&self, report: &CheckReport) -> String {
        let subject = if report.drifted_resources > 0 {
            format!("[ALERT] Drift detected in cluster {}", report.cluster)
        } else {
            format!("[OK] No drift in cluster {}", report.cluster)
        };

        let mut body = format!(
            "Kube Drift Report for cluster: {}\n\n",
            report.cluster
        );
        body.push_str(&format!(
            "Total Resources: {}\n",
            report.total_resources
        ));
        body.push_str(&format!(
            "Drifted Resources: {}\n\n",
            report.drifted_resources
        ));

        for result in &report.results {
            if result.has_drift {
                body.push_str(&format!(
                    "Drift in {:?}/{}/{}:\n",
                    result.resource.kind,
                    result.resource.namespace,
                    result.resource.name
                ));
                for diff in &result.differences {
                    body.push_str(&format!(
                        "  - {}: expected {:?}, got {:?}\n",
                        diff.field, diff.expected, diff.actual
                    ));
                }
                body.push_str("\n");
            }
        }

        format!("Subject: {}\n\n{}", subject, body)
    }
}

#[async_trait]
impl Notifier for EmailNotifier {
    async fn notify(&self, report: &CheckReport) -> Result<(), KubeDriftError> {
        let message = self.format_message(report);
        log::info!("Sending email notification to {:?}\n{}", self.recipients, message);

        if self.smtp_config.is_some() {
            log::warn!("SMTP configuration provided but actual email sending is not implemented in this version");
        }

        Ok(())
    }
}

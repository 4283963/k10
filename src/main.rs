mod types;
mod cli;
mod config_loader;
mod drift_detector;
mod remediation_engine;

use anyhow::{Context, Result};
use clap::Parser;
use env_logger::Env;
use indicatif::{ProgressBar, ProgressStyle, MultiProgress};
use std::path::PathBuf;
use std::time::Duration;

use crate::cli::{Cli, Commands, GitCommands, SnapshotCommands};
use crate::config_loader::loader::ConfigLoader;
use crate::drift_detector::detector::DriftDetector;
use crate::drift_detector::diff_engine::DiffEngine;
use crate::remediation_engine::engine::RemediationEngine;
use crate::remediation_engine::executor::K8sRemediationExecutor;
use crate::remediation_engine::notifier::{ConsoleNotifier, SlackNotifier};
use crate::remediation_engine::rollback::{
    list_snapshots, load_snapshot, RollbackEngine,
};

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    init_logging(cli.verbose);

    let config_path = cli.config.clone();

    let result = match cli.command {
        Commands::Check {
            cluster,
            namespace,
            resource,
            format,
            output,
        } => {
            handle_check(&config_path, &cluster, namespace, resource, &format, output).await
        }
        Commands::Remediate {
            cluster,
            report,
            strategy,
            dry_run,
            yes,
        } => {
            handle_remediate(&config_path, &cluster, report, strategy, dry_run, yes).await
        }
        Commands::Validate { config } => {
            let path = config.unwrap_or(config_path);
            handle_validate(&path)
        }
        Commands::List { format } => {
            handle_list(&config_path, &format)
        }
        Commands::Git { command } => {
            handle_git(&config_path, command).await
        }
        Commands::Rollback {
            snapshot_id,
            snapshot_dir,
            kubeconfig,
            context,
            dry_run,
            yes,
        } => {
            handle_rollback(&snapshot_id, &snapshot_dir, kubeconfig, context, dry_run, yes).await
        }
        Commands::Snapshot { command } => {
            handle_snapshot(command).await
        }
    };

    if let Err(e) = result {
        eprintln!("\n❌ Error: {}", e);
        eprintln!("\n💡 Tips:");
        eprintln!("  - Check your network connection");
        eprintln!("  - Verify your credentials are configured correctly");
        eprintln!("  - Make sure you have access to the Kubernetes clusters");
        eprintln!("  - Run with -v for more detailed logs");
        std::process::exit(1);
    }
}

fn init_logging(verbose: u8) {
    let log_level = match verbose {
        0 => "warn",
        1 => "info",
        2 => "debug",
        _ => "trace",
    };

    let env = Env::default()
        .filter_or("KUBE_DRIFT_LOG", log_level)
        .write_style_or("KUBE_DRIFT_LOG_STYLE", "auto");

    env_logger::init_from_env(env);
}

fn create_progress_spinner(msg: &str) -> ProgressBar {
    let spinner = ProgressBar::new_spinner();
    spinner.set_style(
        ProgressStyle::default_spinner()
            .template("{spinner:.green} {msg}")
            .unwrap()
    );
    spinner.set_message(msg.to_string());
    spinner.enable_steady_tick(Duration::from_millis(100));
    spinner
}

fn create_progress_bar(total: u64, msg: &str) -> ProgressBar {
    let pb = ProgressBar::new(total);
    pb.set_style(
        ProgressStyle::default_bar()
            .template("{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {pos}/{len} ({eta}) {msg}")
            .unwrap()
            .progress_chars("#>-")
    );
    pb.set_message(msg.to_string());
    pb
}

async fn handle_check(
    config_path: &PathBuf,
    clusters: &[String],
    _namespace: Option<Vec<String>>,
    _resource: Option<Vec<String>>,
    format: &str,
    output: Option<PathBuf>,
) -> Result<()> {
    println!("🔍 Starting drift detection...");
    println!("");

    let spinner = create_progress_spinner("Loading configuration...");
    
    let loader = ConfigLoader::new(config_path);
    let config = loader
        .load()
        .with_context(|| format!("Failed to load configuration from {:?}", config_path))?;
    
    spinner.finish_with_message("✅ Configuration loaded successfully");

    let target_clusters = if clusters.iter().any(|c| c == "all") {
        config.clusters.iter().map(|c| c.name.clone()).collect::<Vec<_>>()
    } else {
        clusters.to_vec()
    };

    println!("\n📋 Checking {} cluster(s): {:?}", target_clusters.len(), target_clusters);
    println!("");

    let mp = MultiProgress::new();
    let cluster_pb = mp.add(create_progress_bar(target_clusters.len() as u64, "Clusters checked"));

    let diff_engine = DiffEngine::new();
    let detector = DriftDetector::new(config.clone()).with_diff_engine(diff_engine);

    let reports = detector
        .check_clusters(&target_clusters)
        .await
        .with_context(|| "Failed to check clusters")?;

    cluster_pb.finish_with_message("✅ All clusters checked");

    println!("");
    
    let mut total_drifted = 0;
    let mut total_resources = 0;

    for report in &reports {
        print_report(report, format);
        total_drifted += report.drifted_resources;
        total_resources += report.total_resources;
    }

    println!("\n📊 Summary:");
    println!("  Total clusters checked: {}", reports.len());
    println!("  Total resources checked: {}", total_resources);
    println!("  Resources with drift:   {}", total_drifted);

    if let Some(output_path) = output {
        let spinner = create_progress_spinner("Saving report...");
        save_reports(&reports, format, &output_path)
            .with_context(|| format!("Failed to save report to {:?}", output_path))?;
        spinner.finish_with_message(format!("✅ Report saved to {:?}", output_path));
    }

    if total_drifted > 0 {
        println!("\n⚠️  Drift detected! Run 'kube-drift remediate' to fix.");
        std::process::exit(1);
    } else {
        println!("\n✅ No drift detected. All clusters are in sync!");
    }

    Ok(())
}

async fn handle_remediate(
    config_path: &PathBuf,
    clusters: &[String],
    _report_path: Option<PathBuf>,
    _strategy: Option<String>,
    dry_run: bool,
    yes: bool,
) -> Result<()> {
    println!("🔧 Starting remediation...");
    if dry_run {
        println!("  (Running in dry-run mode, no changes will be made)");
    }
    println!("");

    let spinner = create_progress_spinner("Loading configuration...");
    
    let loader = ConfigLoader::new(config_path);
    let config = loader
        .load()
        .with_context(|| format!("Failed to load configuration from {:?}", config_path))?;
    
    spinner.finish_with_message("✅ Configuration loaded successfully");

    if !yes && !dry_run {
        println!("\n⚠️  This will apply configuration changes to the cluster(s).");
        print!("Continue? (y/N): ");
        
        let mut input = String::new();
        std::io::stdin()
            .read_line(&mut input)
            .context("Failed to read user input")?;
        
        if input.trim().to_lowercase() != "y" {
            println!("❌ Remediation cancelled by user");
            return Ok(());
        }
    }

    let target_clusters = if clusters.iter().any(|c| c == "all") {
        config.clusters.iter().map(|c| c.name.clone()).collect::<Vec<_>>()
    } else {
        clusters.to_vec()
    };

    println!("\n📋 Target clusters: {:?}", target_clusters);
    println!("");

    let mut notifiers: Vec<Box<dyn crate::remediation_engine::notifier::Notifier>> =
        vec![Box::new(ConsoleNotifier::new())];

    if let Some(rem) = &config.remediation {
        if let Some(notify) = &rem.notify {
            if let Some(webhook) = &notify.slack_webhook {
                notifiers.push(Box::new(SlackNotifier::new(webhook)));
            }
        }
    }

    let spinner = create_progress_spinner("Connecting to Kubernetes...");
    let executor = K8sRemediationExecutor::new(None, None, dry_run)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to create K8s executor: {}", e))?;
    spinner.finish_with_message("✅ Kubernetes connection established");

    let engine = RemediationEngine::new(config.clone(), Box::new(executor), notifiers);

    let detector = DriftDetector::new(config);
    let reports = detector
        .check_clusters(&target_clusters)
        .await
        .with_context(|| "Failed to check clusters for remediation")?;

    let results = engine
        .remediate_all(&reports)
        .await
        .map_err(|e| anyhow::anyhow!("Remediation failed: {}", e))?;

    println!("\n📝 Remediation Results:");
    println!("====================");

    let mut success_count = 0;
    let mut fail_count = 0;

    for result in results {
        if result.success {
            success_count += 1;
            println!(
                "✅ {:?}/{}/{} - {}",
                result.resource.kind,
                result.resource.namespace,
                result.resource.name,
                result.message
            );
        } else {
            fail_count += 1;
            println!(
                "❌ {:?}/{}/{} - {}",
                result.resource.kind,
                result.resource.namespace,
                result.resource.name,
                result.message
            );
        }
    }

    println!("\n📊 Summary:");
    println!("  Successful: {}", success_count);
    println!("  Failed:     {}", fail_count);

    Ok(())
}

fn handle_validate(config_path: &PathBuf) -> Result<()> {
    println!("🔍 Validating configuration...");

    let spinner = create_progress_spinner("Loading and validating...");
    
    let loader = ConfigLoader::new(config_path);
    let config = loader
        .load()
        .with_context(|| format!("Failed to load configuration from {:?}", config_path))?;
    
    spinner.finish_and_clear();

    println!("✅ Configuration is valid!");
    println!("\n📋 Configured clusters:");
    for cluster in &config.clusters {
        println!("  - {} (provider: {}, region: {:?})",
            cluster.name,
            cluster.provider,
            cluster.region.as_deref().unwrap_or("N/A")
        );
    }
    println!("\n📦 Git repository: {} (branch: {})",
        config.git.url,
        config.git.branch
    );

    if let Some(rem) = &config.remediation {
        println!("\n🔧 Remediation settings:");
        println!("  Auto-apply: {}", rem.auto_apply);
        println!("  Strategy:   {}", rem.strategy);
        println!("  Dry-run:    {}", rem.dry_run);
    }

    Ok(())
}

fn handle_list(config_path: &PathBuf, format: &str) -> Result<()> {
    println!("📋 Listing configured clusters...");

    let loader = ConfigLoader::new(config_path);
    let config = loader
        .load()
        .with_context(|| format!("Failed to load configuration from {:?}", config_path))?;

    match format {
        "json" => {
            let json = serde_json::to_string_pretty(&config.clusters)
                .context("Failed to serialize clusters to JSON")?;
            println!("{}", json);
        }
        "yaml" => {
            let yaml = serde_yaml::to_string(&config.clusters)
                .context("Failed to serialize clusters to YAML")?;
            println!("{}", yaml);
        }
        _ => {
            println!("");
            println!("{:<20} {:<10} {:<15} {:<20}", "Name", "Provider", "Region", "Namespaces");
            println!("{}", "-".repeat(70));
            for cluster in &config.clusters {
                let namespaces = cluster
                    .namespaces
                    .as_deref()
                    .map(|n| n.join(", "))
                    .unwrap_or_else(|| "all".to_string());
                println!(
                    "{:<20} {:<10} {:<15} {:<20}",
                    cluster.name,
                    cluster.provider,
                    cluster.region.as_deref().unwrap_or("N/A"),
                    namespaces
                );
            }
        }
    }

    Ok(())
}

async fn handle_git(config_path: &PathBuf, command: GitCommands) -> Result<()> {
    let loader = ConfigLoader::new(config_path);
    let config = loader
        .load()
        .with_context(|| format!("Failed to load configuration from {:?}", config_path))?;

    match command {
        GitCommands::Sync { force } => {
            println!("🔄 Syncing Git repository...");
            log::debug!("Repository: {}, force: {}", config.git.url, force);

            let local_path = config.git.local_path.clone()
                .unwrap_or_else(|| PathBuf::from("/tmp/kube-drift/repos/default"));

            if force && local_path.exists() {
                let spinner = create_progress_spinner("Removing old cache...");
                std::fs::remove_dir_all(&local_path)
                    .with_context(|| format!("Failed to remove directory: {:?}", local_path))?;
                spinner.finish_with_message("✅ Old cache removed");
            }

            let spinner = create_progress_spinner("Cloning/pulling repository...");
            let git_reader = crate::drift_detector::git_reader::GitReader::new(
                &config.git.url,
                &config.git.branch,
                local_path,
                config.git.path.clone(),
            );

            git_reader
                .clone_or_pull()
                .map_err(|e| anyhow::anyhow!("Failed to sync repository: {}", e))?;
            git_reader
                .checkout_branch()
                .map_err(|e| anyhow::anyhow!("Failed to checkout branch: {}", e))?;
            spinner.finish_with_message("✅ Git repository synced successfully");
        }
        GitCommands::Clear => {
            println!("🗑️  Clearing Git cache...");

            let local_path = config.git.local_path.clone()
                .unwrap_or_else(|| PathBuf::from("/tmp/kube-drift/repos/default"));

            if local_path.exists() {
                std::fs::remove_dir_all(&local_path)
                    .with_context(|| format!("Failed to clear cache: {:?}", local_path))?;
                println!("✅ Git cache cleared");
            } else {
                println!("ℹ️  No Git cache found at {:?}", local_path);
            }
        }
        GitCommands::Status => {
            println!("📦 Git Repository Status:");
            println!("======================");
            println!("  URL:         {}", config.git.url);
            println!("  Branch:      {}", config.git.branch);
            println!("  Path:        {:?}", config.git.path);

            let local_path = config.git.local_path.clone()
                .unwrap_or_else(|| PathBuf::from("/tmp/kube-drift/repos/default"));
            
            println!("  Local path:  {:?}", local_path);

            if local_path.exists() {
                println!("  Status:      Cached");
                if let Ok(entries) = std::fs::read_dir(&local_path) {
                    let count = entries.count();
                    println!("  Contents:    {} items", count);
                }
            } else {
                println!("  Status:      Not cached");
            }
        }
    }

    Ok(())
}

fn print_report(report: &crate::types::CheckReport, format: &str) {
    match format {
        "json" => {
            if let Ok(json) = serde_json::to_string_pretty(report) {
                println!("{}", json);
            }
        }
        "yaml" => {
            if let Ok(yaml) = serde_yaml::to_string(report) {
                println!("{}", yaml);
            }
        }
        "table" => {
            println!("\n📋 Drift Report for cluster: {}", report.cluster);
            println!("{}", "=".repeat(60));
            println!("{:<40} {:<10} {:<10}", "Resource", "Namespace", "Status");
            println!("{}", "-".repeat(60));
            for result in &report.results {
                let status = if result.has_drift { "DRIFTED" } else { "OK" };
                let status_display = if result.has_drift {
                    format!("⚠️  {}", status)
                } else {
                    format!("✅ {}", status)
                };
                println!(
                    "{:<40} {:<10} {:<10}",
                    format!("{:?}/{}", result.resource.kind, result.resource.name),
                    result.resource.namespace,
                    status_display
                );
            }
            println!("\nTotal: {}, Drifted: {}", report.total_resources, report.drifted_resources);
        }
        _ => {
            println!("\n📋 Drift Report for cluster: {}", report.cluster);
            println!("{}", "=".repeat(60));

            if report.results.is_empty() {
                println!("  ⚠️  No resources found or check failed");
                return;
            }

            let drifted: Vec<_> = report.results.iter().filter(|r| r.has_drift).collect();
            
            if drifted.is_empty() {
                println!("  ✅ All {} resources are in sync!", report.total_resources);
            } else {
                println!("  ⚠️  Found {} drifted resource(s):\n", drifted.len());
                for result in &drifted {
                    println!("  • {:?}/{}/{}",
                        result.resource.kind,
                        result.resource.namespace,
                        result.resource.name
                    );
                    for diff in &result.differences {
                        println!("    - {}:", diff.field);
                        println!("      expected: {:?}", diff.expected);
                        println!("      actual:   {:?}", diff.actual);
                    }
                    println!("");
                }
            }

            println!("  Summary: {}/{} resources in sync",
                report.total_resources - report.drifted_resources,
                report.total_resources
            );
        }
    }
}

fn save_reports(
    reports: &[crate::types::CheckReport],
    format: &str,
    output_path: &PathBuf,
) -> Result<()> {
    let content = match format {
        "json" => serde_json::to_string_pretty(reports)
            .context("Failed to serialize reports to JSON")?,
        "yaml" => serde_yaml::to_string(reports)
            .context("Failed to serialize reports to YAML")?,
        _ => {
            let mut text = String::new();
            for report in reports {
                text.push_str(&format!("Drift Report for cluster: {}\n", report.cluster));
                text.push_str(&format!("Total: {}, Drifted: {}\n\n",
                    report.total_resources,
                    report.drifted_resources
                ));
            }
            text
        }
    };

    if let Some(parent) = output_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create directory: {:?}", parent))?;
        }
    }

    std::fs::write(output_path, content)
        .with_context(|| format!("Failed to write report to {:?}", output_path))?;

    Ok(())
}

async fn handle_rollback(
    snapshot_id: &str,
    snapshot_dir: &PathBuf,
    kubeconfig: Option<PathBuf>,
    context: Option<String>,
    dry_run: bool,
    yes: bool,
) -> Result<()> {
    println!("🔄 Rollback Configuration");
    println!("========================");

    let spinner = create_progress_spinner("Loading snapshot...");

    let snapshot = load_snapshot(snapshot_id, Some(snapshot_dir.clone()))
        .with_context(|| format!("Failed to load snapshot: {}", snapshot_id))?;

    spinner.finish_with_message(format!("✅ Snapshot loaded: {}", snapshot.id));

    println!("\n📋 Snapshot Details:");
    println!("   ID:          {}", snapshot.id);
    println!("   Cluster:     {}", snapshot.cluster);
    println!("   Created:     {}", snapshot.timestamp);
    println!("   Description: {}", snapshot.description);
    println!("   Resources:   {}", snapshot.resources.len());

    println!("\n📦 Resources to restore:");
    for resource in &snapshot.resources {
        println!("   - {}/{}/{}", resource.kind, resource.namespace, resource.name);
    }

    if !yes && !dry_run {
        println!("\n⚠️  This will restore resources to their state at snapshot creation time.");
        print!("Continue? (y/N): ");

        let mut input = String::new();
        std::io::stdin()
            .read_line(&mut input)
            .context("Failed to read user input")?;

        if input.trim().to_lowercase() != "y" {
            println!("❌ Rollback cancelled by user");
            return Ok(());
        }
    }

    println!("\n🔄 Starting rollback...");
    if dry_run {
        println!("   (Running in dry-run mode, no changes will be made)");
    }

    let spinner = create_progress_spinner("Connecting to Kubernetes...");

    let engine = RollbackEngine::new(
        kubeconfig.as_ref().map(|p| p.to_str().unwrap_or("")),
        context.as_deref(),
        dry_run,
    )
    .await
    .map_err(|e| anyhow::anyhow!("Failed to create rollback engine: {}", e))?;

    spinner.finish_with_message("✅ Kubernetes connection established");

    let results = engine
        .rollback_snapshot(&snapshot)
        .await
        .map_err(|e| anyhow::anyhow!("Rollback failed: {}", e))?;

    let success_count = results.iter().filter(|r| r.success).count();
    let fail_count = results.iter().filter(|r| !r.success).count();

    println!("\n📊 Rollback Results:");
    println!("====================");

    for result in &results {
        let icon = if result.success { "✅" } else { "❌" };
        println!(
            "{} {}/{}/{} - {}",
            icon,
            result.kind,
            result.namespace,
            result.resource,
            result.message
        );
    }

    println!("\n📊 Summary:");
    println!("   Successful: {}", success_count);
    println!("   Failed:     {}", fail_count);

    if fail_count > 0 {
        eprintln!("\n⚠️  Some resources failed to rollback. Check the output above for details.");
        std::process::exit(1);
    } else if dry_run {
        println!("\n✅ Dry run completed successfully. No changes were made.");
    } else {
        println!("\n✅ Rollback completed successfully!");
        println!("   All resources have been restored to their snapshot state.");
    }

    Ok(())
}

async fn handle_snapshot(command: SnapshotCommands) -> Result<()> {
    match command {
        SnapshotCommands::List {
            cluster,
            snapshot_dir,
            format,
        } => {
            println!("📋 Listing snapshots...");

            let snapshots = list_snapshots(Some(snapshot_dir), cluster.as_deref())
                .context("Failed to list snapshots")?;

            if snapshots.is_empty() {
                println!("ℹ️  No snapshots found.");
                return Ok(());
            }

            match format.as_str() {
                "json" => {
                    let json = serde_json::to_string_pretty(&snapshots)
                        .context("Failed to serialize snapshots to JSON")?;
                    println!("{}", json);
                }
                _ => {
                    println!("\n{:<40} {:<15} {:<20} {:<8} {}",
                        "ID", "Cluster", "Created", "Resources", "Description"
                    );
                    println!("{}", "-".repeat(100));

                    for snap in &snapshots {
                        let id_short = if snap.id.len() > 36 {
                            &snap.id[..36]
                        } else {
                            &snap.id
                        };
                        println!(
                            "{:<40} {:<15} {:<20} {:<8} {}",
                            id_short,
                            snap.cluster,
                            snap.timestamp.format("%Y-%m-%d %H:%M:%S"),
                            snap.resource_count,
                            snap.description
                        );
                    }
                }
            }

            println!("\nTotal: {} snapshot(s)", snapshots.len());
        }

        SnapshotCommands::Show {
            snapshot_id,
            snapshot_dir,
        } => {
            println!("📋 Snapshot Details");
            println!("===================");

            let snapshot = load_snapshot(&snapshot_id, Some(snapshot_dir))
                .with_context(|| format!("Failed to load snapshot: {}", snapshot_id))?;

            println!("\n   ID:          {}", snapshot.id);
            println!("   Cluster:     {}", snapshot.cluster);
            println!("   Created:     {}", snapshot.timestamp);
            println!("   Description: {}", snapshot.description);
            println!("   Resources:   {}", snapshot.resources.len());

            println!("\n📦 Resources:");
            for resource in &snapshot.resources {
                println!("   - {}/{}/{}", resource.kind, resource.namespace, resource.name);
            }

            println!("\n🔍 Resource Content (first resource):");
            if let Some(resource) = snapshot.resources.first() {
                let content = serde_json::to_string_pretty(&resource.content)
                    .unwrap_or_else(|_| "Failed to serialize content".to_string());
                println!("{}", content);
            }
        }

        SnapshotCommands::Delete {
            snapshot_id,
            snapshot_dir,
            yes,
        } => {
            println!("🗑️  Deleting snapshot: {}", snapshot_id);

            let snapshot = load_snapshot(&snapshot_id, Some(snapshot_dir.clone()))
                .with_context(|| format!("Failed to load snapshot: {}", snapshot_id))?;

            println!("\n📋 Snapshot to delete:");
            println!("   ID:          {}", snapshot.id);
            println!("   Cluster:     {}", snapshot.cluster);
            println!("   Created:     {}", snapshot.timestamp);
            println!("   Resources:   {}", snapshot.resources.len());

            if !yes {
                print!("\nAre you sure you want to delete this snapshot? (y/N): ");
                let mut input = String::new();
                std::io::stdin()
                    .read_line(&mut input)
                    .context("Failed to read user input")?;

                if input.trim().to_lowercase() != "y" {
                    println!("❌ Deletion cancelled by user");
                    return Ok(());
                }
            }

            crate::remediation_engine::rollback::delete_snapshot(
                &snapshot_id,
                Some(snapshot_dir),
            )
            .with_context(|| format!("Failed to delete snapshot: {}", snapshot_id))?;

            println!("\n✅ Snapshot deleted successfully: {}", snapshot_id);
        }
    }

    Ok(())
}

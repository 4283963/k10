use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "kube-drift",
    version = "0.1.0",
    about = "Kubernetes configuration drift prevention tool for multi-cloud environments",
    long_about = "kube-drift helps detect and remediate configuration drift in Kubernetes clusters \
                  across multiple cloud providers by comparing live cluster state against Git-managed \
                  desired state configurations."
)]
pub struct Cli {
    #[arg(
        short,
        long,
        global = true,
        default_value = "./config.yaml",
        help = "Path to the configuration file"
    )]
    pub config: PathBuf,

    #[arg(
        short,
        long,
        global = true,
        help = "Enable verbose logging (-v for debug, -vv for trace)"
    )]
    pub verbose: u8,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    #[command(
        about = "Check for configuration drift in one or more clusters",
        long_about = "Compare the live state of Kubernetes resources against the desired state \
                      stored in a Git repository. Supports checking a single cluster, multiple \
                      clusters, or all configured clusters."
    )]
    Check {
        #[arg(
            short,
            long,
            help = "Cluster name(s) to check. Use 'all' to check all configured clusters. \
                   Can be specified multiple times.",
            default_value = "all"
        )]
        cluster: Vec<String>,

        #[arg(
            short,
            long,
            help = "Namespace(s) to check. If not specified, all namespaces are checked."
        )]
        namespace: Option<Vec<String>>,

        #[arg(
            short,
            long,
            help = "Resource type(s) to check (ConfigMap, Secret, Deployment). \
                   If not specified, all resource types are checked."
        )]
        resource: Option<Vec<String>>,

        #[arg(
            long,
            help = "Output format (json, yaml, table, text)",
            default_value = "text"
        )]
        format: String,

        #[arg(
            long,
            help = "Path to write the check report output"
        )]
        output: Option<PathBuf>,
    },

    #[command(
        about = "Apply remediation for detected drift",
        long_about = "Apply the desired configuration to resources that have drifted. \
                      Use --dry-run to preview changes without actually applying them."
    )]
    Remediate {
        #[arg(
            short,
            long,
            help = "Cluster name(s) to remediate. Use 'all' to remediate all configured clusters.",
            default_value = "all"
        )]
        cluster: Vec<String>,

        #[arg(
            short,
            long,
            help = "Path to a previously generated check report file"
        )]
        report: Option<PathBuf>,

        #[arg(
            long,
            help = "Remediation strategy (replace, merge, annotate). \
                   Overrides the configured strategy."
        )]
        strategy: Option<String>,

        #[arg(
            long,
            help = "Perform a dry run without making any changes"
        )]
        dry_run: bool,

        #[arg(
            long,
            help = "Auto-approve remediation without confirmation"
        )]
        yes: bool,
    },

    #[command(
        about = "Validate the configuration file",
        long_about = "Validate the kube-drift configuration file for syntax errors and \
                      missing required fields."
    )]
    Validate {
        #[arg(
            short,
            long,
            help = "Path to the configuration file to validate"
        )]
        config: Option<PathBuf>,
    },

    #[command(
        about = "List configured clusters",
        long_about = "Display a list of all clusters configured in the configuration file."
    )]
    List {
        #[arg(
            long,
            help = "Output format (json, yaml, table, text)",
            default_value = "text"
        )]
        format: String,
    },

    #[command(
        about = "Manage the Git repository cache",
        long_about = "Commands to manage the local Git repository cache used for \
                      desired state comparison."
    )]
    Git {
        #[command(subcommand)]
        command: GitCommands,
    },

    #[command(
        about = "Rollback resources to a previous snapshot",
        long_about = "Rollback Kubernetes resources to their state captured in a \
                      previous snapshot. Use --snapshot-id to specify which \
                      snapshot to restore from."
    )]
    Rollback {
        #[arg(
            long,
            help = "Snapshot ID to rollback to"
        )]
        snapshot_id: String,

        #[arg(
            long,
            help = "Path to the snapshot directory",
            default_value = "/tmp/kube-drift/snapshots"
        )]
        snapshot_dir: PathBuf,

        #[arg(
            long,
            help = "Path to kubeconfig file"
        )]
        kubeconfig: Option<PathBuf>,

        #[arg(
            long,
            help = "Kubernetes context to use"
        )]
        context: Option<String>,

        #[arg(
            long,
            help = "Perform a dry run without making any changes"
        )]
        dry_run: bool,

        #[arg(
            long,
            help = "Skip confirmation prompt"
        )]
        yes: bool,
    },

    #[command(
        about = "Manage configuration snapshots",
        long_about = "List, view, and delete configuration snapshots. Snapshots \
                      are automatically created before remediation and can be \
                      used to rollback to previous states."
    )]
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommands,
    },
}

#[derive(Subcommand, Debug)]
pub enum SnapshotCommands {
    #[command(about = "List all snapshots")]
    List {
        #[arg(long, help = "Filter snapshots by cluster name")]
        cluster: Option<String>,

        #[arg(long, help = "Path to the snapshot directory", default_value = "/tmp/kube-drift/snapshots")]
        snapshot_dir: PathBuf,

        #[arg(long, help = "Output format (json, table, text)", default_value = "text")]
        format: String,
    },

    #[command(about = "Show details of a specific snapshot")]
    Show {
        #[arg(long, help = "Snapshot ID to display")]
        snapshot_id: String,

        #[arg(long, help = "Path to the snapshot directory", default_value = "/tmp/kube-drift/snapshots")]
        snapshot_dir: PathBuf,
    },

    #[command(about = "Delete a specific snapshot")]
    Delete {
        #[arg(long, help = "Snapshot ID to delete")]
        snapshot_id: String,

        #[arg(long, help = "Path to the snapshot directory", default_value = "/tmp/kube-drift/snapshots")]
        snapshot_dir: PathBuf,

        #[arg(long, help = "Skip confirmation prompt")]
        yes: bool,
    },
}

#[derive(Subcommand, Debug)]
pub enum GitCommands {
    #[command(about = "Clone or update the Git repository cache")]
    Sync {
        #[arg(long, help = "Force a fresh clone of the repository")]
        force: bool,
    },

    #[command(about = "Clear the Git repository cache")]
    Clear,

    #[command(about = "Show information about the cached Git repository")]
    Status,
}

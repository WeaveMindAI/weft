//! `weft-runtime`: see the crate docs (`lib.rs`).

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::Layer as _;

#[derive(Debug, Parser)]
#[command(name = "weft-runtime", version)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the install's roles: every role placed on the machine, or with
    /// `--role` the one serverless role this process is.
    Serve {
        /// The install config.
        #[arg(long, env = "WEFT_CONFIG")]
        config: PathBuf,
        /// Run only this role, placed in a process of its own.
        #[arg(long)]
        role: Option<String>,
        /// Write the log to this file, rolled over at a bounded size,
        /// instead of stdout.
        #[arg(long)]
        log: Option<PathBuf>,
    },
    /// Say where the install's database (`WEFT_DATABASE_URL`, as the roles
    /// boot on it) stands against this weft's schema history: `empty`,
    /// `current`, `older` (built before the history last restarted, which
    /// no boot carries forward) or `newer`. Fails on the last two, the ones
    /// a boot refuses. The install workflow runs it before it deploys
    /// anything.
    DatabaseHistory {
        /// On an older database only: wipe weft's schema (every project's
        /// run history, versions and stored connections) and build this
        /// weft's in its place, then exit. Any other database is refused
        /// and left as it is. Needs `--config`: what weft started for the
        /// projects is listed from the install's platform first.
        #[arg(long)]
        wipe_older: bool,
        /// The install config, for `--wipe-older`.
        #[arg(long, env = "WEFT_CONFIG")]
        config: Option<PathBuf>,
        /// With `--wipe-older`: what to do with the workers and infra weft
        /// started for the projects the wipe forgets. Left out, a person
        /// at a terminal is asked; with no terminal, they are listed with
        /// a code and nothing is wiped.
        // SYNC: --leftovers, its values and --seen <-> crates/weft-runtime/src/reset.rs (Leftovers)
        #[arg(long, value_enum, requires = "wipe_older")]
        leftovers: Option<weft_runtime::reset::Leftovers>,
        /// With `--leftovers`: the code of the list you read, which a
        /// listing prints. The decision counts only while what is there
        /// is still that list.
        #[arg(long, requires = "leftovers")]
        seen: Option<String>,
    },
    /// The agent beside an infra unit.
    UnitAgent {
        #[command(subcommand)]
        command: AgentCommand,
    },
}

#[derive(Debug, Subcommand)]
enum AgentCommand {
    /// Hold the unit's network and answer its checks.
    Serve,
    /// Hand these directories to group `gid` (a unit's `fsGroup`).
    Own { gid: u32, paths: Vec<PathBuf> },
    /// Run the unit this cloud machine was given, and answer about it.
    Host,
    /// Run a process unit's process, started again whenever it exits,
    /// until told to stop.
    // SYNC: AgentCommand::Process <-> crates/weft-platform-traits/src/unit_agent.rs (PROCESS_AGENT_COMMAND)
    Process {
        /// Where to keep how the process is doing.
        #[arg(long)]
        state: PathBuf,
        /// Where to write what it prints, stamped.
        #[arg(long)]
        log: PathBuf,
        /// The needs to meet before the process first starts
        /// (`ProcessSetup`), when it has any weft installs.
        #[arg(long)]
        setup: Option<PathBuf>,
        /// The process's command.
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
}

// jemalloc hands freed memory back to the system, as it does for every
// worker (`weft_engine::Jemalloc`): with the system allocator a daemon
// that folded a few huge records kept every peak (gigabytes, until a
// restart).
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    weft_core::net::install_crypto_provider();
    let args = Args::parse();
    let config = match &args.command {
        Command::Serve { config, .. } => Some(weft_platform_traits::InstallConfig::load(config)?),
        Command::DatabaseHistory { .. } | Command::UnitAgent { .. } => None,
    };
    // Every weft crate at info, and the database libraries' own warnings
    // (`tokio_postgres`, and `deadpool`, which also covers
    // `deadpool_postgres`), never their per-statement lines. A slow wait
    // for a connection is the pools' own to count
    // (`weft_task_store::throttle`), said once a minute. The alert line is
    // the platform's to write (`platform::alert_lines`), never the
    // ordinary log's.
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "weft=info,tokio_postgres=warn,deadpool=warn".into())
        .add_directive(format!("{}=off", weft_platform_traits::ALERT_TARGET).parse()?);
    let lines = match &args.command {
        // A local install's runtime keeps its own log, bounded; anywhere
        // else the platform collects stdout.
        Command::Serve { log: Some(path), .. } => {
            let file = weft_runtime::log_file::LogFile::open(path, weft_runtime::log_file::MAX_BYTES)?;
            tracing_subscriber::fmt::layer().with_ansi(false).with_writer(file).boxed()
        }
        // Colours only on a terminal: a platform's log collector (Cloud
        // Run's) keeps the escape codes as text.
        _ => tracing_subscriber::fmt::layer().with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout())).boxed(),
    };
    tracing_subscriber::registry()
        .with(config.as_ref().and_then(weft_runtime::platform::alert_lines))
        .with(lines.with_filter(filter))
        .init();
    match args.command {
        Command::Serve { role, .. } => {
            weft_core::time_scale::announce();
            let config = config.expect("the config of `serve` is read above");
            let role = role.as_deref().map(weft_platform_traits::CoreRole::parse).transpose().map_err(anyhow::Error::msg)?;
            let platform = config.platform.clone();
            weft_runtime::serve(config, role).await.map_err(|e| weft_runtime::schema::explain(e, &platform))
        }
        Command::DatabaseHistory { wipe_older, config, leftovers, seen } => {
            // The same variable the roles read their database from.
            // SYNC: WEFT_DATABASE_URL <-> crates/weft-platform-traits/src/config.rs (SECRET_ENV)
            let url = std::env::var("WEFT_DATABASE_URL")
                .ok()
                .filter(|url| !url.trim().is_empty())
                .ok_or_else(|| anyhow::anyhow!("WEFT_DATABASE_URL is required: the address of the database the install's roles boot on"))?;
            if wipe_older {
                let config = config.ok_or_else(|| {
                    anyhow::anyhow!(
                        "--wipe-older needs the install config (--config, or WEFT_CONFIG): before it wipes, it lists what weft started for the projects on the install's platform"
                    )
                })?;
                let config = weft_platform_traits::InstallConfig::load(&config)?;
                let found = weft_runtime::schema::wipe_older(&url, &config, leftovers, seen.as_deref(), &weft_runtime::reset::Terminal).await?;
                tracing::info!(target: "weft_runtime", "the database was {found}: wiped, and this weft's schema built in its place");
                println!("wiped");
            } else {
                let found = weft_runtime::schema::database_history(&url).await?;
                tracing::info!(target: "weft_runtime", "the database is {found} against this weft's schema history");
                println!("{found}");
            }
            Ok(())
        }
        Command::UnitAgent { command } => match command {
            AgentCommand::Serve => weft_runtime::unit_agent::serve().await,
            AgentCommand::Own { gid, paths } => weft_runtime::unit_agent::own(gid, &paths),
            AgentCommand::Host => weft_runtime::unit_agent::host().await,
            AgentCommand::Process { state, log, setup, command } => weft_runtime::unit_agent::process(&state, &log, setup.as_deref(), &command).await,
        },
    }
}

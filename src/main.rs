mod api;
mod archive;
mod auth;
mod catalog;
mod cluster;
mod delivery;
mod model;
mod pattern;
mod publish;
mod raft_snapshot;
mod raft_snapshot_io;
mod raft_storage;
mod retention;
mod store;
mod transform;

use anyhow::{Context, Result, ensure};
use axum::serve::ListenerExt;
use clap::{Parser, Subcommand};
use cluster::{Cluster, Engine};
use fs2::FileExt;
use std::{
    fs::{self, File, OpenOptions},
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
use store::Database;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    Serve {
        #[arg(long, default_value = "127.0.0.1:8700")]
        listen: SocketAddr,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        config: PathBuf,
        #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u16).range(2..=256))]
        delivery_concurrency: u16,
        #[arg(long, requires_all = ["cluster_listen","cluster_token"])]
        node_id: Option<u64>,
        #[arg(long, requires = "node_id")]
        cluster_listen: Option<SocketAddr>,
        #[arg(
            long,
            requires = "node_id",
            env = "WEENY_EVENTBRIDGE_CLUSTER_TOKEN",
            hide_env_values = true
        )]
        cluster_token: Option<String>,
        #[arg(long, default_value_t = 20_000, value_parser = clap::value_parser!(u64).range(1..))]
        snapshot_interval: u64,
        /// Keep completed history for this many days. Archive entries retain their own policy.
        #[arg(long, env = "WEENY_EVENTBRIDGE_HISTORY_RETENTION_DAYS", value_parser = clap::value_parser!(u16).range(1..=3650))]
        history_retention_days: Option<u16>,
    },
    Backup {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
    Restore {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        input: PathBuf,
    },
}

const DB_FILE: &str = "eventbridge.sqlite";

fn lock(path: &Path) -> Result<File> {
    fs::create_dir_all(path)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("eventbridge.lock"))?;
    file.try_lock_exclusive()
        .context("data directory is already in use")?;
    Ok(file)
}

fn check_identity(path: &Path, id: Option<u64>, config: &model::Config) -> Result<()> {
    let marker = path.join("identity.json");
    let expected =
        serde_json::json!({"node_id":id,"account_id":config.account_id,"region":config.region});
    if marker.is_file() {
        let actual: serde_json::Value = serde_json::from_slice(&fs::read(&marker)?)?;
        ensure!(
            expected == actual,
            "data directory belongs to a different account, region or node"
        );
    } else {
        let staging = path.join("identity.tmp");
        let mut file = File::create(&staging)?;
        serde_json::to_writer(&mut file, &expected)?;
        file.sync_all()?;
        fs::rename(staging, marker)?;
        File::open(path)?.sync_all()?;
    }
    Ok(())
}

fn set_nodelay(stream: &mut tokio::net::TcpStream) {
    if let Err(err) = stream.set_nodelay(true) {
        eprintln!("TCP_NODELAY failed: {err}");
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Action::Serve {
            listen,
            data_dir,
            config,
            delivery_concurrency,
            node_id,
            cluster_listen,
            cluster_token,
            snapshot_interval,
            history_retention_days,
        } => {
            let config: Arc<model::Config> = Arc::new(
                serde_json::from_slice(&fs::read(config)?).context("invalid EventBridge config")?,
            );
            config.validate()?;
            let _lock = lock(&data_dir)?;
            let public = tokio::net::TcpListener::bind(listen).await?;
            let internal = if let Some(addr) = cluster_listen {
                Some(tokio::net::TcpListener::bind(addr).await?)
            } else {
                None
            };
            let db = Database::open(&data_dir.join(DB_FILE))?;
            db.seed_default(&config.bus_arn("default"))?;
            if history_retention_days.is_some() {
                db.prepare_history_retention()?;
            }
            check_identity(&data_dir, node_id, &config)?;
            let _checkpoint = db.start_checkpoints(&data_dir.join(DB_FILE))?;
            let cluster = if let (Some(id), Some(token)) = (node_id, cluster_token) {
                Some(
                    Cluster::open(
                        id,
                        token,
                        db.clone(),
                        &data_dir.join(DB_FILE),
                        snapshot_interval,
                    )
                    .await?,
                )
            } else {
                None
            };
            let engine = Engine {
                db,
                cluster: cluster.clone(),
                delivery_ready: Default::default(),
            };
            let mut client = reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy()
                .connect_timeout(std::time::Duration::from_secs(2));
            if let Some(path) = &config.outbound_ca_file {
                let roots = reqwest::Certificate::from_pem_bundle(
                    &fs::read(path).context("could not read outbound CA file")?,
                )?;
                ensure!(!roots.is_empty(), "outbound CA file has no certificates");
                for root in roots {
                    client = client.add_root_certificate(root);
                }
            }
            let client = client.build()?;
            tokio::spawn(archive::run(engine.clone()));
            if let Some(days) = history_retention_days {
                tokio::spawn(retention::run(engine.clone(), days));
            }
            tokio::spawn(delivery::run(
                engine.clone(),
                config.clone(),
                client,
                delivery_concurrency.into(),
            ));
            let public = axum::serve(public.tap_io(set_nodelay), api::router(engine, config))
                .with_graceful_shutdown(shutdown());
            if let (Some(listener), Some(cluster)) = (internal, cluster) {
                let private = axum::serve(listener.tap_io(set_nodelay), cluster.router());
                tokio::select! { result = public => result?, result = private => result? }
            } else {
                public.await?;
            }
        }
        Action::Backup { data_dir, output } => {
            let path = data_dir.join(DB_FILE);
            ensure!(path.is_file(), "data directory has no EventBridge database");
            Database::open(&path)?.backup(&output)?;
        }
        Action::Restore { data_dir, input } => {
            let _lock = lock(&data_dir)?;
            let path = data_dir.join(DB_FILE);
            ensure!(
                !data_dir.join("identity.json").exists(),
                "restore requires a new data directory"
            );
            Database::open(&path)?.restore(&input)?;
        }
    }
    Ok(())
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("register SIGTERM");
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

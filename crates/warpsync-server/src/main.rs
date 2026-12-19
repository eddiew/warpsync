use std::path::PathBuf;
use std::process::ExitCode;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;
use warpsync_server::{run_server, AppConfig};

enum CliAction {
    Run { config_path: Option<PathBuf> },
    Help,
}

fn parse_args() -> Result<CliAction, String> {
    let mut args = std::env::args().skip(1);
    let mut config_path: Option<PathBuf> = None;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(CliAction::Help),
            "--config" => {
                let value = args
                    .next()
                    .ok_or_else(|| "missing path after --config".to_string())?;
                config_path = Some(PathBuf::from(value));
            }
            _ if arg.starts_with("--config=") => {
                let value = &arg["--config=".len()..];
                if value.is_empty() {
                    return Err("empty path in --config=".to_string());
                }
                config_path = Some(PathBuf::from(value));
            }
            other => {
                return Err(format!("unknown argument: {other}"));
            }
        }
    }

    Ok(CliAction::Run { config_path })
}

fn print_usage() {
    eprintln!(
        "Usage: warpsync-server [--config <path>]\n\n\
         Environment overrides:\n  \
           WARPSYNC_CONFIG               Path to JSON config file\n  \
           DATABASE_URL                  Postgres connection URL\n  \
           WARPSYNC_BIND                 Bind address (default 127.0.0.1:4040)\n  \
           WARPSYNC_JWT_SECRET           HS256 JWT secret\n  \
           WARPSYNC_JWT_PUBLIC_KEY_PEM   RS256 RSA public key PEM\n  \
           WARPSYNC_INTERNAL_SECRET      Bearer secret for /internal/* endpoints\n  \
           WARPSYNC_AUTO_MIGRATE         Run outbox schema migrations on startup (true/false)\n  \
           WARPSYNC_HA_MODE              Enable multi-node HA leader election & revocations (true/false)\n  \
           WARPSYNC_SHUTDOWN_DRAIN_MS    Graceful staggered client drain window in ms (default 0)\n  \
           WARPSYNC_LEADER_RETRY_MS      HA follower leader-election retry interval in ms (default 1000)\n  \
           WARPSYNC_CHANNELS_ENABLED     Enable multiplexed binary channels (true/false)\n  \
           WARPSYNC_YJS_ENABLED          Enable modular yrs Yjs rooms (true/false)\n  \
           WARPSYNC_YJS_SEED_URL         Webhook URL for cold-miss Yjs document seeding\n  \
           WARPSYNC_YJS_MIRROR_URL       Webhook URL for debounced Yjs mirroring\n  \
           RUST_LOG                      Tracing log filter (default info)"
    );
}

#[tokio::main]
async fn main() -> ExitCode {
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();

    let config_path = match parse_args() {
        Ok(CliAction::Help) => {
            print_usage();
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Run { config_path }) => config_path,
        Err(msg) => {
            eprintln!("error: {msg}");
            print_usage();
            return ExitCode::FAILURE;
        }
    };

    let config = match AppConfig::load(config_path.as_deref()) {
        Ok(cfg) => cfg,
        Err(err) => {
            tracing::error!(error = %err, "failed to load warpsync configuration");
            return ExitCode::FAILURE;
        }
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });

    match run_server(config, shutdown_rx).await {
        Ok(()) => {
            tracing::info!("warpsync server shut down cleanly");
            ExitCode::SUCCESS
        }
        Err(err) => {
            tracing::error!(error = %err, "warpsync server exited with error");
            ExitCode::FAILURE
        }
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        tracing::info!("received SIGINT");
                    }
                    _ = sigterm.recv() => {
                        tracing::info!("received SIGTERM");
                    }
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                tracing::info!("received SIGINT");
            }
        }
    }

    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("received SIGINT");
    }
}

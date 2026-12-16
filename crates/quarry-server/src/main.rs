//! The server's process: reads the configuration, opens the stores, and serves until the
//! system asks it to stop.

use std::process::ExitCode;

use quarry_server::app::App;
use quarry_server::config::Config;
use quarry_server::{serve, stores};
use tokio::signal::unix::{signal, SignalKind};

// The system allocator on Linux kept as much memory again as the memory cache held.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

async fn wait_for_stop() {
   let (Ok(mut terminate), Ok(mut interrupt)) = (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) else {
      eprintln!("cannot listen for signals; the server stops only when it is killed");
      return std::future::pending().await;
   };

   tokio::select! {
      _ = terminate.recv() => {}
      _ = interrupt.recv() => {}
   }
}

async fn run(config: Config) -> Result<(), String> {
   let address = config.listen_addr;
   let stores = stores::open(&config).await?;
   let listener = tokio::net::TcpListener::bind(address).await.map_err(|err| format!("cannot listen on {address}: {err}"))?;

   eprintln!("listening on {address}");
   serve(App::new(config, stores), listener, wait_for_stop()).await.map_err(|err| err.to_string())
}

fn start() -> Result<(), String> {
   let config = Config::from_env()?;

   rustls::crypto::ring::default_provider().install_default().map_err(|_| "a TLS provider is already installed".to_string())?;

   let runtime =
      tokio::runtime::Builder::new_multi_thread().worker_threads(config.threads).enable_all().build().map_err(|err| err.to_string())?;

   runtime.block_on(run(config))
}

fn main() -> ExitCode {
   match start() {
      Ok(()) => ExitCode::SUCCESS,
      Err(message) => {
         eprintln!("quarry-server: {message}");
         ExitCode::FAILURE
      }
   }
}

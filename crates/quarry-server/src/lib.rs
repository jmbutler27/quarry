//! `quarry-server`: answers Quarry searches over HTTP from whole indexes on local disk
//! (docs/server.md). It is a thin host over `quarry::engine::Engine`, and holds no search
//! logic of its own.

pub mod admission;
pub mod api;
pub mod app;
pub mod config;
pub mod errors;
pub mod keeper;
pub mod process;
pub mod records;
pub mod stores;

use std::future::Future;
use std::sync::Arc;

use axum::serve::ListenerExt;
use tokio::net::TcpListener;

use crate::app::App;

/// Serve until `stop` ends, and then stop in order: tell the load balancer, go on for
/// `drain_delay` so that it sees that, take no new connections, and wait at most
/// `shutdown_grace` for the requests in flight.
pub async fn serve(app: Arc<App>, listener: TcpListener, stop: impl Future<Output = ()> + Send + 'static) -> std::io::Result<()> {
   let (closing, closed) = tokio::sync::oneshot::channel::<()>();
   let draining = app.clone();
   let shutdown = async move {
      stop.await;
      draining.stop();
      tokio::time::sleep(draining.config.drain_delay).await;
      draining.close();

      let _ = closing.send(());
   };
   let grace = app.config.shutdown_grace;
   let give_up = async move {
      let _ = closed.await;

      tokio::time::sleep(grace).await;
   };
   let listener = listener.tap_io(|stream| {
      if let Err(err) = stream.set_nodelay(true) {
         eprintln!("cannot set TCP_NODELAY: {err}");
      }
   });

   app.start();

   tokio::select! {
      served = axum::serve(listener, api::make_router(app.clone())).with_graceful_shutdown(shutdown) => served?,
      () = give_up => eprintln!("stopped with requests still running"),
   }

   app.remove_status().await;
   app.print_metrics();
   Ok(())
}

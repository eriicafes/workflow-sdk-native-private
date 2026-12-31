//! World Remote: serves a World to another process over HTTP, and uses one
//! another process serves.
//!
//! The process that holds the World serves it with `serve`, behind the
//! `server` feature, under a base path of its choice:
//!
//! ```ignore
//! let world = local::LocalWorld::open(local::Config {
//!     executor: Some(Arc::new(remote::RemoteExecutor::new(
//!         "https://app.example.com/.well-known/workflow/v1/flow",
//!         token,
//!     ))),
//!     ..local::Config::default()
//! })?;
//! let app = axum::Router::new()
//!     .nest("/v1/workflow", remote::serve(world, remote::ServeOptions::default()));
//! ```
//!
//! A World whose workflows run in the app that uses it executes its
//! deliveries with a `RemoteExecutor`, which posts each to the app's flow
//! route.
//!
//! An app that cannot hold the World's credentials or libraries uses it
//! through a `RemoteWorld`, behind the `remote` feature, and serves its flow
//! route with `flow`:
//!
//! ```ignore
//! let client = workflow::rpc::Client::new("https://worlds.example.com/v1/workflow");
//! let config = remote::Config {
//!     public_url: Some("https://app.example.com".into()),
//!     ..remote::Config::default()
//! };
//! let world = remote::RemoteWorld::connect(client, config).await?;
//! let flow = remote::flow(world.clone(), workflow::Registry::registered());
//! // POST /.well-known/workflow/v1/flow
//! let response = flow.handle(request).await;
//! ```
//!
//! With the `server` feature too, `handler` is an axum `Router` of the app's
//! flow route and webhooks.

#[cfg(feature = "remote")]
mod events_feed;
#[cfg(feature = "server")]
mod executor;
#[cfg(feature = "remote")]
mod handler;
#[cfg(feature = "server")]
mod serve;
#[cfg(feature = "remote")]
mod stream_reader;
#[cfg(feature = "remote")]
mod stream_writer;
#[cfg(feature = "remote")]
mod world;

#[cfg(all(test, feature = "remote", feature = "server"))]
pub(crate) use events_feed::FeedRead;
#[cfg(feature = "server")]
pub use executor::{FlowUrl, RemoteExecutor};
#[cfg(all(feature = "remote", feature = "server"))]
pub use handler::handler;
#[cfg(feature = "remote")]
pub use handler::{Authorize, FlowHandler, flow, webhook};
#[cfg(feature = "server")]
pub use serve::{Middleware, ServeOptions, serve};
#[cfg(feature = "remote")]
pub use world::{Config, RemoteWorld};
#[cfg(all(test, feature = "remote", feature = "server"))]
pub(crate) use world::{End, StreamRead};

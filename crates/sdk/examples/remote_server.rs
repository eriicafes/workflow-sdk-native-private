//! A Local World in a temporary directory, served over World Remote for the
//! clients of another process.
//!
//! `SERVER_ADDR` is the address it listens on, `SERVER_FLOW_URL` the flow
//! route it posts deliveries to, and `WORKFLOW_REMOTE_TOKEN`, when set, the
//! token both sides send.
//!
//! ```sh
//! SERVER_FLOW_URL=http://127.0.0.1:3000/.well-known/workflow/v1/flow \
//!     cargo run -p workflow-sdk-rs --example remote_server --features server,remote,local
//! ```

use axum::serve::ListenerExt;
use tokio::net::TcpListener;
use workflow::worlds::local::LocalWorld;
use workflow::worlds::remote::{self, RemoteExecutor, ServeOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = std::env::var("SERVER_ADDR").unwrap_or("127.0.0.1:4100".into());
    let flow = std::env::var("SERVER_FLOW_URL")
        .unwrap_or("http://127.0.0.1:3000/.well-known/workflow/v1/flow".into());
    let token = std::env::var("WORKFLOW_REMOTE_TOKEN").ok();
    let world = LocalWorld::open_temp(RemoteExecutor::new(flow, token.clone()));
    let options = ServeOptions {
        token,
        ..ServeOptions::default()
    };
    let app = axum::Router::new().nest("/v1/workflow", remote::serve(world, options));
    let listener = TcpListener::bind(address).await?;
    println!("http://{}/v1/workflow", listener.local_addr()?);
    // As Node.js's server does, so that small frames go out at once.
    let listener = listener.tap_io(|socket| {
        let _ = socket.set_nodelay(true);
    });
    axum::serve(listener, app).await?;
    Ok(())
}

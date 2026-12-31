//! Serves one of the Rust SDK's Worlds for the Workflow SDK's e2e suite.
//!
//! By default the World's runs execute in the Workflow SDK's workbench app:
//! the World is served over World Remote, and its deliveries are posted to
//! the app's flow route at `HARNESS_REMOTE_URL`. With `HARNESS_APP=rust`
//! the Rust ports of the suite's fixtures ([`fixtures`]) run in this
//! process instead, and it also serves what the suite reads from an app:
//! the manifest and the flow route's health check.
//!
//! `HARNESS_ADDR` is the address it listens on, a free port of 127.0.0.1 by
//! default. `HARNESS_WORLD` selects the World: `local`, the default, in a
//! temporary directory, or `postgres`, in fresh schemas of the database at
//! `WORKFLOW_POSTGRES_URL` or `DATABASE_URL`. `WORKFLOW_REMOTE_TOKEN`, when
//! set, protects the World's client routes and authenticates its deliveries.
//!
//! It logs warnings and errors, or what `RUST_LOG` selects.
//!
//! It prints its World Remote URL once it listens, and stops on SIGINT or
//! SIGTERM.

// Fixtures keep their TypeScript names.
#![allow(non_snake_case)]

mod fixtures;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::response::Response;
use axum::routing::{any, get};
use axum::serve::ListenerExt;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::OnceCell;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;
use workflow::rpc;
use workflow::server::webhooks;
use workflow::worlds::local::LocalWorld;
use workflow::worlds::postgres::PostgresWorld;
use workflow::worlds::remote::{self, FlowHandler, RemoteExecutor, RemoteWorld, ServeOptions};
use workflow::worlds::{Executor, World, local, postgres};
use workflow::{Error, Registry};

/// The path the client routes are served under.
const PREFIX: &str = "/v1/workflow";

type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[tokio::main]
async fn main() -> Result<()> {
    let filter = EnvFilter::builder().with_default_directive(LevelFilter::WARN.into());
    tracing_subscriber::fmt()
        .with_env_filter(filter.from_env_lossy())
        .with_writer(std::io::stderr)
        .init();
    let address = var("HARNESS_ADDR").unwrap_or_else(|| "127.0.0.1:0".into());
    let listener = TcpListener::bind(address).await?;
    let base_url = format!("http://{}", listener.local_addr()?);
    let options = ServeOptions {
        token: var("WORKFLOW_REMOTE_TOKEN"),
        ..ServeOptions::default()
    };
    let (executor, app): (Arc<dyn Executor>, Router) = match var("HARNESS_APP").as_deref() {
        Some("rust") => {
            let app = fixtures::App::new();
            let routes = app_routes(
                app.manifest(),
                rpc::Client::new(format!("{base_url}{PREFIX}")),
                base_url.clone(),
            );
            (Arc::new(app.registry), routes)
        }
        Some(app) => return Err(format!("unknown HARNESS_APP {app:?}").into()),
        None => {
            let flow = var("HARNESS_REMOTE_URL").ok_or("HARNESS_REMOTE_URL is not set")?;
            let executor = RemoteExecutor::new(flow, options.token.clone());
            (Arc::new(executor), Router::new())
        }
    };
    match var("HARNESS_WORLD").as_deref().unwrap_or("local") {
        "local" => {
            let world = open_local(base_url.clone(), executor)?;
            let routes = app.merge(world_routes(world.clone(), options));
            serve(listener, &base_url, routes).await?;
            World::close(&world).await.map_err(|error| error.message)?;
            std::fs::remove_dir_all(world.data_dir())?;
        }
        "postgres" => {
            let schema = format!("harness_{}", unique());
            let world = open_postgres(base_url.clone(), &schema, executor).await?;
            let routes = app.merge(world_routes(world.clone(), options));
            serve(listener, &base_url, routes).await?;
            world.stop().await;
            drop_schemas(&world, &schema).await?;
            world.close().await;
        }
        world => return Err(format!("unknown HARNESS_WORLD {world:?}").into()),
    }
    Ok(())
}

/// Serves the routes until the process is told to stop.
async fn serve(listener: TcpListener, base_url: &str, routes: Router) -> Result<()> {
    println!("{base_url}{PREFIX}");
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    // As Node.js's server does, so that small frames go out at once.
    let listener = listener.tap_io(|socket| {
        let _ = socket.set_nodelay(true);
    });
    // Readers of live streams hold their connections open, so stopping
    // doesn't wait for them.
    tokio::select! {
        served = axum::serve(listener, routes) => served?,
        _ = interrupt.recv() => {}
        _ = terminate.recv() => {}
    }
    Ok(())
}

/// The routes an app serves beside its World's: the manifest the suite finds
/// workflows in, and the flow route. Its World delivers in this process, so
/// the route only answers health checks.
fn app_routes(manifest: serde_json::Value, client: rpc::Client, public_url: String) -> Router {
    // The route's World is this process's own, which can only be connected
    // to once it is served.
    let flow = Arc::new(OnceCell::<FlowHandler>::new());
    let flow_route = move |request: Request| async move {
        let connected = flow.get_or_try_init(|| async {
            let config = remote::Config {
                public_url: Some(public_url),
                ..remote::Config::default()
            };
            let world = RemoteWorld::connect(client, config).await?;
            Ok(remote::flow(world, Registry::registered()))
        });
        match connected.await {
            Ok(flow) => respond(flow, request).await,
            Err::<_, workflow::worlds::WorldError>(error) => Response::builder()
                .status(503)
                .body(Body::from(error.message))
                .expect("a valid response"),
        }
    };
    Router::new()
        .route(
            "/.well-known/workflow/v1/manifest.json",
            get(|| async { axum::Json(manifest) }),
        )
        .route("/.well-known/workflow/v1/flow", any(flow_route))
}

async fn respond(flow: &FlowHandler, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, 8 << 20).await.unwrap_or_default();
    let response = flow.handle(axum::http::Request::from_parts(parts, body));
    response.await.map(Body::from)
}

/// The routes the suite reaches a World at: its RPC and its webhooks.
fn world_routes(world: impl World + Clone, options: ServeOptions) -> Router {
    Router::new()
        .nest(PREFIX, remote::serve(world.clone(), options))
        .merge(webhooks(world))
}

fn open_local(public_url: String, executor: Arc<dyn Executor>) -> Result<LocalWorld, Error> {
    let data_dir = std::env::temp_dir().join(format!("workflow-e2e-{}", unique()));
    LocalWorld::open(local::Config {
        data_dir: Some(data_dir),
        executor: Some(executor),
        public_url: Some(public_url),
        ..local::Config::default()
    })
}

async fn open_postgres(
    public_url: String,
    schema: &str,
    executor: Arc<dyn Executor>,
) -> Result<PostgresWorld, Error> {
    PostgresWorld::open(postgres::Config {
        executor: Some(executor),
        public_url: Some(public_url),
        schema: Some(schema.to_owned()),
        graphile_schema: Some(format!("{schema}_worker")),
        ..postgres::Config::default()
    })
    .await
}

async fn drop_schemas(world: &PostgresWorld, schema: &str) -> Result<()> {
    for schema in [schema, &format!("{schema}_worker")] {
        let statement = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(world.pool())
            .await?;
    }
    Ok(())
}

/// A name no other harness on the machine has.
fn unique() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    format!(
        "{}_{}",
        std::process::id(),
        now.unwrap_or_default().as_nanos()
    )
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

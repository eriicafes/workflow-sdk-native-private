//! [`serve`]: serves a World to other processes with axum.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::middleware::{Next, from_fn};
use axum::response::Response;
use axum::routing::any;

use crate::rpc::{self, MAX_BODY};
use crate::server::buffer;
use crate::wire::delivery::has_bearer;
use crate::worlds::{BoxFuture, World};

/// Middleware around the routes of [`serve`]: takes a request and the rest
/// of the routes, and answers it or passes it on, such as a session or
/// address check.
pub type Middleware = Arc<dyn Fn(Request, Next) -> BoxFuture<'static, Response> + Send + Sync>;

/// How [`serve`] serves a World.
#[derive(Clone)]
pub struct ServeOptions {
    /// The bearer token every request must carry, by default what
    /// `WORKFLOW_REMOTE_TOKEN` holds. An empty token, the default when the
    /// variable is unset, refuses every request. `None` requires no token,
    /// which leaves the check to `middleware` or the network.
    pub token: Option<String>,
    /// Wraps the routes, inside the token check, the first outermost.
    pub middleware: Vec<Middleware>,
}

impl Default for ServeOptions {
    fn default() -> Self {
        ServeOptions {
            token: Some(rpc::token_from_env().unwrap_or_default()),
            middleware: Vec::new(),
        }
    }
}

/// Returns the routes that serve `world` to other processes over World
/// Remote, those of an [`rpc::Server`](crate::rpc::Server). Nest them under a
/// base path of the app's choice, which the clients' URL ends in:
///
/// ```ignore
/// let app = axum::Router::new()
///     .nest("/v1/workflow", workflow::worlds::remote::serve(world, options));
/// ```
///
/// Set `TCP_NODELAY` on the sockets the app accepts, such as with axum's
/// `ListenerExt::tap_io`, or the chunks of a live stream and the events of a
/// run's feed can each wait for the client to acknowledge the one before.
///
/// They execute no deliveries. They can read and change every run, so by
/// default they serve only requests that carry the token
/// `WORKFLOW_REMOTE_TOKEN` holds, and none when that is unset.
pub fn serve(world: impl World, options: ServeOptions) -> Router {
    let server = rpc::Server::new(world);
    let mut routes = Router::new()
        .route(
            "/rpc/{method}",
            any(
                |State(server): State<rpc::Server>, request: Request| async move {
                    match buffer(request, MAX_BODY).await {
                        Ok(request) => server.handle(request).await.map(Body::from),
                        Err(response) => response,
                    }
                },
            ),
        )
        .with_state(server);
    for middleware in options.middleware.into_iter().rev() {
        routes = routes.layer(from_fn(move |request: Request, next: Next| {
            middleware(request, next)
        }));
    }
    if let Some(token) = options.token {
        routes = routes.layer(from_fn(move |request: Request, next: Next| {
            let allowed = has_bearer(request.headers(), &token);
            async move {
                if allowed {
                    next.run(request).await
                } else {
                    unauthorized()
                }
            }
        }));
    }
    routes
}

/// The answer to a request without the token.
fn unauthorized() -> Response {
    Response::builder()
        .status(http::StatusCode::UNAUTHORIZED)
        .header(http::header::WWW_AUTHENTICATE, "Bearer")
        .body(Body::from("unauthorized"))
        .expect("a valid response")
}

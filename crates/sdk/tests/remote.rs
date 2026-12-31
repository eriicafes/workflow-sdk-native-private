//! The World Remote server over the testing World: the script vectors, and
//! the routes the scripts don't reach.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ciborium::value::Value;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, StreamBody};
use serde_json::Value as Json;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use workflow::rpc;
use workflow::server::{WEBHOOK_PATH, webhooks};
use workflow::worlds::local::LocalWorld;
use workflow::worlds::remote::{self, Config, Middleware, RemoteWorld, ServeOptions};
use workflow::worlds::{
    BoxFuture, Executor, HooksGetByTokenInput, Payload, Queue, QueueHandlerResult, QueueMeta,
    QueuePayload, Runtime, Storage, Streamer, StreamsCloseInput, StreamsCreateWriteSessionInput,
    StreamsGetChunksInput, StreamsGetInfoInput, StreamsWriteMultiInput, World,
    create_stream_write_session,
};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::time::Millis;

const TOKEN: &str = "secret";

#[tokio::test]
async fn script_vectors() {
    let mut count = 0;
    for vector in vectors("remoteScript") {
        let name = vector["name"].as_str().unwrap();
        let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
        let mut vars = HashMap::new();
        for (step, item) in vector["script"].as_array().unwrap().iter().enumerate() {
            let call = &item["call"];
            let method = call["method"].as_str().unwrap();
            let mut envelope = vec![
                text("method", method),
                (
                    Value::Text("rpcVersion".into()),
                    Value::Integer(call["rpcVersion"].as_i64().unwrap_or(1).into()),
                ),
            ];
            if let Some(input) = call.get("input") {
                envelope.push((Value::Text("input".into()), value(input, &vars)));
            }
            let answer = rpc(&base, Some(TOKEN), &Value::Map(envelope)).await;
            let context = format!("{name}, call {step} ({method}): {answer:?}");
            if let Some(error) = item.get("error") {
                let actual = field(&answer, "error").expect(&context);
                assert!(matches(error, actual, &mut vars), "{context}");
            } else {
                assert!(
                    field(&answer, "error").is_none_or(Value::is_null),
                    "{context}"
                );
                let output = field(&answer, "output").cloned().unwrap_or(Value::Null);
                assert!(matches(&item["output"], &output, &mut vars), "{context}");
            }
        }
        count += 1;
    }
    assert_eq!(count, 4);
}

#[tokio::test]
async fn requests_without_the_token_are_refused() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let http = reqwest::Client::new();
    let body = Vec::new();
    for token in [None, Some("wrong")] {
        let mut request = http
            .post(format!("{base}/rpc/world.spec"))
            .header("content-type", "application/cbor")
            .body(body.clone());
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), 401);
        assert_eq!(response.headers()["www-authenticate"], "Bearer");
    }
    let response = http
        .get(format!("{base}/rpc/streams.read?runId=wrun_1&name=out"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    // An empty token refuses everything, even an empty bearer.
    let base = serve(LocalWorld::open_temp(Idle), Some("")).await;
    let response = http
        .post(format!("{base}/rpc/world.spec"))
        .header("content-type", "application/cbor")
        .header("authorization", "Bearer ")
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    // By default the server requires the environment's token, and refuses
    // every request when there is none.
    let base = serve_with(LocalWorld::open_temp(Idle), ServeOptions::default()).await;
    let response = http
        .post(format!("{base}/rpc/world.spec"))
        .header("content-type", "application/cbor")
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);

    // Told to require no token, the server serves every request.
    let base = serve(LocalWorld::open_temp(Idle), None).await;
    let answer = rpc(&base, None, &Value::Map(vec![text("method", "world.spec")])).await;
    assert!(field(&answer, "output").is_some(), "{answer:?}");
}

#[tokio::test]
async fn client_middleware_decides_who_is_served() {
    let session: Middleware = Arc::new(|request, next| {
        Box::pin(async move {
            if request
                .headers()
                .get("x-session")
                .is_some_and(|value| value == "ok")
            {
                next.run(request).await
            } else {
                axum::response::Response::builder()
                    .status(403)
                    .body(axum::body::Body::empty())
                    .unwrap()
            }
        })
    });
    let options = ServeOptions {
        token: None,
        middleware: vec![session],
    };
    let base = serve_with(LocalWorld::open_temp(Idle), options).await;
    let body = Vec::new();
    let post = |session: Option<&str>| {
        let mut request = reqwest::Client::new()
            .post(format!("{base}/rpc/world.spec"))
            .header("content-type", "application/cbor")
            .body(body.clone());
        if let Some(session) = session {
            request = request.header("x-session", session);
        }
        request.send()
    };
    assert_eq!(post(None).await.unwrap().status(), 403);
    assert_eq!(post(Some("ok")).await.unwrap().status(), 200);

    // A remote World sends its headers with every request.
    let mut headers = http::HeaderMap::new();
    headers.insert("x-session", "ok".parse().unwrap());
    let client = rpc::Client::new(&base).headers(headers);
    let world = RemoteWorld::connect(client, Config::default())
        .await
        .unwrap();
    assert!(world.features().create_batch);
    assert!(connect(&base, None).await.is_err());
}

#[tokio::test]
async fn the_flow_route_serves_only_the_server() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let world = connect(&base, Some(TOKEN.into())).await.unwrap();
    let post = |authorization: Option<&str>| {
        let mut request = http::Request::post("/.well-known/workflow/v1/flow");
        if let Some(authorization) = authorization {
            request = request.header("authorization", authorization);
        }
        request.body(bytes::Bytes::from_static(b"{}")).unwrap()
    };

    // By default, a delivery must carry the World's token. One that does
    // gets as far as reading the delivery.
    let flow = remote::flow(world.clone(), Idle);
    assert_eq!(flow.handle(post(None)).await.status(), 401);
    assert_eq!(flow.handle(post(Some("Bearer wrong"))).await.status(), 401);
    let bearer = format!("Bearer {TOKEN}");
    assert_eq!(flow.handle(post(Some(&bearer))).await.status(), 400);

    // authorize decides in its place.
    let flow = remote::flow(world, Idle).authorize(|request| {
        let signed = request
            .headers()
            .get("authorization")
            .is_some_and(|value| value == "Signed");
        Box::pin(async move { signed })
    });
    assert_eq!(flow.handle(post(Some(&bearer))).await.status(), 401);
    assert_eq!(flow.handle(post(Some("Signed"))).await.status(), 400);

    // The server can't tell what the app's webhook URLs are made under.
    let unnamed = RemoteWorld::connect(rpc::Client::new(&base).token(TOKEN), Config::default())
        .await
        .unwrap();
    assert!(std::panic::catch_unwind(AssertUnwindSafe(|| remote::flow(unnamed, Idle))).is_err());

    // Without a token nothing vouches for a delivery, so none is served.
    let base = serve(LocalWorld::open_temp(Idle), None).await;
    let flow = remote::flow(connect(&base, None).await.unwrap(), Idle);
    assert_eq!(flow.handle(post(None)).await.status(), 401);
    assert_eq!(flow.handle(post(Some("Bearer "))).await.status(), 401);
}

#[tokio::test]
async fn bodies_that_are_not_cbor_are_refused() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let response = reqwest::Client::new()
        .post(format!("{base}/rpc/world.spec"))
        .header("content-type", "application/json")
        .bearer_auth(TOKEN)
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 415);
}

#[tokio::test]
async fn streams_read_through_the_stream_route() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let world = connect(&base, Some(TOKEN.into())).await.unwrap();
    let run = create_run(&base, "streams").await;
    let read = {
        let world = world.clone();
        let run = run.clone();
        tokio::spawn(async move {
            // The read waits for chunks written after it started.
            world
                .streams()
                .get_chunks(StreamsGetChunksInput {
                    run_id: RunId(run),
                    name: "out".into(),
                    cursor: None,
                    start_index: Some(1),
                    limit: None,
                    wait: Some(Millis(30_000)),
                })
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    let write = Value::Map(vec![
        text("method", "streams.writeMulti"),
        (
            Value::Text("input".into()),
            Value::Map(vec![
                text("runId", &run),
                text("name", "out"),
                (
                    Value::Text("chunks".into()),
                    Value::Array(vec![
                        Value::Bytes(b"a".to_vec()),
                        Value::Bytes(b"b".to_vec()),
                    ]),
                ),
            ]),
        ),
    ]);
    rpc(&base, Some(TOKEN), &write).await;
    let page = read.await.unwrap().unwrap();
    let chunks: Vec<_> = page
        .data
        .iter()
        .map(|c| (c.index, c.data.0.to_vec()))
        .collect();
    assert_eq!(chunks, vec![(1, b"b".to_vec())]);
    assert!(!page.done);
    let cursor = page.cursor.clone().unwrap();

    // A closed stream reads to its end.
    world
        .streams()
        .close(StreamsCloseInput {
            run_id: RunId(run.clone()),
            name: "out".into(),
        })
        .await
        .unwrap();
    let page = world
        .streams()
        .get_chunks(StreamsGetChunksInput {
            run_id: RunId(run),
            name: "out".into(),
            cursor: Some(cursor),
            start_index: None,
            limit: None,
            wait: Some(Millis(5000)),
        })
        .await
        .unwrap();
    assert!(page.data.is_empty());
    assert!(page.done);
}

#[tokio::test]
async fn stream_reads_answer_on_http_types() {
    let world = LocalWorld::open_temp(Idle);
    let base = serve(world.clone(), Some(TOKEN)).await;
    let run = create_run(&base, "streams").await;
    let server = rpc::Server::new(world.clone());
    let get = |query: String| {
        http::Request::get(format!("/any/base/rpc/{query}"))
            .body(bytes::Bytes::new())
            .unwrap()
    };

    for refused in [
        format!("streams.read?runId={run}&name=out&startIndex=x"),
        "streams.read?name=out".to_owned(),
        format!("events.subscribe?runId={run}&afterSlot=-1"),
        "events.subscribe".to_owned(),
    ] {
        let status = server.handle(get(refused.clone())).await.status();
        assert_eq!(status, 400, "{refused}");
    }

    // Writers through sessions share the stream; the read sees both and
    // ends when one closes it.
    let shared: Arc<dyn World> = Arc::new(world);
    let mut sessions = Vec::new();
    for writer in ["wrtr_1", "wrtr_2"] {
        let input = StreamsCreateWriteSessionInput {
            run_id: RunId(run.clone()),
            name: "out".into(),
            writer_id: writer.into(),
        };
        sessions.push(
            create_stream_write_session(shared.clone(), input)
                .await
                .unwrap(),
        );
    }
    sessions[0]
        .write(vec![Payload::from(b"a".to_vec())])
        .await
        .unwrap();
    sessions[0].release().await.unwrap();
    // A released writer can still write; a disposed one can't.
    sessions[0]
        .write(vec![Payload::from(b"c".to_vec())])
        .await
        .unwrap();
    sessions[0].dispose().await.unwrap();
    assert!(
        sessions[0]
            .write(vec![Payload::from(b"x".to_vec())])
            .await
            .is_err()
    );
    sessions[1]
        .write(vec![Payload::from(b"b".to_vec())])
        .await
        .unwrap();
    sessions[1].close().await.unwrap();

    let request = get(format!("streams.read?runId={run}&name=out&startIndex=-1"));
    let response = server.handle(request).await;
    assert_eq!(response.status(), 200);
    let mut body = response.into_body();
    let mut bytes = Vec::new();
    while let Some(Ok(frame)) = body.next().await {
        bytes.extend_from_slice(&frame);
    }
    let mut frames = Vec::new();
    let mut rest = bytes.as_slice();
    while !rest.is_empty() {
        let (meta, body, next) = split_frame(rest);
        frames.push((field(&meta, "type").cloned(), body));
        rest = next;
    }
    assert_eq!(
        frames,
        vec![
            (
                Some(Value::Text("chunks".into())),
                [&1u32.to_be_bytes()[..], b"b"].concat()
            ),
            (Some(Value::Text("end".into())), Vec::new()),
        ]
    );
}

#[tokio::test]
async fn remote_worlds_write_streams_over_the_socket() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let world = LocalWorld::open_temp(Idle);
    let upgrades = Arc::new(AtomicUsize::new(0));
    let counted = upgrades.clone();
    let count: Middleware = Arc::new(move |request, next| {
        if request.uri().path().ends_with("/rpc/streams.writeSession") {
            counted.fetch_add(1, Ordering::SeqCst);
        }
        Box::pin(async move { next.run(request).await })
    });
    let options = ServeOptions {
        token: Some(TOKEN.into()),
        middleware: vec![count],
    };
    let base = serve_with(world.clone(), options).await;
    let remote: Arc<dyn World> = Arc::new(connect(&base, Some(TOKEN.into())).await.unwrap());
    let run = create_run(&base, "streams").await;
    let input = StreamsCreateWriteSessionInput {
        run_id: RunId(run.clone()),
        name: "out".into(),
        writer_id: "wrtr_1".into(),
    };
    let mut session = create_stream_write_session(remote, input).await.unwrap();
    // The socket opens in the background; writes before it go through the
    // RPC.
    session
        .write(vec![Payload::from(b"a".to_vec())])
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while upgrades.load(Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "no socket was opened");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Most likely the next write finds the socket open. It is stored the
    // same if not.
    tokio::time::sleep(Duration::from_millis(100)).await;
    session
        .write(vec![
            Payload::from(b"b".to_vec()),
            Payload::from(b"c".to_vec()),
        ])
        .await
        .unwrap();
    session.close().await.unwrap();
    assert_eq!(upgrades.load(Ordering::SeqCst), 1);
    assert_eq!(stream_chunks(&world, &run, "out").await, [b"a", b"b", b"c"]);
    let info = world
        .streams()
        .get_info(StreamsGetInfoInput {
            run_id: RunId(run),
            name: "out".into(),
        })
        .await
        .unwrap();
    assert!(info.done);
}

#[tokio::test]
async fn the_stream_socket_writes_and_closes() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let run = create_run(&base, "socket").await;
    let url = format!(
        "{}/rpc/streams.writeSession?runId={run}&name=out&writerId=w1",
        base.replace("http://", "ws://")
    );
    let mut request = url.clone().into_client_request().unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    let (mut socket, _) = tokio_tungstenite::connect_async(request).await.unwrap();

    let meta = Value::Map(vec![
        text("type", "write"),
        (Value::Text("reqId".into()), Value::Integer(1.into())),
        (Value::Text("chunkSeq".into()), Value::Integer(0.into())),
        (Value::Text("numChunks".into()), Value::Integer(2.into())),
    ]);
    let body = [b"x".as_slice(), b"yz".as_slice()]
        .iter()
        .flat_map(|chunk| {
            let mut bytes = (chunk.len() as u32).to_be_bytes().to_vec();
            bytes.extend_from_slice(chunk);
            bytes
        })
        .collect::<Vec<_>>();
    socket
        .send(Message::Binary(frame(&meta, &body).into()))
        .await
        .unwrap();
    let ack = next_frame(&mut socket).await;
    assert_eq!(field(&ack, "type"), Some(&Value::Text("write_ack".into())));
    assert_eq!(field(&ack, "reqId"), Some(&Value::Integer(1.into())));

    let close = Value::Map(vec![
        text("type", "close"),
        (Value::Text("reqId".into()), Value::Integer(2.into())),
    ]);
    socket
        .send(Message::Binary(frame(&close, &[]).into()))
        .await
        .unwrap();
    let ack = next_frame(&mut socket).await;
    assert_eq!(field(&ack, "type"), Some(&Value::Text("close_ack".into())));

    let info = rpc(
        &base,
        Some(TOKEN),
        &Value::Map(vec![
            text("method", "streams.getInfo"),
            (
                Value::Text("input".into()),
                Value::Map(vec![text("runId", &run), text("name", "out")]),
            ),
        ]),
    )
    .await;
    let output = field(&info, "output").unwrap();
    assert_eq!(field(output, "tailIndex"), Some(&Value::Integer(1.into())));
    assert_eq!(field(output, "done"), Some(&Value::Bool(true)));

    // A socket without a writer is refused.
    let mut request = format!(
        "{}/rpc/streams.writeSession?runId={run}&name=out",
        base.replace("http://", "ws://")
    )
    .into_client_request()
    .unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    assert!(tokio_tungstenite::connect_async(request).await.is_err());
}

#[tokio::test]
async fn the_rpc_server_takes_sockets_on_hyper_alone() {
    let world = LocalWorld::open_temp(Idle);
    let run = create_run(&serve(world.clone(), Some(TOKEN)).await, "hyper").await;
    let server = rpc::Server::new(world);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let server = server.clone();
            let service =
                hyper::service::service_fn(move |request: http::Request<hyper::body::Incoming>| {
                    let server = server.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        let body = body.collect().await?.to_bytes();
                        let response = server.handle(http::Request::from_parts(parts, body)).await;
                        Ok::<_, hyper::Error>(response.map(|body| {
                            StreamBody::new(body.map(|chunk| chunk.map(hyper::body::Frame::data)))
                        }))
                    }
                });
            tokio::spawn(
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .with_upgrades(),
            );
        }
    });
    let url = format!("ws://{address}/rpc/streams.writeSession?runId={run}&name=out&writerId=w1");
    let (mut socket, _) = tokio_tungstenite::connect_async(url.as_str())
        .await
        .unwrap();
    let close = Value::Map(vec![
        text("type", "close"),
        (Value::Text("reqId".into()), Value::Integer(1.into())),
    ]);
    socket
        .send(Message::Binary(frame(&close, &[]).into()))
        .await
        .unwrap();
    let ack = next_frame(&mut socket).await;
    assert_eq!(field(&ack, "type"), Some(&Value::Text("close_ack".into())));

    // A page of another host can't open one with the server's cookies.
    let mut request = url.into_client_request().unwrap();
    request
        .headers_mut()
        .insert("origin", "https://evil.example.com".parse().unwrap());
    let refused = tokio_tungstenite::connect_async(request).await.unwrap_err();
    assert!(refused.to_string().contains("403"), "{refused}");
}

#[tokio::test]
async fn a_socket_the_server_cannot_take_is_refused() {
    let server = rpc::Server::new(LocalWorld::open_temp(Idle));
    let status = async |query: &str, socket: bool| {
        let mut request = http::Request::get(format!("/rpc/streams.writeSession{query}"))
            .header("host", "example.com");
        if socket {
            request = request
                .header("connection", "keep-alive, Upgrade")
                .header("upgrade", "websocket")
                .header("sec-websocket-version", "13")
                .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==");
        }
        let request = request.body(bytes::Bytes::new()).unwrap();
        server.handle(request).await.status().as_u16()
    };
    assert_eq!(status("?runId=wrun_1&name=out", true).await, 400);
    let writer = "?runId=wrun_1&name=out&writerId=w1";
    assert_eq!(status(writer, false).await, 426);
    // The request carries no upgrade, as on a platform without WebSockets.
    assert_eq!(status(writer, true).await, 501);
}

#[tokio::test]
async fn webhooks_resume_their_hook_without_the_token() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let run = create_run(&base, "webhook").await;
    let created = rpc(
        &base,
        Some(TOKEN),
        &call(
            "events.create",
            Value::Map(vec![
                text("runId", &run),
                (
                    Value::Text("event".into()),
                    Value::Map(vec![
                        text("eventType", "hook_created"),
                        text("correlationId", "hook_w"),
                        (
                            Value::Text("data".into()),
                            event_data(r#"{"token":"tok_web","isWebhook":true}"#),
                        ),
                    ]),
                ),
                (Value::Text("options".into()), Value::Map(Vec::new())),
            ]),
        ),
    )
    .await;
    assert!(field(&created, "output").is_some(), "{created:?}");

    let http = reqwest::Client::new();
    let response = http
        .post(webhook_url(&base, "tok_web"))
        .header("content-type", "text/plain")
        .body("hello")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 202);
    let response = http
        .post(webhook_url(&base, "tok_missing"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);

    let events = rpc(
        &base,
        Some(TOKEN),
        &call(
            "events.listByCorrelationId",
            Value::Map(vec![text("runId", &run), text("correlationId", "hook_w")]),
        ),
    )
    .await;
    let mut vars = HashMap::new();
    let expected = serde_json::json!({
        "output": {"data": [{"eventType": "hook_created"}, {"eventType": "hook_received"}]}
    });
    assert!(matches(&expected, &events, &mut vars), "{events:?}");
}

/// A replay reads its log with `skip-step-inputs`, which is `all` to a World
/// that keeps the inputs, as any value but `none` is.
#[tokio::test]
async fn an_event_read_takes_any_resolve_data() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let run = create_run(&base, "w").await;
    let mut answers = Vec::new();
    for resolve_data in ["all", "skip-step-inputs", "later"] {
        let input = Value::Map(vec![text("runId", &run), text("resolveData", resolve_data)]);
        let events = rpc(&base, Some(TOKEN), &call("events.list", input)).await;
        let output = field(&events, "output").unwrap_or_else(|| panic!("{events:?}"));
        answers.push(field(output, "data").unwrap().clone());
    }
    assert_eq!(answers[1], answers[0]);
    assert_eq!(answers[2], answers[0]);
}

/// A client reads which error a refusal is from its sentinels, not its
/// message.
#[tokio::test]
async fn refusals_are_named() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let run = create_run(&base, "w").await;
    let event = |event_type: &str, id: &str, data: &str| {
        let data = event_data(data);
        let event = Value::Map(vec![
            text("eventType", event_type),
            text("correlationId", id),
            (Value::Text("data".into()), data),
        ]);
        let input = Value::Map(vec![
            text("runId", &run),
            (Value::Text("event".into()), event),
        ]);
        call("events.create", input)
    };
    let sentinel = async |envelope: Value| {
        let answer = rpc(&base, Some(TOKEN), &envelope).await;
        let error = field(&answer, "error").unwrap_or_else(|| panic!("{answer:?}"));
        let also = field(error, "also").and_then(Value::as_array);
        let name = |error| field(error, "sentinel").and_then(Value::as_text);
        let mut names = vec![name(error).unwrap_or_default().to_owned()];
        names.extend(also.into_iter().flatten().filter_map(name).map(Into::into));
        names
    };
    let missing = Value::Map(vec![
        text("runId", &run),
        text("eventId", "evnt_00000000000000000000000099"),
    ]);
    assert_eq!(
        sentinel(call("events.get", missing)).await,
        ["event_not_found"]
    );
    let done = event(
        "step_completed",
        "step_none",
        r#"{"result":{"$bytes":"MQ=="}}"#,
    );
    assert_eq!(sentinel(done).await, ["step_not_found"]);
    rpc(&base, Some(TOKEN), &event("run_cancelled", "", "{}")).await;
    let late = event("step_created", "step_a", r#"{"stepName":"a"}"#);
    let names = sentinel(late).await;
    assert!(names.contains(&"entity_conflict".to_owned()), "{names:?}");
    assert!(names.contains(&"run_expired".to_owned()), "{names:?}");
}

#[tokio::test]
async fn a_read_that_waits_keeps_to_its_limit() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let world = connect(&base, Some(TOKEN.into())).await.unwrap();
    let run_id = RunId(create_run(&base, "streams").await);
    let chunks = [b"a", b"b", b"c"].map(|chunk| chunk.to_vec().into());
    let write = StreamsWriteMultiInput {
        run_id: run_id.clone(),
        name: "out".into(),
        chunks: chunks.to_vec(),
    };
    world.streams().write_multi(write).await.unwrap();
    let stream = StreamsCloseInput {
        run_id: run_id.clone(),
        name: "out".into(),
    };
    world.streams().close(stream).await.unwrap();
    let mut cursor = None;
    for (indexes, more) in [(vec![0, 1], true), (vec![2], false)] {
        let page = world
            .streams()
            .get_chunks(StreamsGetChunksInput {
                run_id: run_id.clone(),
                name: "out".into(),
                cursor,
                start_index: None,
                limit: Some(2),
                wait: Some(Millis(5000)),
            })
            .await
            .unwrap();
        let read: Vec<_> = page.data.iter().map(|chunk| chunk.index).collect();
        assert_eq!((read, page.has_more), (indexes, more));
        cursor = page.cursor;
    }
}

/// A reader, which holds one response, reads what pages of `getChunks` do,
/// from every kind of start index, and what a reader on the World itself
/// reads.
#[tokio::test]
async fn readers_read_what_pages_do() {
    let local = LocalWorld::open_temp(Idle);
    let base = serve(local.clone(), Some(TOKEN)).await;
    let world = connect(&base, Some(TOKEN.into())).await.unwrap();
    let run = create_run(&base, "streams").await;
    let run_id = RunId(run.clone());
    for (namespace, count) in [("empty", 0), ("one", 1), ("page", 100), ("many", 1234)] {
        let run = &run;
        let open = |world: Arc<dyn World>, start: i64| {
            workflow::with_world(world, async move {
                let run = workflow::get_run::<Value>(run).unwrap();
                let options = workflow::stream::ReadOptions::new()
                    .namespace(namespace)
                    .start_index(start);
                run.get_readable::<String>(options).unwrap()
            })
        };
        let name = open(Arc::new(local.clone()), 0).await.name().to_owned();
        let texts: Vec<String> = (0..count)
            .map(|at| {
                format!(
                    "{at}{}",
                    "\u{e9}".repeat(if at % 500 == 7 { 300_000 } else { at % 9 })
                )
            })
            .collect();
        for texts in texts.chunks(1000) {
            let chunks = texts.iter().map(|text| {
                let payload =
                    [b"devl", serde_json::to_string(&[text]).unwrap().as_bytes()].concat();
                [&(payload.len() as u32).to_be_bytes()[..], &payload].concat()
            });
            let write = StreamsWriteMultiInput {
                run_id: run_id.clone(),
                name: name.clone(),
                chunks: chunks.map(Payload::from).collect(),
            };
            local.streams().write_multi(write).await.unwrap();
        }
        let close = StreamsCloseInput {
            run_id: run_id.clone(),
            name: name.clone(),
        };
        local.streams().close(close).await.unwrap();
        for start in [0, 1, 99, 100, 1233, 1234, 5000, -1, -3, -101, -5000] {
            let mut pages = Vec::new();
            let mut cursor = None;
            loop {
                let input = StreamsGetChunksInput {
                    run_id: run_id.clone(),
                    name: name.clone(),
                    start_index: cursor.is_none().then_some(start),
                    cursor,
                    limit: None,
                    wait: Some(Millis(5000)),
                };
                let page = world.streams().get_chunks(input).await.unwrap();
                pages.extend(page.data.iter().map(|chunk| chunk.index));
                cursor = page.cursor;
                if page.done && !page.has_more {
                    break;
                }
            }
            for world in [
                Arc::new(world.clone()) as Arc<dyn World>,
                Arc::new(local.clone()),
            ] {
                let mut reader = open(world, start).await;
                let mut read = Vec::new();
                while let Some(chunk) = reader.next_chunk().await.unwrap() {
                    assert_eq!(chunk.value, texts[chunk.index as usize]);
                    read.push(chunk.index);
                }
                assert_eq!(read, pages, "{namespace} from {start}");
            }
        }
    }
}

/// The Local World has no batches: the server writes an in-band batch's
/// events one at a time, each one of the run's in-band events.
#[tokio::test]
async fn an_in_band_batch_takes_a_slot_for_each_event() {
    let int = |key: &str, number: i64| (Value::Text(key.into()), Value::Integer(number.into()));
    let event = |event_type: &str, id: &str, data: &str| {
        Value::Map(vec![
            text("eventType", event_type),
            text("correlationId", id),
            (Value::Text("data".into()), event_data(data)),
        ])
    };
    let batch = |run: &str, expected: i64, events: Vec<Value>| {
        call(
            "events.createBatch",
            Value::Map(vec![
                text("runId", run),
                (Value::Text("inBand".into()), Value::Bool(true)),
                int("expectedSeqInBand", expected),
                int("eventCount", expected),
                (Value::Text("events".into()), Value::Array(events)),
            ]),
        )
    };
    let step = r#"{"stepName":"s"}"#;
    let steps = |ids: [&str; 2]| ids.map(|id| event("step_created", id, step)).to_vec();
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let run = create_run(&base, "w").await;

    let first = rpc(
        &base,
        Some(TOKEN),
        &batch(&run, 1, steps(["step_a", "step_b"])),
    )
    .await;
    let output = field(&first, "output").unwrap_or_else(|| panic!("{first:?}"));
    assert_eq!(field(output, "allocated"), Some(&Value::Integer(2.into())));
    let second = rpc(
        &base,
        Some(TOKEN),
        &batch(&run, 3, steps(["step_c", "step_d"])),
    )
    .await;
    let output = field(&second, "output").unwrap_or_else(|| panic!("{second:?}"));
    assert_eq!(field(output, "allocated"), Some(&Value::Integer(2.into())));
    assert!(field(output, "events").is_none(), "{second:?}");

    let stale = rpc(
        &base,
        Some(TOKEN),
        &batch(&run, 3, steps(["step_e", "step_f"])),
    )
    .await;
    let error = field(&stale, "error").unwrap_or_else(|| panic!("{stale:?}"));
    assert_eq!(
        field(error, "sentinel"),
        Some(&Value::Text("in_band_superseded".into()))
    );
}

#[tokio::test]
async fn the_client_handshakes_and_calls() {
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    assert!(connect(&base, Some("wrong".into())).await.is_err());
    let world = connect(&base, Some(TOKEN.into())).await.unwrap();
    let local = LocalWorld::open_temp(Idle);
    assert_eq!(world.get_deployment_id(), local.get_deployment_id());
    assert!(world.features().create_batch);
    let missing = world
        .hooks()
        .get_by_token(HooksGetByTokenInput {
            token: "tok_missing".into(),
            ..HooksGetByTokenInput::default()
        })
        .await
        .expect_err("no hook holds the token");
    assert_eq!(missing.sentinel, "hook_not_found");
}

#[tokio::test]
async fn the_optional_run_members_are_forwarded() {
    use workflow::worlds::{
        ResolveData, RunsCancelManyInput, RunsGetManyInput, RunsWaitForTerminalStatusInput,
        Storage, WorldErrorCode,
    };
    let base = serve(LocalWorld::open_temp(Idle), Some(TOKEN)).await;
    let run = RunId(create_run(&base, "wf").await);
    let missing = RunId("wrun_01ARZ3NDEKTSV4RRFFQ69G5FAV".into());
    let client = rpc::Client::new(base).token(TOKEN);
    let config = Config {
        public_url: Some("https://app.example.com/".into()),
        ..Config::default()
    };
    let world = RemoteWorld::connect(client.clone(), config).await.unwrap();
    assert_eq!(world.public_url(), "https://app.example.com");

    let runs = world
        .runs()
        .get_many(RunsGetManyInput {
            run_ids: vec![run.clone(), missing.clone(), run.clone()],
            resolve_data: ResolveData::None,
        })
        .await
        .unwrap();
    assert_eq!(runs.len(), 3);
    assert_eq!(runs[0].as_ref().unwrap().run_id, run);
    assert!(runs[1].is_none());
    assert_eq!(runs[2].as_ref().unwrap().run_id, run);

    let started = std::time::Instant::now();
    let waited = world
        .runs()
        .wait_for_terminal_status(RunsWaitForTerminalStatusInput {
            run_id: run.clone(),
            timeout: Duration::from_millis(300),
            resolve_data: ResolveData::All,
        })
        .await
        .unwrap();
    assert!(!waited.status.is_terminal());
    assert!(started.elapsed() >= Duration::from_millis(250));

    // The Local World cancels one run at a time, so the server doesn't list
    // runs.cancelMany and the client has none.
    let error = world
        .runs()
        .cancel_many(RunsCancelManyInput {
            run_ids: vec![run],
            cancel_reason: None,
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, WorldErrorCode::Unimplemented, "{error:?}");

    let config = Config {
        public_url: Some("app.example.com".into()),
        ..Config::default()
    };
    assert!(RemoteWorld::connect(client, config).await.is_err());
}

/// Serves `world` on a local port and returns its base URL.
async fn serve(world: LocalWorld, token: Option<&str>) -> String {
    let options = ServeOptions {
        token: token.map(str::to_owned),
        ..ServeOptions::default()
    };
    serve_with(world, options).await
}

/// Serves `world` with `options` on a local port and returns its base URL.
async fn serve_with(world: LocalWorld, options: ServeOptions) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = axum::Router::new()
        .nest("/v1/workflow", remote::serve(world.clone(), options))
        .merge(webhooks(world));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}/v1/workflow")
}

/// Connects a remote World to the server at `base`.
async fn connect(
    base: &str,
    token: Option<String>,
) -> Result<RemoteWorld, workflow::worlds::WorldError> {
    let client = rpc::Client::new(base).token(token.unwrap_or_default());
    RemoteWorld::connect(
        client,
        Config {
            public_url: Some("http://127.0.0.1:3000".into()),
            ..Config::default()
        },
    )
    .await
}

/// Returns event data as the RPC carries it, from marked JSON.
fn event_data(json: &str) -> Value {
    let mut data = Vec::new();
    let json = serde_json::from_str(json).unwrap();
    ciborium::into_writer(&value(&json, &HashMap::new()), &mut data).unwrap();
    Value::Bytes(data)
}

/// Creates a run and returns its ID.
async fn create_run(base: &str, workflow: &str) -> String {
    let answer = rpc(
        base,
        Some(TOKEN),
        &call(
            "events.create",
            Value::Map(vec![
                text("runId", ""),
                (
                    Value::Text("event".into()),
                    Value::Map(vec![
                        text("eventType", "run_created"),
                        (
                            Value::Text("data".into()),
                            event_data(&format!(r#"{{"workflowName":"{workflow}"}}"#)),
                        ),
                    ]),
                ),
            ]),
        ),
    )
    .await;
    let run = field(field(&answer, "output").unwrap(), "run").unwrap();
    field(run, "runId").unwrap().as_text().unwrap().to_owned()
}

/// Makes the call `envelope` describes, `{method, input?, rpcVersion?}`,
/// and returns the answer's envelope.
async fn rpc(base: &str, token: Option<&str>, envelope: &Value) -> Value {
    let method = field(envelope, "method").unwrap().as_text().unwrap();
    let mut request = reqwest::Client::new()
        .post(format!("{base}/rpc/{method}"))
        .header("content-type", "application/cbor");
    if let Some(input) = field(envelope, "input") {
        request = request.body(cbor(input));
    }
    if let Some(Value::Integer(version)) = field(envelope, "rpcVersion") {
        request = request.header("x-workflow-rpc-version", i128::from(*version).to_string());
    }
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.unwrap();
    assert_eq!(response.status(), 200);
    ciborium::from_reader(response.bytes().await.unwrap().as_ref()).unwrap()
}

fn call(method: &str, input: Value) -> Value {
    Value::Map(vec![
        text("method", method),
        (Value::Text("rpcVersion".into()), Value::Integer(1.into())),
        (Value::Text("input".into()), input),
    ])
}

/// Reports whether `actual` matches a script's expected value: every key
/// the expected value names, with its markers.
fn matches(expected: &Json, actual: &Value, vars: &mut HashMap<String, Value>) -> bool {
    match expected {
        Json::Object(entries) if entries.contains_key("$any") => true,
        Json::Object(entries) if entries.contains_key("$capture") => {
            let name = entries["$capture"].as_str().unwrap();
            vars.insert(name.to_owned(), actual.clone());
            true
        }
        Json::Object(entries) if entries.contains_key("$var") => {
            vars.get(entries["$var"].as_str().unwrap()) == Some(actual)
        }
        Json::Object(entries) if entries.contains_key("$bytes") => {
            actual
                == &Value::Bytes(
                    STANDARD
                        .decode(entries["$bytes"].as_str().unwrap())
                        .unwrap(),
                )
        }
        Json::Object(entries) if entries.contains_key("$data") => match actual {
            Value::Bytes(bytes) => ciborium::from_reader::<Value, _>(&bytes[..])
                .is_ok_and(|data| matches(&entries["$data"], &data, vars)),
            _ => false,
        },
        Json::Object(entries) if entries.contains_key("$time") => {
            matches!(actual, Value::Tag(0, inner) if inner.as_text() == entries["$time"].as_str())
        }
        Json::Object(entries) => entries.iter().all(|(key, item)| match field(actual, key) {
            Some(value) => matches(item, value, vars),
            None => item.is_null(),
        }),
        Json::Array(items) => match actual {
            Value::Array(values) => {
                values.len() == items.len()
                    && items
                        .iter()
                        .zip(values)
                        .all(|(item, value)| matches(item, value, vars))
            }
            _ => false,
        },
        Json::Null => actual.is_null(),
        Json::Bool(b) => actual == &Value::Bool(*b),
        Json::String(s) => actual.as_text() == Some(s),
        Json::Number(n) => match actual {
            Value::Integer(i) => n.as_f64() == Some(i128::from(*i) as f64),
            Value::Float(f) => n.as_f64() == Some(*f),
            _ => false,
        },
    }
}

/// A script's value as CBOR, with its captured values.
fn value(json: &Json, vars: &HashMap<String, Value>) -> Value {
    match json {
        Json::Object(entries) if entries.contains_key("$var") => {
            vars[entries["$var"].as_str().unwrap()].clone()
        }
        Json::Object(entries) if entries.contains_key("$bytes") => Value::Bytes(
            STANDARD
                .decode(entries["$bytes"].as_str().unwrap())
                .unwrap(),
        ),
        Json::Object(entries) if entries.contains_key("$data") => {
            let mut data = Vec::new();
            ciborium::into_writer(&value(&entries["$data"], vars), &mut data).unwrap();
            Value::Bytes(data)
        }
        Json::Object(entries) if entries.contains_key("$time") => Value::Tag(
            0,
            Box::new(Value::Text(entries["$time"].as_str().unwrap().into())),
        ),
        Json::Object(entries) => Value::Map(
            entries
                .iter()
                .map(|(key, item)| (Value::Text(key.clone()), value(item, vars)))
                .collect(),
        ),
        Json::Array(items) => Value::Array(items.iter().map(|item| value(item, vars)).collect()),
        other => plain(other),
    }
}

/// JSON as CBOR, without markers.
fn plain(json: &Json) -> Value {
    match json {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(*b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Value::Integer(i.into()),
            None => Value::Float(n.as_f64().unwrap()),
        },
        Json::String(s) => Value::Text(s.clone()),
        Json::Array(items) => Value::Array(items.iter().map(plain).collect()),
        Json::Object(entries) => Value::Map(
            entries
                .iter()
                .map(|(key, item)| (Value::Text(key.clone()), plain(item)))
                .collect(),
        ),
    }
}

fn field<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(name, _)| name.as_text() == Some(key))
        .map(|(_, item)| item)
}

fn text(key: &str, value: &str) -> (Value, Value) {
    (Value::Text(key.into()), Value::Text(value.into()))
}

fn cbor(value: &Value) -> Vec<u8> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).unwrap();
    bytes
}

/// A stream frame: its meta and body, each prefixed with its length.
/// Splits a frame off `bytes`: its meta, its body and the rest.
fn split_frame(bytes: &[u8]) -> (Value, Vec<u8>, &[u8]) {
    let meta_len = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
    let meta: Value = ciborium::from_reader(&bytes[4..4 + meta_len]).unwrap();
    let rest = &bytes[4 + meta_len..];
    let body_len = u32::from_be_bytes(rest[..4].try_into().unwrap()) as usize;
    (meta, rest[4..4 + body_len].to_vec(), &rest[4 + body_len..])
}

fn frame(meta: &Value, body: &[u8]) -> Vec<u8> {
    let meta = cbor(meta);
    let mut bytes = (meta.len() as u32).to_be_bytes().to_vec();
    bytes.extend_from_slice(&meta);
    bytes.extend_from_slice(&(body.len() as u32).to_be_bytes());
    bytes.extend_from_slice(body);
    bytes
}

/// Reads the meta of the socket's next binary frame.
async fn next_frame<S>(socket: &mut S) -> Value
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    loop {
        match socket.next().await.unwrap().unwrap() {
            Message::Binary(bytes) => {
                let length = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
                return ciborium::from_reader(&bytes[4..4 + length]).unwrap();
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("read {other:?}"),
        }
    }
}

fn vectors(kind: &str) -> Vec<Json> {
    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../spec/vectors/world-remote");
    let mut files: Vec<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    files.sort();
    files
        .into_iter()
        .map(|path| serde_json::from_slice::<Json>(&std::fs::read(path).unwrap()).unwrap())
        .filter(|vector| vector["kind"] == kind)
        .collect()
}

/// Executes no delivery, so runs stay as the calls left them.
struct Idle;

impl Executor for Idle {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        _: QueuePayload,
        _: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        Box::pin(std::future::pending())
    }
}

/// The URL of the webhook with `token` on the app that serves `base`.
fn webhook_url(base: &str, token: &str) -> String {
    format!(
        "{}{WEBHOOK_PATH}{token}",
        base.trim_end_matches("/v1/workflow")
    )
}

/// The chunks written to a run's stream.
async fn stream_chunks(
    world: &impl workflow::worlds::World,
    run_id: &str,
    name: &str,
) -> Vec<Vec<u8>> {
    let mut chunks = Vec::new();
    let mut cursor = None;
    loop {
        let page = world
            .streams()
            .get_chunks(
                workflow_sdk_rs_core::protocol::client::StreamsGetChunksInput {
                    run_id: workflow_sdk_rs_core::protocol::ids::RunId(run_id.to_owned()),
                    name: name.to_owned(),
                    cursor: cursor.take(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        chunks.extend(page.data.into_iter().map(|chunk| chunk.data.0.to_vec()));
        match page.cursor {
            Some(next) if page.has_more => cursor = Some(next),
            _ => return chunks,
        }
    }
}

//! A run's event feed on `http` types.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ciborium::value::Value;
use futures_util::{FutureExt, StreamExt};
use http::{StatusCode, Uri};
use tokio::sync::mpsc;
use workflow_sdk_rs_core::protocol::ids::RunId;

use super::server::refuse;
use super::server_streams_read::{Body, query};
use crate::wire::{self, Failure, Frame, map, to_wire};
use crate::worlds::{EventFeed, EventsSubscribeInput, World, WorldError, unsupported};

/// How long the feed waits for an event before it sends a ping.
const PING_INTERVAL: Duration = Duration::from_secs(10);

/// Answers `GET <base>/rpc/events.subscribe?runId=&afterSlot=`: the run's
/// events after slot `afterSlot` from the World's feed, in frames as they
/// commit, until the World's feed ends or fails or the reader goes.
pub(super) async fn feed(world: Arc<dyn World>, uri: &Uri) -> http::Response<Body> {
    let Some(run_id) = query(uri, "runId").filter(|id| !id.is_empty()) else {
        return refuse(StatusCode::BAD_REQUEST, "runId is required");
    };
    let after_slot = match query(uri, "afterSlot").map(|slot| slot.parse::<u64>()) {
        None => 0,
        Some(Ok(slot)) => slot,
        Some(Err(_)) => return refuse(StatusCode::BAD_REQUEST, "afterSlot must be a slot"),
    };
    let (sender, receiver) = mpsc::channel::<Bytes>(16);
    let input = EventsSubscribeInput {
        run_id: RunId(run_id),
        after_slot,
    };
    Body::streaming(send_feed(world, input, sender), receiver).await
}

/// Sends the World's feed of a run in frames until it ends or fails, or the
/// reader goes.
async fn send_feed(
    world: Arc<dyn World>,
    input: EventsSubscribeInput,
    sender: mpsc::Sender<Bytes>,
) {
    let feed = match world.events().subscribe(input).await {
        Ok(Some(feed)) => feed,
        Ok(None) => {
            let _ = sender
                .send(error_frame(unsupported("events.subscribe")))
                .await;
            return;
        }
        Err(error) => {
            let _ = sender.send(error_frame(error)).await;
            return;
        }
    };
    send_events(feed, sender, PING_INTERVAL).await;
}

/// Sends a feed's events in frames, with a ping after each `ping` without
/// one, until it ends or fails, or the reader goes.
async fn send_events(mut feed: EventFeed, sender: mpsc::Sender<Bytes>, ping: Duration) {
    loop {
        let item = tokio::select! {
            item = tokio::time::timeout(ping, feed.next()) => item,
            () = sender.closed() => return,
        };
        let frame = match item {
            Err(_) => Frame::meta(kind("ping")),
            Ok(None) => {
                let _ = sender.send(Frame::meta(kind("end")).encode().into()).await;
                return;
            }
            Ok(Some(Err(error))) => {
                let _ = sender.send(error_frame(error)).await;
                return;
            }
            Ok(Some(Ok(event))) => {
                // The events already committed go in the same frame.
                let mut events = vec![event];
                let mut failed = None;
                while let Some(Some(item)) = feed.next().now_or_never() {
                    match item {
                        Ok(event) => events.push(event),
                        Err(error) => {
                            failed = Some(error);
                            break;
                        }
                    }
                }
                let frame = Frame {
                    meta: kind("events"),
                    body: wire::encode(&to_wire(&events)),
                };
                if let Some(error) = failed {
                    let mut bytes = frame.encode();
                    bytes.extend_from_slice(&error_frame(error));
                    let _ = sender.send(bytes.into()).await;
                    return;
                }
                frame
            }
        };
        if sender.send(frame.encode().into()).await.is_err() {
            return;
        }
    }
}

/// A frame's meta of `type`.
fn kind(kind: &str) -> Value {
    map(vec![("type", Value::Text(kind.into()))])
}

/// The bytes of an error frame.
fn error_frame(error: WorldError) -> Bytes {
    let meta = map(vec![
        ("type", Value::Text("error".into())),
        ("error", wire::rpc_error(&Failure::from(error))),
    ]);
    Frame::meta(meta).encode().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::FrameReader;
    use workflow_sdk_rs_core::protocol::event::Event;

    /// The frames the feed of `items` sends, read until the body ends.
    async fn frames(items: Vec<Option<Result<Event, WorldError>>>) -> Vec<Frame> {
        let (events, mut pushed) = mpsc::unbounded_channel();
        let feed = futures_util::stream::poll_fn(move |cx| pushed.poll_recv(cx)).boxed();
        let (sender, mut receiver) = mpsc::channel(16);
        let task = tokio::spawn(send_events(feed, sender, Duration::from_millis(20)));
        for item in items {
            match item {
                Some(item) => events.send(item).unwrap(),
                None => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
        drop(events);
        let mut reader = FrameReader::default();
        let mut frames = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            frames.extend(reader.push(&bytes).unwrap());
        }
        task.await.unwrap();
        frames
    }

    fn event(slot: u64) -> Event {
        Event {
            event_id: workflow_sdk_rs_core::protocol::ids::EventId::for_slot(slot),
            ..serde_json::from_value(serde_json::json!({
                "runId": "wrun_1",
                "eventId": "evnt_1",
                "eventType": "run_started",
                "createdAt": 0,
                "specVersion": 9,
            }))
            .unwrap()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn events_go_in_order_with_pings_while_idle_then_the_end() {
        let frames = frames(vec![Some(Ok(event(1))), None, Some(Ok(event(2)))]).await;
        let kinds: Vec<&str> = frames.iter().map(Frame::kind).collect();
        assert_eq!(kinds.first(), Some(&"events"));
        assert!(kinds.contains(&"ping"), "{kinds:?}");
        assert_eq!(kinds.last(), Some(&"end"));
        let events: Vec<Value> = frames
            .iter()
            .filter(|frame| frame.kind() == "events")
            .flat_map(|frame| match wire::decode(&frame.body).unwrap() {
                Value::Array(items) => items,
                other => panic!("{other:?}"),
            })
            .collect();
        let ids: Vec<&str> = events
            .iter()
            .map(|event| wire::text(event, "eventId").unwrap())
            .collect();
        assert_eq!(ids, [event(1).event_id.0, event(2).event_id.0]);
    }

    #[tokio::test]
    async fn a_failed_feed_ends_with_its_error() {
        let failure = crate::worlds::world_error(
            crate::worlds::WorldErrorCode::Internal,
            "the feed was lost",
        );
        let frames = frames(vec![Some(Ok(event(1))), Some(Err(failure))]).await;
        let last = frames.last().unwrap();
        assert_eq!(last.kind(), "error");
        let error = wire::get(&last.meta, "error").unwrap();
        assert_eq!(wire::text(error, "message"), Some("the feed was lost"));
    }
}

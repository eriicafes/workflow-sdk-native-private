//! The delivery vectors in `spec/vectors/delivery`, and the benchmarks'
//! deliveries in `spec/vectors/bench`: scripted deliveries played against
//! a session. A script starts with the turn the session starts with, then
//! holds each feed and the turn it returns, and the commands workflow and
//! step code send between them.
//!
//! Compressed bytes differ between encoders, so a compressed payload is
//! compared by its codec and what it opens to.

use std::fs;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::{Deserialize, Serialize};
use workflow_sdk_rs_core::envelope;
use workflow_sdk_rs_core::protocol::payload::EncodedValue;
use workflow_sdk_rs_core::protocol::worker::{
    Action, Command, CommandReply, DeliveryStart, Feed, Host, StepCommand, Turn,
};
use workflow_sdk_rs_core::session::Session;

#[derive(Deserialize)]
struct Vector {
    name: String,
    host: Host,
    start: DeliveryStart,
    script: Vec<Entry>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Entry {
    Feed {
        feed: Feed,
        turn: Turn,
    },
    Turn {
        turn: Turn,
    },
    Command {
        command: Command,
        reply: CommandReply,
    },
    StepCommand {
        #[serde(rename = "stepCommand")]
        step_command: StepCommand,
        reply: CommandReply,
    },
}

#[test]
fn delivery_vectors() {
    play_dir(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/delivery"
    ));
}

/// Sending each step as replay only before sending its input changes nothing: a
/// recorded step is replayed without its input, and any other declares nothing.
#[test]
fn delivery_vectors_replaying_recorded_steps() {
    let mut recorded = 0;
    let mut unrecorded = 0;
    for mut vector in read_dir(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/delivery"
    )) {
        let (mut session, _) = Session::start(Arc::new(vector.host.clone()), vector.start.clone());
        let mut script = Vec::new();
        for entry in vector.script {
            match &entry {
                Entry::Feed { feed, .. } => {
                    session.feed(feed.clone()).unwrap();
                }
                Entry::StepCommand { step_command, .. } => {
                    session.step_command(step_command.clone()).unwrap();
                }
                Entry::Command { command, reply } => {
                    if let Some(replayed) = replay_only(command) {
                        let got = session.command(replayed.clone()).unwrap();
                        if got == CommandReply::StepUnrecorded {
                            unrecorded += 1;
                            script.push(Entry::Command {
                                command: replayed,
                                reply: got,
                            });
                        } else {
                            recorded += 1;
                            script.push(Entry::Command {
                                command: replayed,
                                reply: reply.clone(),
                            });
                            continue;
                        }
                    }
                    session.command(command.clone()).unwrap();
                }
                Entry::Turn { .. } => {}
            }
            script.push(entry);
        }
        vector.script = script;
        play(&vector);
    }
    assert!(recorded > 0 && unrecorded > 0);
}

/// A host that keeps the run's state is handed the records as the log holds
/// them, though they refer to versions the core never saw, and what it writes
/// is written as it is.
#[test]
fn a_host_that_keeps_the_state_gets_its_records() {
    // What the vectors' steps take and return, as records.
    let input = br#"devl[[1],["StateRefV1",2],{"kind":3,"logId":4,"version":5},"ref","l","v1"]"#;
    let output = br#"devl[["StateRefV1",1],{"kind":2,"logId":3,"version":4},"ref","l","v2"]"#;
    for (name, steps, hooks) in [
        ("step-completes", 1, 0),
        ("step-optimistic-start", 1, 0),
        ("orchestrator-completes", 0, 0),
        ("orchestrator-inline-step", 1, 0),
        ("orchestrator-hook-received", 0, 2),
    ] {
        let mut text = vector_text(name);
        for (plain, records) in [
            (&b"devl[[1],100]"[..], &input[..]),
            (b"devl[[7]]", input),
            (b"devl[42]", output),
            (b"devl[9]", output),
        ] {
            text = text.replace(&STANDARD.encode(plain), &STANDARD.encode(records));
        }
        assert!(
            hooks > 0 || text.contains(&STANDARD.encode(output)),
            "{name}"
        );
        let mut vector: serde_json::Value = serde_json::from_str(&text).unwrap();
        vector["start"]["stateRecords"] = true.into();
        vector["start"]["awaitsRuns"] = true.into();
        let told = tell_of_state(&mut vector["script"]);
        assert_eq!((told.steps, told.hooks), (steps, hooks), "{name}");
        play(&serde_json::from_value(vector).unwrap());
    }
}

/// The core reads the state of a host that leaves waiting for child runs to it.
#[test]
fn a_host_that_awaits_no_runs_keeps_no_state() {
    for name in ["step-completes", "orchestrator-hook-received"] {
        let mut vector: Vector = serde_json::from_str(&vector_text(name)).unwrap();
        vector.start.state_records = true;
        play(&vector);
    }
}

fn vector_text(name: &str) -> String {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../spec/vectors/delivery");
    fs::read_to_string(format!("{dir}/{name}.json")).unwrap()
}

/// How many steps and hook payloads a script hands over.
#[derive(Default)]
struct Told {
    steps: usize,
    hooks: usize,
}

/// Has each turn of a script say that the host keeps the run's state.
fn tell_of_state(script: &mut serde_json::Value) -> Told {
    let mut told = Told::default();
    let mut received = Vec::new();
    for entry in script.as_array_mut().unwrap() {
        if let Some(events) = entry.pointer("/feed/answers/0/result/ok/events/data") {
            // A resume recorded twice is handed over once.
            let mut resumes = Vec::new();
            for event in events.as_array().unwrap() {
                if event["eventType"] == "hook_received" && !resumes.contains(&event["resumeId"]) {
                    resumes.push(event["resumeId"].clone());
                    received.push(event["eventId"].clone());
                }
            }
        }
        let Some(actions) = entry.pointer_mut("/turn/actions") else {
            continue;
        };
        for action in actions.as_array_mut().unwrap() {
            if action["type"] == "startStep" {
                action["stateRecords"] = true.into();
                told.steps += 1;
            }
            for job in action["jobs"].as_array_mut().into_iter().flatten() {
                if job["type"] == "startWorkflow" {
                    job["stateRecords"] = true.into();
                } else if job["type"] == "hookReceived" {
                    job["eventId"] = received[told.hooks].clone();
                    told.hooks += 1;
                }
            }
        }
    }
    told
}

/// The benchmarks' deliveries play as the vectors do.
#[test]
fn bench_vectors() {
    play_dir(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/bench"
    ));
}

/// A resilient start whose `run_started` is answered without the run reads
/// the run before its log.
#[test]
fn resilient_start_answered_without_the_run() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/delivery/orchestrator-resilient-start.json"
    );
    let mut vector: serde_json::Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    let start: DeliveryStart = serde_json::from_value(vector["start"].take()).unwrap();
    let host: Host = serde_json::from_value(vector["host"].take()).unwrap();
    let script = vector["script"].as_array_mut().unwrap();
    let (mut session, _) = Session::start(Arc::new(host), start);
    // runs.get and events.list, refused; then run_started, answered without the
    // run.
    let mut turn = None;
    for entry in &mut script[1..4] {
        let feed = entry.get_mut("feed").unwrap();
        if let Some(answer) = feed.pointer_mut("/answers/0/result/ok/event") {
            answer.as_object_mut().unwrap().remove("run");
        }
        let feed: Feed = serde_json::from_value(feed.take()).unwrap();
        turn = Some(session.feed(feed).unwrap());
    }
    let turn = serde_json::to_value(turn.unwrap()).unwrap();
    assert_eq!(
        turn.pointer("/actions/0/call/method"),
        Some(&serde_json::Value::from("runs.get")),
        "{turn}"
    );
}

fn play_dir(dir: &str) {
    let vectors = read_dir(dir);
    assert!(!vectors.is_empty());
    let failed: Vec<_> = vectors
        .iter()
        .filter(|vector| std::panic::catch_unwind(|| play(vector)).is_err())
        .map(|vector| &vector.name)
        .collect();
    assert!(failed.is_empty(), "failed vectors: {failed:?}");
}

fn read_dir(dir: &str) -> Vec<Vector> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            serde_json::from_slice(&fs::read(&path).unwrap())
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()))
        })
        .collect()
}

/// The command that only replays `command`'s step, without its input.
fn replay_only(command: &Command) -> Option<Command> {
    let Command::Step {
        step_name, inline, ..
    } = command
    else {
        return None;
    };
    Some(Command::Step {
        step_name: step_name.clone(),
        input: EncodedValue::from(Vec::new()),
        inline: *inline,
        input_error: None,
        replay_only: true,
    })
}

fn play(vector: &Vector) {
    let name = &vector.name;
    let (mut session, first) = Session::start(Arc::new(vector.host.clone()), vector.start.clone());
    let mut first = Some(first);
    for (index, step) in vector.script.iter().enumerate() {
        match step {
            Entry::Turn { turn } => {
                let got = first.take().unwrap_or_else(|| {
                    panic!("{name}: step {index}: only the start's turn stands alone")
                });
                assert_eq!(opened(&got), opened(turn), "{name}: step {index}");
            }
            Entry::Feed { feed, turn } => {
                let got = session
                    .feed(feed.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(opened(&got), opened(turn), "{name}: step {index}");
            }
            Entry::Command { command, reply } => {
                let got = session
                    .command(command.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(opened(&got), opened(reply), "{name}: step {index}");
            }
            Entry::StepCommand {
                step_command,
                reply,
            } => {
                let got = session
                    .step_command(step_command.clone())
                    .unwrap_or_else(|error| panic!("{name}: step {index}: {error}"));
                assert_eq!(opened(&got), opened(reply), "{name}: step {index}");
            }
        }
    }
    let ended = match vector.script.last() {
        Some(Entry::Feed { turn, .. } | Entry::Turn { turn }) => turn
            .actions
            .iter()
            .any(|action| matches!(action, Action::Done { .. })),
        _ => false,
    };
    assert!(ended, "{name}: a script ends with the delivery's outcome");
}

/// Returns a message as JSON with each compressed payload replaced by its
/// codec and the text it opens to.
fn opened(message: &impl Serialize) -> serde_json::Value {
    let mut value = serde_json::to_value(message).unwrap();
    open_payloads(&mut value);
    value
}

fn open_payloads(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(text) => {
            let Ok(bytes) = STANDARD.decode(text.as_bytes()) else {
                return;
            };
            let Some(prefix @ (b"zstd" | b"gzip")) = envelope::outer_prefix(&bytes) else {
                return;
            };
            let prefix = String::from_utf8_lossy(prefix).into_owned();
            let opened_text = envelope::open(&bytes, None).expect("a compressed payload opens");
            *text = format!("{prefix} {}", String::from_utf8_lossy(&opened_text));
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(open_payloads),
        serde_json::Value::Object(entries) => entries.values_mut().for_each(open_payloads),
        _ => {}
    }
}

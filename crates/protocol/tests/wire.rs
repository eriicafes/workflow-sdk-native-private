//! Wire shapes: events serialize as the Workflow SDK stores them, and every
//! message round-trips through JSON and CBOR.

use std::collections::BTreeMap;
use std::fmt::Debug;
use workflow_sdk_rs_protocol::world::EventsGetInput;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use workflow_sdk_rs_protocol::client::StreamsCloseInput;
use workflow_sdk_rs_protocol::entities::{AttributeChange, StartHook};
use workflow_sdk_rs_protocol::event::{
    Event, EventKind, HookCreatedData, LockAcquiredData, LockCreatedData, LockFailedData,
    LockReleasedData, RateAcquiredData, RateCreatedData, RateFailedData, RunCreatedData,
    StepCreatedData, StepResultData, StepTelemetry,
};
use workflow_sdk_rs_protocol::ids::{EventId, HookId, RunId, StepId, WaitId};
use workflow_sdk_rs_protocol::payload::{EncodedValue, Payload};
use workflow_sdk_rs_protocol::pure::{Codec, PureCall, PureReply};
use workflow_sdk_rs_protocol::queue::{
    HookResumeInput, LockTickPayload, QueueBatchInput, QueueBatchItem, QueueInput, QueueMeta,
    QueueOptions, QueuePayload, RunDispatchContext, RunInput, StepDispatchInput,
    WorkflowInvokePayload,
};
use workflow_sdk_rs_protocol::sandbox::{QuickJsSettings, WorkflowVm};
use workflow_sdk_rs_protocol::status::Status;
use workflow_sdk_rs_protocol::time::{Millis, Timestamp};
use workflow_sdk_rs_protocol::worker::{
    Action, ActionId, Answer, Command, CommandReply, DeliveryOutcome, DeliveryStart, ErrorClass,
    Feed, Host, InlinePolicy, Job, LingerTimes, LogLevel, LogRecord, PushedEvent, RegisteredStep,
    Registry, ReplayResult, RunEnded, RunInfo, StepCommand, StepOutcome, ThrownError, Turn,
};
use workflow_sdk_rs_protocol::world::{
    EventListResponse, EventLogSnapshot, EventResult, EventsCreateInput, EventsCreateOptions,
    EventsListInput, Features, LockHandoff, LockTickRef, WorldCall, WorldError, WorldErrorCode,
    WorldResult,
};
use workflow_sdk_rs_protocol::{PROTOCOL_VERSION, SPEC_VERSION};

fn round_trip<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
    let text = serde_json::to_string(value).unwrap();
    let from_json: T = serde_json::from_str(&text).unwrap();
    assert_eq!(&from_json, value, "JSON: {text}");

    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).unwrap();
    let from_cbor: T = ciborium::from_reader(bytes.as_slice()).unwrap();
    assert_eq!(&from_cbor, value, "CBOR");
}

/// The Store session's messages round-trip.
fn store_round_trip(writes: &[workflow_sdk_rs_protocol::rules::RulesWrite], run_id: &str) {
    use workflow_sdk_rs_protocol::store::{CallNext, CallStart, StoreAnswer, StoreCommit};
    use workflow_sdk_rs_protocol::worker::{Action, Answer, Feed};

    let commit: StoreCommit = serde_json::from_value(json!({
        "events": [step_created_event()],
        "writes": writes,
        "conditions": [{"type": "run", "runId": run_id, "eventCount": 4, "seqInBand": 2}],
        "expire": {"runId": run_id, "at": 1_760_000_065_000_i64},
        "reclaim": run_id
    }))
    .unwrap();
    round_trip(&commit);
    round_trip(&Action::Commit {
        commit: commit.clone(),
    });
    round_trip(&CallNext::Commit { commit });
    for answer in [
        json!({"type": "committed"}),
        json!({"type": "conflict"}),
        json!({"type": "failed", "error": {"code": "internal", "message": "down"}}),
    ] {
        let answer: StoreAnswer = serde_json::from_value(answer).unwrap();
        round_trip(&answer);
        round_trip(&Feed {
            now: workflow_sdk_rs_protocol::time::Timestamp(1_760_000_000_000),
            answers: vec![Answer::Store { answer }],
        });
    }
    let start: CallStart = serde_json::from_value(json!({
        "protocolVersion": 0,
        "call": {"method": "runs.expire", "input": {"runId": run_id}},
        "now": 1_760_000_000_000_i64,
        "store": {"tag": "blue", "limits": {"maxEvents": 25_000, "hookRetentionDays": 30.0},
            "conditions": true}
    }))
    .unwrap();
    round_trip(&start);
    let done: CallNext = serde_json::from_value(json!({
        "type": "done",
        "result": {"err": {"code": "conflict", "sentinel": "in_band_superseded", "message": "m",
            "seq": 5, "seqInBand": 3}},
        "lockHandoffs": [{"runId": "wrun_2", "correlationId": "lock_1", "fencingToken": 3}]
    }))
    .unwrap();
    round_trip(&done);
}

fn step_created_event() -> Event {
    Event {
        run_id: RunId::from("wrun_01JAAAAAAAAAAAAAAAAAAAAAAA"),
        event_id: EventId::for_slot(2),
        kind: EventKind::StepCreated(StepCreatedData {
            step_name: "sendEmail".into(),
            input: Payload::from(b"devl[1]".to_vec()),
            ..Default::default()
        }),
        correlation_id: "step_01JAAAAAAAAAAAAAAAAAAAAAAA".into(),
        created_at: Timestamp(1_760_000_000_000),
        occurred_at: None,
        resume_id: None,
        spec_version: SPEC_VERSION,
        consumed_through: None,
    }
}

#[test]
fn events_carry_their_type_and_data_side_by_side() {
    let value = serde_json::to_value(step_created_event()).unwrap();
    assert_eq!(
        value,
        json!({
            "runId": "wrun_01JAAAAAAAAAAAAAAAAAAAAAAA",
            "eventId": "evnt_00000000000000000000000002",
            "eventType": "step_created",
            "data": {"stepName": "sendEmail", "input": "ZGV2bFsxXQ==", "inline": false},
            "correlationId": "step_01JAAAAAAAAAAAAAAAAAAAAAAA",
            "createdAt": 1_760_000_000_000_i64,
            "specVersion": 9,
        })
    );
}

#[test]
fn payloads_are_byte_strings_in_cbor() {
    let mut bytes = Vec::new();
    ciborium::into_writer(&Payload::from(vec![1, 2, 3]), &mut bytes).unwrap();
    // Major type 2, a byte string, of length 3.
    assert_eq!(bytes, [0x43, 1, 2, 3]);
}

#[test]
fn events_without_data_read_as_their_type() {
    let started: Event = serde_json::from_value(json!({
        "runId": "wrun_01J",
        "eventId": "evnt_00000000000000000000000002",
        "eventType": "run_started",
        "createdAt": 0,
        "specVersion": 9,
    }))
    .unwrap();
    assert_eq!(started.kind, EventKind::RunStarted(None));

    let noop: Event = serde_json::from_value(json!({
        "runId": "wrun_01J",
        "eventId": "evnt_00000000000000000000000003",
        "eventType": "noop",
        "createdAt": 0,
        "specVersion": 9,
    }))
    .unwrap();
    assert_eq!(noop.kind, EventKind::Noop);
}

#[test]
fn hook_data_without_is_webhook_reads_as_a_webhook() {
    let data: HookCreatedData = serde_json::from_value(json!({"token": "abc"})).unwrap();
    assert!(data.is_webhook);
}

#[test]
fn step_telemetry_sits_beside_the_result() {
    let data = StepResultData {
        attempt: 1,
        result: Some(Payload::from(vec![0])),
        telemetry: StepTelemetry {
            ttfs: Some(12),
            optimizations: Some(vec!["preclaimedStart".into()]),
            ..Default::default()
        },
        ..Default::default()
    };
    let value = serde_json::to_value(&data).unwrap();
    assert_eq!(
        value,
        json!({"attempt": 1, "result": "AA==", "ttfs": 12, "optimizations": ["preclaimedStart"]})
    );
    round_trip(&data);
    // A float from an encoder that writes every number as one reads as
    // whole milliseconds.
    let read: StepResultData = serde_json::from_value(json!({"stso": 3.0, "rsfs": 2.6})).unwrap();
    assert_eq!(
        (read.telemetry.stso, read.telemetry.rsfs),
        (Some(3), Some(3))
    );
}

#[test]
fn events_round_trip() {
    round_trip(&step_created_event());
    round_trip(&Event {
        consumed_through: Some(1),
        ..step_created_event()
    });
    let mut created = step_created_event();
    created.kind = EventKind::RunCreated(RunCreatedData {
        workflow_name: "onboard".into(),
        input: Payload::from(b"devl[]".to_vec()),
        execution_context: [(
            "features".to_owned(),
            workflow_sdk_rs_protocol::value::Value::Object(
                [(
                    "encryption".to_owned(),
                    workflow_sdk_rs_protocol::value::Value::Bool(false),
                )]
                .into(),
            ),
        )]
        .into(),
        ..Default::default()
    });
    created.correlation_id.clear();
    round_trip(&created);
    round_trip(&WorldResult::Events(EventListResponse {
        data: vec![created],
        cursor: Some("key:evnt_1".into()),
        has_more: true,
        snapshot: Some(EventLogSnapshot {
            seq: 4,
            seq_in_band: 3,
        }),
        max_events: Some(5000),
    }));
    round_trip(&WorldCall::EventsList(EventsListInput {
        run_id: RunId::from("wrun_01J"),
        pagination: workflow_sdk_rs_protocol::client::PaginationOptions {
            cursor: Some("key:evnt_1".into()),
            limit: Some(2),
            sort_order: Some(workflow_sdk_rs_protocol::client::SortOrder::Desc),
        },
        resolve_data: workflow_sdk_rs_protocol::client::ResolveData::None,
    }));
}

#[test]
fn world_calls_name_their_rpc_method() {
    let call = WorldCall::EventsCreate(Box::new(EventsCreateInput {
        run_id: RunId::from("wrun_01J"),
        event: workflow_sdk_rs_protocol::event::CreateEventRequest {
            kind: EventKind::WaitCompleted(None),
            correlation_id: "wait_01J".into(),
            occurred_at: Some(Timestamp(5)),
            consumed_through: None,
            spec_version: SPEC_VERSION,
        },
        options: EventsCreateOptions {
            in_band: true,
            expected_seq_in_band: Some(3),
            since_cursor: Some("evnt_00000000000000000000000003".into()),
            ..Default::default()
        },
    }));
    let value = serde_json::to_value(&call).unwrap();
    assert_eq!(value["method"], "events.create");
    assert_eq!(value["input"]["event"]["eventType"], "wait_completed");
    assert_eq!(value["input"]["options"]["inBand"], true);
    assert_eq!(value["input"]["options"]["expectedSeqInBand"], 3);
    round_trip(&call);
    round_trip(&workflow_sdk_rs_protocol::worker::CommandReply::Call {
        call: Box::new(call),
    });
    let batch = WorldCall::QueueBatch(QueueBatchInput {
        queue_name: "__wkf_workflow_onboard".into(),
        items: vec![QueueBatchItem {
            message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                run_id: RunId::from("wrun_01J"),
                step_id: Some(StepId::from("step_01J")),
                ..Default::default()
            })),
            opts: QueueOptions {
                idempotency_key: "step_01J".into(),
                retention_seconds: Some(86_400.5),
                spec_version: Some(SPEC_VERSION),
                ..Default::default()
            },
        }],
    });
    assert_eq!(
        serde_json::to_value(&batch).unwrap(),
        json!({"method": "queue.queueBatch", "input": {
            "queueName": "__wkf_workflow_onboard",
            "items": [{
                "message": {"runId": "wrun_01J", "stepId": "step_01J"},
                "opts": {"idempotencyKey": "step_01J", "retentionSeconds": 86_400.5, "specVersion": SPEC_VERSION},
            }],
        }})
    );
    round_trip(&batch);
    let get = WorldCall::EventsGet(EventsGetInput {
        run_id: RunId::from("wrun_01J"),
        event_id: EventId::from("evnt_01J"),
    });
    assert_eq!(
        serde_json::to_value(&get).unwrap(),
        json!({"method": "events.get", "input": {"runId": "wrun_01J", "eventId": "evnt_01J"}})
    );
    round_trip(&get);
}

#[test]
fn worker_messages_round_trip() {
    let run = RunInfo {
        run_id: RunId::from("wrun_01J"),
        workflow_name: "onboard".into(),
        deployment_id: String::new(),
        started_at: Timestamp(10),
        root_run_id: RunId::from("wrun_01R"),
        url: "https://app.example".into(),
        encryption: true,
        stream_prefix: "strm_01J_user".into(),
        spec_version: 9,
    };
    round_trip(&Host {
        environment: "production".into(),
        capabilities: Default::default(),
        spec_version: Some(11),
        min_spec_version: Some(9),
        methods: vec!["events.createBatch".into()],
        max_queue_delay_ms: Some(Millis(82_800_000)),
        store: Some(workflow_sdk_rs_protocol::store::StoreConfig {
            tag: Some("blue".into()),
            limits: serde_json::from_value(json!({"maxEvents": 25_000, "hookRetentionDays": 30.0}))
                .unwrap(),
            conditions: true,
        }),
        registry: Registry {
            workflows: vec!["onboard".into()],
            steps: vec![RegisteredStep {
                name: "sendEmail".into(),
                max_retries: Some(0),
            }],
        },
    });
    round_trip(&DeliveryStart {
        protocol_version: PROTOCOL_VERSION,
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: run.run_id.clone(),
            hook_input: Some(HookResumeInput {
                resume_id: "01JQ8Z5K9M4N5P6Q7R8S9T0RES".into(),
                hook_id: HookId::from("hook_01J"),
                token: "t".into(),
                payload: Payload::from(b"devl[5]".to_vec()),
                payload_digest: "d5".into(),
                deployment_id: Some("dpl_a".into()),
            }),
            run_input: Some(RunInput {
                input: Payload::from(b"devl[[1]]".to_vec()),
                deployment_id: "dpl_a".into(),
                workflow_name: "onboard".into(),
                spec_version: SPEC_VERSION,
                attributes: [("region".to_string(), "eu".to_string())].into(),
                allow_reserved_attributes: true,
                start_hook: Some(StartHook {
                    token: "onboard-1".into(),
                    hook_id: None,
                    token_retention_until: None,
                    metadata: None,
                }),
                environment: "production".into(),
                ..Default::default()
            }),
            step_created_event_id: Some(EventId::from("evnt_01J")),
            step_input: Some(StepDispatchInput {
                input: Payload::from(b"devl[[7]]".to_vec()),
            }),
            run_context: Some(RunDispatchContext {
                deployment_id: "dpl_a".into(),
                spec_version: SPEC_VERSION,
                started_at: Some(Timestamp(15)),
                root_run_id: "wrun_01R".into(),
            }),
            ..Default::default()
        })),
        meta: QueueMeta {
            queue_name: "__wkf_workflow_onboard".into(),
            message_id: "msg_01J".into(),
            attempt: 1,
            delivery_count: 2,
            created_at: Some(Timestamp(18)),
            deployment_id: "dpl_a".into(),
            request_id: Some("req_1".into()),
            invocation_started_at: Some(Timestamp(5)),
        },
        now: Timestamp(20),
        entropy: Payload::from(vec![7; 32]),
        deployment_id: String::new(),
        base_url: "https://app.example".into(),
        codec: Codec::Gzip,
        node_version: "24.11.0".into(),
        dynamic_workflows: true,
        workflow_vms: vec![WorkflowVm::Node, WorkflowVm::Quickjs],
        workflow_vm: Some("quickjs".into()),
        quickjs: Some(QuickJsSettings {
            snapshot_threshold: Some("1000".into()),
            world_snapshots: true,
            run_keys: true,
            ..Default::default()
        }),
        frozen_identity: true,
        state_records: true,
        awaits_runs: true,
        runtime_deadline: Some(Timestamp(1_735_689_900_000)),
        limits: Default::default(),
        optimizations: workflow_sdk_rs_protocol::worker::Optimizations {
            turbo: Some(false),
            optimistic_inline_start: Some(false),
            optimistic_background_start: Some(true),
            retained_workflow: Some(false),
        },
        memory: workflow_sdk_rs_protocol::worker::RunMemory {
            repeated_steps: Some(workflow_sdk_rs_protocol::worker::RepeatedSteps {
                processed: 4,
                last_event_id: Some(EventId::from("evnt_01J4")),
                by_name: vec![workflow_sdk_rs_protocol::worker::StepNameCount {
                    step_name: "poll".into(),
                    count: 2,
                    open: vec!["step_01J2".into()],
                }],
                open_names: [("step_01J2".to_owned(), "poll".to_owned())].into(),
                recently_closed: vec!["step_01J1".into()],
            }),
            consumed: Some(workflow_sdk_rs_protocol::worker::ConsumedPosition {
                slot: 7,
                next_timer_at: Some(Timestamp(60_000)),
                waits_on_lock: true,
                terminal: false,
            }),
            completed_waits: vec!["wait_01J3".into()],
            invocation: Some(workflow_sdk_rs_protocol::worker::InvocationResends {
                message_id: "msg_1".into(),
                started_at: Timestamp(5),
                sent: vec![StepId::from("step_01J2")],
                too_old: vec![StepId::from("step_01J1")],
            }),
            fence_refusals: 3,
        },
    });
    round_trip(&Action::Replay {
        jobs: vec![
            Job::StartWorkflow {
                at: Timestamp(10),
                input: EncodedValue::from(b"devl[]".to_vec()),
                run: run.clone(),
                state_records: true,
            },
            Job::StepCompleted {
                at: Timestamp(15),
                correlation_id: StepId::from("step_01J"),
                output: EncodedValue::from(b"devl[1]".to_vec()),
            },
            Job::StepFailed {
                at: Timestamp(15),
                correlation_id: StepId::from("step_01K"),
                error: EncodedValue::from(b"devl[{}]".to_vec()),
            },
            Job::HookCreated {
                at: Timestamp(15),
                hook_id: HookId::from("hook_01J"),
            },
            Job::HookReceived {
                at: Timestamp(16),
                hook_id: HookId::from("hook_01J"),
                payload: EncodedValue::from(b"devl[2]".to_vec()),
                event_id: Some(EventId::from("evnt_01J")),
            },
        ],
    });
    round_trip(&Command::Step {
        step_name: "sendEmail".into(),
        input: EncodedValue::from(b"devl[]".to_vec()),
        inline: InlinePolicy::Never,
        input_error: None,
        replay_only: false,
    });
    round_trip(&Command::Step {
        step_name: "sendEmail".into(),
        input: EncodedValue::from(Vec::new()),
        inline: InlinePolicy::Auto,
        input_error: None,
        replay_only: true,
    });
    round_trip(&Command::Step {
        step_name: "sendEmail".into(),
        input: EncodedValue::from(Vec::new()),
        inline: InlinePolicy::Auto,
        input_error: Some(EncodedValue::from(b"devl[1]".to_vec())),
        replay_only: false,
    });
    round_trip(&CommandReply::StepUnrecorded);
    round_trip(&CommandReply::StepScheduled {
        correlation_id: StepId::from("step_01J"),
    });
    round_trip(&CommandReply::HookCreated {
        hook_id: HookId::from("hook_01J"),
        token: "tok".into(),
    });
    round_trip(&Command::Random { count: 2 });
    round_trip(&Command::Ulid);
    round_trip(&CommandReply::Ulid {
        ulid: "01JQ8Z5K3M4N5P6Q7R8S9T0VWX".into(),
    });
    round_trip(&Command::AwaitHookCreation {
        hook_id: HookId::from("hook_01J"),
    });
    round_trip(&Command::SetAttributes {
        changes: vec![
            AttributeChange {
                key: "phase".into(),
                value: Some("init".into()),
            },
            AttributeChange {
                key: "old".into(),
                value: None,
            },
        ],
        allow_reserved_attributes: true,
    });
    round_trip(&CommandReply::AttributesScheduled {
        attributes_id: "attr_01J".into(),
    });
    round_trip(&CommandReply::Rejected {
        message: "Attribute key must not be empty".into(),
        name: ErrorClass::FatalError,
        code: "attributes_invalid".into(),
        fields: BTreeMap::new(),
    });
    round_trip(&CommandReply::Rejected {
        message: "experimental_lock(): lock key must be a non-empty string".into(),
        name: ErrorClass::RangeError,
        code: "lock_key_empty".into(),
        fields: [("max".to_owned(), 512u64.into())].into_iter().collect(),
    });
    round_trip(&Job::AttributesSet {
        attributes_id: "attr_01J".into(),
    });
    round_trip(&CommandReply::Random {
        values: vec![0.25, 0.8125],
    });
    round_trip(&Feed {
        now: Timestamp(30),
        answers: vec![
            Answer::WorldResult {
                id: ActionId(1),
                result: Err(WorldError {
                    code: WorldErrorCode::Conflict,
                    message: "superseded".into(),
                    sentinel: "in_band_superseded".into(),
                    conflicting_run_id: None,
                    token: None,
                    claimed_by_hook_id: None,
                    retry_after: None,
                    step_id: None,
                    name: Some("InBandSupersededError".into()),
                    retry_at: None,
                    lock_tick: None,
                    lock_handoffs: Vec::new(),
                    seq: Some(5),
                    seq_in_band: Some(3),
                    status: None,
                }),
            },
            Answer::WorldResult {
                id: ActionId(2),
                result: Ok(WorldResult::Done),
            },
            Answer::Replayed {
                result: ReplayResult::Suspended {
                    observed_hooks: Some(vec![HookId::from("hook_01J")]),
                },
            },
            Answer::StepDone {
                step_id: StepId::from("step_01J"),
                outcome: StepOutcome::Failed {
                    error: EncodedValue::from(b"devl{}".to_vec()),
                    message: "boom".into(),
                    fatal: false,
                    retry_after_ms: Some(Millis(40)),
                    aborted: true,
                },
                code_started_at: Some(Timestamp(12)),
                wrote_to_run: true,
            },
            Answer::Fired { id: ActionId(3) },
            Answer::Events {
                events: vec![PushedEvent {
                    event_id: EventId::from("evnt_00000000000000000000000001"),
                    event_type: "hook_received".into(),
                    correlation_id: "hook_01J".into(),
                }],
            },
            Answer::Watched { live: true },
        ],
    });
    round_trip(&Turn {
        actions: vec![
            Action::StartStep(workflow_sdk_rs_protocol::worker::StepInvocation {
                run: run.clone(),
                step_id: StepId::from("step_01J"),
                step_name: "sendEmail".into(),
                input: EncodedValue::from(b"devl[]".to_vec()),
                attempt: 1,
                max_attempts: 1,
                started_at: Timestamp(10),
                inline: true,
                latency: Some(Box::new(workflow_sdk_rs_protocol::event::StepTelemetry {
                    stso: Some(4),
                    step_count: Some(1),
                    event_count: Some(3),
                    final_scheduling_replay: Some(1),
                    optimizations: Some(vec!["turbo".into(), "optimisticStart".into()]),
                    ..Default::default()
                })),
                awaits_run_start: true,
                state_records: true,
            }),
            Action::RunStarted,
            Action::CancelCall { id: ActionId(7) },
            Action::StepAttributes {
                step_id: StepId::from("step_01J"),
                attributes: [
                    ("workflow.resume.total_ms".to_owned(), 40i64.into()),
                    ("workflow.resume.trigger".to_owned(), "hook".into()),
                ]
                .into_iter()
                .collect(),
            },
            Action::Timer {
                id: ActionId(4),
                at: Timestamp(1),
            },
            Action::Watch {
                run_id: RunId::from("wrun_01J"),
                after_slot: 3,
            },
        ],
    });
    round_trip(&StepCommand {
        step_id: StepId::from("step_01J"),
        command: Command::SetAttributes {
            changes: vec![],
            allow_reserved_attributes: false,
        },
    });
    round_trip(&Action::Done {
        outcome: DeliveryOutcome::Redeliver {
            after: Millis(1000),
        },
        run_ended: vec![],
        lingered: Some(LingerTimes {
            wait: 0,
            step: 300,
            hook: 0,
        }),
        logs: vec![
            LogRecord {
                once: Some("events:wrun_1:0.5".into()),
                ..LogRecord::new(
                    LogLevel::Warn,
                    "Workflow run is approaching the per-run event limit",
                )
                .with("milestone", 0.5)
            },
            LogRecord::new(
                LogLevel::Debug,
                "Step function not registered, failing step",
            )
            .with("stepId", "step_1")
            .step(),
        ],
        exit_reason: Some("superseded".into()),
        handoff: false,
        turbo: true,
        turbo_skipped_message_age_ms: None,
        disable_run_ahead_live_order: false,
        disable_run_ahead: true,
        checkpoint: None,
        memory: None,
        attributes: [("workflow.noop_delivery".to_owned(), true.into())].into(),
    });
    round_trip(&Action::Done {
        outcome: DeliveryOutcome::Ack,
        run_ended: vec![RunEnded {
            run_id: RunId::from("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX"),
            workflow_name: "workflow//flows//order".into(),
            status: Status::Failed,
            error: Some(Payload::from(b"devl[]".to_vec())),
            error_code: "USER_ERROR".into(),
        }],
        lingered: None,
        logs: vec![],
        exit_reason: None,
        handoff: true,
        turbo: false,
        turbo_skipped_message_age_ms: Some(16_000),
        disable_run_ahead_live_order: true,
        disable_run_ahead: false,
        checkpoint: Some(workflow_sdk_rs_protocol::sandbox::CheckpointDone {
            capture: Some(workflow_sdk_rs_protocol::sandbox::CheckpointCapture {
                persist: true,
                park: true,
                events_cursor: "c_12".into(),
                event_count: 12,
                slot_tracked: true,
                never_marked: false,
                fed_through_slot: Some(12),
                events_since_persisted: 0,
                scan: None,
            }),
            evict: false,
            delete: false,
            forget: false,
            below_threshold: Some(false),
            parked_miss: Some("gap".into()),
            telemetry: Some(workflow_sdk_rs_protocol::sandbox::CheckpointTelemetry {
                restored: Some(workflow_sdk_rs_protocol::sandbox::CheckpointSource::Parked),
                tail_load: true,
                fallback_reason: None,
            }),
        }),
        memory: Some(Default::default()),
        attributes: Default::default(),
    });
    round_trip(&Action::WorldCall {
        id: ActionId(5),
        call: WorldCall::StreamsClose(StreamsCloseInput {
            run_id: RunId::from("wrun_hc_c1"),
            name: "__health_check__c1".into(),
        }),
        once: Some("wait:wait_1:100:s5".into()),
    });
    round_trip(&Command::RandomBytes { count: 4 });
    round_trip(&Command::Uuid);
    round_trip(&CommandReply::Bytes {
        bytes: Payload::from(vec![1, 2]),
    });
    round_trip(&CommandReply::Uuid {
        uuid: "00000000-0000-4000-8000-000000000000".into(),
    });
    round_trip(&PureCall::Route {
        message: QueuePayload::Invoke(Box::default()),
        spec_version: Some(9),
    });
    round_trip(&PureReply::Frames {
        values: vec![EncodedValue::from(b"devl[1]".to_vec())],
        rest: Payload::from(vec![0, 0]),
    });
}

#[test]
fn variant_fields_are_camel_case() {
    let outcome = StepOutcome::Failed {
        error: EncodedValue::from(b"[1]".to_vec()),
        message: "boom".into(),
        fatal: false,
        retry_after_ms: Some(Millis(40)),
        aborted: false,
    };
    assert_eq!(
        serde_json::to_value(&outcome).unwrap(),
        json!({"type": "failed", "error": "WzFd", "message": "boom", "fatal": false, "retryAfterMs": 40, "aborted": false})
    );
    let outcome = StepOutcome::NotRun {
        after: Millis(1000),
    };
    assert_eq!(
        serde_json::to_value(&outcome).unwrap(),
        json!({"type": "notRun", "after": 1000})
    );
    let job = Job::WaitCompleted {
        at: Timestamp(1),
        correlation_id: WaitId("wait_1".into()),
    };
    assert_eq!(
        serde_json::to_value(&job).unwrap(),
        json!({"type": "waitCompleted", "at": 1, "correlationId": "wait_1"})
    );
}

#[test]
fn results_are_tagged_ok_or_err() {
    let ok = Answer::WorldResult {
        id: ActionId(1),
        result: Ok(WorldResult::Done),
    };
    assert_eq!(
        serde_json::to_value(&ok).unwrap(),
        json!({"type": "worldResult", "id": 1, "result": {"ok": "done"}})
    );
    let batch = WorldResult::QueuedBatch(vec![Err(WorldError {
        code: WorldErrorCode::Conflict,
        message: "taken".into(),
        sentinel: String::new(),
        conflicting_run_id: None,
        token: None,
        claimed_by_hook_id: None,
        retry_after: None,
        step_id: None,
        name: None,
        retry_at: None,
        lock_tick: None,
        lock_handoffs: Vec::new(),
        seq: None,
        seq_in_band: None,
        status: None,
    })]);
    assert_eq!(
        serde_json::to_value(&batch).unwrap(),
        json!({"queuedBatch": [{"err": {"code": "conflict", "message": "taken"}}]})
    );
    round_trip(&batch);
}

#[test]
fn times_read_from_whole_floats() {
    use workflow_sdk_rs_protocol::time::{Millis, Timestamp};

    let mut float = Vec::new();
    ciborium::into_writer(&1_742_984_115_076.0_f64, &mut float).unwrap();
    let read: Timestamp = ciborium::from_reader(float.as_slice()).unwrap();
    assert_eq!(read, Timestamp(1_742_984_115_076));
    let read: Millis = serde_json::from_str("1500.0").unwrap();
    assert_eq!(read, Millis(1500));

    assert!(serde_json::from_str::<Timestamp>("1.5").is_err());
    assert!(serde_json::from_str::<Millis>("-1").is_err());
    assert!(serde_json::from_str::<Timestamp>("\"1\"").is_err());
}

#[test]
fn rate_limits_and_locks_round_trip() {
    let at = Timestamp(1_000);
    let kinds = [
        EventKind::RateCreated(RateCreatedData {
            key: "api".into(),
            limit: 5,
            period_ms: 60_000,
            expires_at: Timestamp(61_000),
            burst: Some(2),
            acquire_at: Some(at),
            ..Default::default()
        }),
        EventKind::RateAcquired(RateAcquiredData {
            key: Some("api".into()),
            ..Default::default()
        }),
        EventKind::RateFailed(RateFailedData {
            key: "api".into(),
            limit: 5,
            period_ms: 60_000,
            ..Default::default()
        }),
        EventKind::LockCreated(LockCreatedData {
            key: "db".into(),
            concurrency: 1,
            lease_ttl_ms: 60_000,
            retry_at: Some(at),
            creator_message_id: "msg_1".into(),
            ..Default::default()
        }),
        EventKind::LockAcquired(LockAcquiredData {
            fencing_token: Some(3),
            lease_expires_at: Some(Timestamp(61_000)),
            ..Default::default()
        }),
        EventKind::LockReleased(LockReleasedData {
            fencing_token: 3,
            acquired_slot: Some(0),
            released: Some(true),
            lease_expired: Some(false),
        }),
        EventKind::LockFailed(LockFailedData {
            reason: "withdrawn".into(),
            created_slot: Some(4),
            ..Default::default()
        }),
    ];
    for kind in kinds {
        let mut event = step_created_event();
        event.correlation_id = "lock_01J".into();
        event.kind = kind;
        round_trip(&event);
    }
    round_trip(&Command::RateLimit {
        key: "api".into(),
        limit: 5,
        period_ms: 60_000,
        expires_at: Timestamp(61_000),
        burst: None,
        allow_reserved_key: false,
    });
    round_trip(&Command::Lock {
        key: "db".into(),
        concurrency: 2,
        lease_ttl_ms: 60_000,
        allow_reserved_key: true,
    });
    round_trip(&Command::ReleaseLock {
        lock_id: "lock_01J".into(),
    });
    round_trip(&CommandReply::RateScheduled {
        rate_id: "rate_01J".into(),
    });
    round_trip(&CommandReply::LockScheduled {
        lock_id: "lock_01J".into(),
    });
    round_trip(&Job::RateAcquired {
        at,
        rate_id: "rate_01J".into(),
    });
    round_trip(&Job::RateFailed {
        at,
        rate_id: "rate_01J".into(),
        acquire_at: Some(Timestamp(5_000)),
    });
    round_trip(&Job::LockAcquired {
        at,
        lock_id: "lock_01J".into(),
        fencing_token: 3,
        lease_expires_at: Timestamp(61_000),
    });
    round_trip(&Job::LockFailed {
        at,
        lock_id: "lock_01J".into(),
        reason: "max_concurrency".into(),
        max_concurrency: Some(4),
    });
    round_trip(&Job::LockReleased {
        at,
        lock_id: "lock_01J".into(),
        released: true,
        lease_expired: false,
    });
    let handoff = LockHandoff {
        run_id: RunId("wrun_2".into()),
        correlation_id: "lock_01K".into(),
        fencing_token: 4,
        workflow_name: Some("sync".into()),
        deployment_id: None,
    };
    round_trip(&EventResult {
        event: Some(step_created_event()),
        events: Vec::new(),
        has_more: false,
        cursor: Some("evnt_00000000000000000000000004".into()),
        run: None,
        step: None,
        hook: None,
        wait: None,
        step_created: false,
        allocated: Some(1),
        max_events: None,
        lock_handoffs: vec![handoff.clone()],
        lock_tick: Some(LockTickRef {
            id: "tick_1".into(),
            at,
        }),
    });
    round_trip(&WorldError {
        code: WorldErrorCode::TooEarly,
        message: "not yet".into(),
        sentinel: String::new(),
        conflicting_run_id: None,
        token: None,
        claimed_by_hook_id: None,
        retry_after: None,
        step_id: None,
        name: None,
        retry_at: Some(Timestamp(9_000)),
        lock_tick: None,
        lock_handoffs: vec![handoff],
        seq: None,
        seq_in_band: None,
        status: None,
    });
    // A lock call without concurrency or lease takes the SDK's defaults.
    let lock: Command = serde_json::from_value(json!({"type": "lock", "key": "db"})).unwrap();
    assert_eq!(
        lock,
        Command::Lock {
            key: "db".into(),
            concurrency: 1,
            lease_ttl_ms: 3_600_000,
            allow_reserved_key: false,
        }
    );
}

#[test]
fn lock_ticks_round_trip() {
    use workflow_sdk_rs_protocol::world::{LockTickResult, LocksTickInput};
    let tick = LockTickPayload {
        id: "q:db".into(),
        deployment_id: "dpl_a".into(),
        ..Default::default()
    };
    let arm = WorldCall::Queue(Box::new(QueueInput {
        queue_name: "__wkf_workflow_$lock-ticks".into(),
        message: QueuePayload::LockTick(tick.clone()),
        opts: QueueOptions {
            deployment_id: "dpl_a".into(),
            idempotency_key: "lock-tick:q:db:15000".into(),
            delay_seconds: Some(5.0),
            ..Default::default()
        },
    }));
    assert_eq!(
        serde_json::to_value(&arm).unwrap()["input"]["message"],
        json!({"__lockTick": true, "id": "q:db", "deploymentId": "dpl_a"})
    );
    round_trip(&arm);
    round_trip(&WorldCall::LocksTick(LocksTickInput {
        id: "q:db".into(),
        deployment_id: "dpl_a".into(),
    }));
    round_trip(&WorldResult::LockTick(LockTickResult {
        lock_handoffs: vec![LockHandoff {
            run_id: RunId("wrun_2".into()),
            correlation_id: "lock_01K".into(),
            fencing_token: 4,
            workflow_name: None,
            deployment_id: Some("dpl_b".into()),
        }],
        next: Some(LockTickRef {
            id: "q:db".into(),
            at: Timestamp(20_000),
        }),
    }));
    // A tick's delivery carries no run message.
    let start: DeliveryStart = serde_json::from_value(json!({
        "protocolVersion": PROTOCOL_VERSION,
        "message": {"__lockTick": true, "id": "q:db", "deploymentId": "dpl_a"},
        "meta": {"queueName": "__wkf_workflow_$lock-ticks", "messageId": "msg_1", "attempt": 1},
        "now": 1,
        "entropy": "",
    }))
    .unwrap();
    assert_eq!(start.message, QueuePayload::LockTick(tick));
    assert!(start.invoke().is_none());
    round_trip(&start);
}

#[test]
fn waits_round_trip() {
    use workflow_sdk_rs_protocol::worker::{Action, ActionId, Answer, Limits};
    round_trip(&Action::Timer {
        id: ActionId(7),
        at: Timestamp(12_015),
    });
    round_trip(&Answer::Fired { id: ActionId(7) });
    round_trip(&Limits {
        rate_wait: Some(Millis(0)),
        orchestrator_poll_interval: Some(Millis(2_000)),
        orchestrator_feed_poll_interval: Some(Millis(10_000)),
        ..Default::default()
    });
}

#[test]
fn client_calls_name_their_rpc_method() {
    use workflow_sdk_rs_protocol::client::{
        ClientCall, PaginationOptions, ResolveData, RunsListInput, SortOrder,
    };
    use workflow_sdk_rs_protocol::status::Status;

    let call = ClientCall::RunsList(RunsListInput {
        workflow_name: Some("order".into()),
        status: Some(vec![Status::Running]),
        pagination: PaginationOptions {
            cursor: None,
            limit: Some(5),
            sort_order: Some(SortOrder::Asc),
        },
        resolve_data: ResolveData::None,
    });
    assert_eq!(
        serde_json::to_value(&call).unwrap(),
        json!({
            "method": "runs.list",
            "input": {
                "workflowName": "order",
                "status": ["running"],
                "pagination": {"limit": 5, "sortOrder": "asc"},
                "resolveData": "none",
            },
        })
    );
    assert_eq!(call.method(), "runs.list");
    // Omitted options read as their defaults.
    let call: ClientCall = serde_json::from_value(json!({
        "method": "steps.list",
        "input": {"runId": "wrun_1"},
    }))
    .unwrap();
    assert_eq!(call.method(), "steps.list");
}

#[test]
fn client_messages_round_trip() {
    use std::collections::BTreeMap;
    use workflow_sdk_rs_protocol::client::*;
    use workflow_sdk_rs_protocol::entities::Hook;
    use workflow_sdk_rs_protocol::event::EventType;
    use workflow_sdk_rs_protocol::status::{Status, WaitStatus};

    let run = RunId::from("wrun_01JAAAAAAAAAAAAAAAAAAAAAAA");
    let pagination = PaginationOptions {
        cursor: Some("2026-01-01T00:00:00.000Z|wrun_1".into()),
        limit: Some(10),
        sort_order: Some(SortOrder::Desc),
    };
    let calls = vec![
        ClientCall::RunsList(RunsListInput::default()),
        ClientCall::RunsList(RunsListInput {
            workflow_name: None,
            status: Some(vec![]),
            pagination: pagination.clone(),
            resolve_data: ResolveData::None,
        }),
        ClientCall::RunsSetAttributes(RunsSetAttributesInput {
            run_id: run.clone(),
            changes: vec![
                AttributeChange {
                    key: "tier".into(),
                    value: Some("gold".into()),
                },
                AttributeChange {
                    key: "old".into(),
                    value: None,
                },
            ],
            allow_reserved_attributes: true,
        }),
        ClientCall::RunsDeleteDataMany(RunsDeleteDataManyInput {
            run_ids: vec![run.clone()],
        }),
        ClientCall::StepsGet(StepsGetInput {
            run_id: run.clone(),
            step_id: StepId::from("step_1"),
            resolve_data: ResolveData::All,
        }),
        ClientCall::StepsList(StepsListInput {
            run_id: run.clone(),
            pagination: pagination.clone(),
            resolve_data: ResolveData::None,
        }),
        ClientCall::EventsListByCorrelationId(EventsListByCorrelationIdInput {
            run_id: run.clone(),
            correlation_id: "step_1".into(),
            pagination: PaginationOptions::default(),
            resolve_data: ResolveData::All,
        }),
        ClientCall::HooksGet(HooksGetInput {
            hook_id: HookId::from("hook_1"),
            resolve_data: ResolveData::None,
        }),
        ClientCall::HooksList(HooksListInput {
            run_id: Some(run.clone()),
            pagination: pagination.clone(),
            resolve_data: ResolveData::All,
        }),
        ClientCall::StreamsClose(StreamsCloseInput {
            run_id: run.clone(),
            name: "out".into(),
        }),
        ClientCall::StreamsGetChunks(StreamsGetChunksInput {
            run_id: run.clone(),
            name: "out".into(),
            cursor: Some("3".into()),
            start_index: Some(-2),
            limit: Some(50),
            wait: Some(Millis(1000)),
        }),
        ClientCall::StreamsGetInfo(StreamsGetInfoInput {
            run_id: run.clone(),
            name: "out".into(),
        }),
        ClientCall::StreamsList(StreamsListInput {
            run_id: run.clone(),
        }),
        ClientCall::AnalyticsRunsGet(AnalyticsRunsGetInput {
            run_id: run.clone(),
        }),
        ClientCall::AnalyticsRunsList(AnalyticsRunsListInput {
            workflow_name: Some("order".into()),
            status: Some(Status::Completed),
            start_time: Some(Timestamp(1)),
            end_time: Some(Timestamp(2)),
            attributes: BTreeMap::from([("tier".into(), "gold".into())]),
            pagination: pagination.clone(),
        }),
        ClientCall::AnalyticsAttributesList(AnalyticsAttributesListInput {
            workflow_name: None,
            start_time: Some(Timestamp(1)),
            end_time: None,
            pagination: PaginationOptions::default(),
        }),
        ClientCall::AnalyticsStepsGet(AnalyticsStepsGetInput {
            run_id: run.clone(),
            step_id: StepId::from("step_1"),
        }),
        ClientCall::AnalyticsStepsList(AnalyticsStepsListInput {
            run_id: run.clone(),
            pagination: pagination.clone(),
        }),
        ClientCall::AnalyticsEventsGet(AnalyticsEventsGetInput {
            run_id: run.clone(),
            event_id: EventId::for_slot(1),
        }),
        ClientCall::AnalyticsEventsGetMany(AnalyticsEventsGetManyInput {
            run_id: run.clone(),
            event_ids: vec![EventId::for_slot(1), EventId::for_slot(2)],
        }),
        ClientCall::AnalyticsEventsList(AnalyticsEventsListInput {
            run_id: run.clone(),
            event_type: Some(EventType::StepCreated),
            correlation_id: Some("step_1".into()),
            pagination: PaginationOptions::default(),
        }),
        ClientCall::AnalyticsEventsListByCorrelationId(AnalyticsEventsListByCorrelationIdInput {
            run_id: run.clone(),
            correlation_id: "hook_1".into(),
            pagination: PaginationOptions::default(),
        }),
        ClientCall::AnalyticsHooksGet(AnalyticsHooksGetInput {
            hook_id: HookId::from("hook_1"),
            run_id: Some(run.clone()),
        }),
        ClientCall::AnalyticsHooksList(AnalyticsHooksListInput {
            run_id: run.clone(),
            pagination: PaginationOptions::default(),
        }),
        ClientCall::AnalyticsWaitsGet(AnalyticsWaitsGetInput {
            run_id: run.clone(),
            wait_id: "wait_1".into(),
        }),
        ClientCall::AnalyticsWaitsList(AnalyticsWaitsListInput {
            run_id: run.clone(),
            status: Some(WaitStatus::Waiting),
            pagination: PaginationOptions::default(),
        }),
    ];
    for call in &calls {
        round_trip(call);
        let value = serde_json::to_value(call).unwrap();
        assert_eq!(value["method"], call.method());
    }

    let hook: Hook = serde_json::from_value(json!({
        "runId": run.0, "hookId": "hook_1", "token": "t",
        "resumeContext": {"workflowName": "order", "runSpecVersion": 9}, "isWebhook": false,
        "specVersion": 9, "createdAt": 1,
    }))
    .unwrap();
    let mut stripped = step_created_event();
    stripped.strip_data();
    let results = vec![
        ClientResult::Runs(PaginatedResponse::default()),
        ClientResult::Attributes(BTreeMap::from([("tier".into(), "gold".into())])),
        ClientResult::DeletedData(DeleteRunsDataResult {
            summary: DeleteDataSummary::of(&[
                DeleteRunDataResult::new(run.clone(), DeleteDataOutcome::Deleted),
                DeleteRunDataResult {
                    reason: Some("run_not_terminal".into()),
                    status: Some(Status::Running),
                    ..DeleteRunDataResult::new(run.clone(), DeleteDataOutcome::Skipped)
                },
            ]),
            results: vec![DeleteRunDataResult {
                code: Some("internal_error".into()),
                retryable: Some(true),
                ..DeleteRunDataResult::new(run.clone(), DeleteDataOutcome::Failed)
            }],
        }),
        ClientResult::CorrelatedEvents(PaginatedResponse {
            data: vec![step_created_event()],
            cursor: None,
            has_more: false,
            page_info: Some(PageInfo {
                current_lookback_days: 7.0,
                max_lookback_days: 30.0,
                current_window_start: Timestamp(1),
                max_window_start: Timestamp(0),
                upgrade_available: true,
            }),
        }),
        ClientResult::Hook(Box::new(hook.clone())),
        ClientResult::Hooks(PaginatedResponse {
            data: vec![hook],
            cursor: Some("c".into()),
            has_more: true,
            page_info: None,
        }),
        ClientResult::StreamChunks(StreamChunksResponse {
            data: vec![StreamChunk {
                index: 0,
                data: Payload::from(b"hi".to_vec()),
            }],
            cursor: Some("1".into()),
            has_more: false,
            done: true,
        }),
        ClientResult::StreamInfo(StreamInfoResponse {
            tail_index: -1,
            done: false,
        }),
        ClientResult::StreamNames(vec!["out".into()]),
        ClientResult::AnalyticsRun(Box::new(AnalyticsRun {
            run_id: run.clone(),
            status: Status::Completed,
            deployment_id: "dpl".into(),
            workflow_name: "order".into(),
            spec_version: Some(SPEC_VERSION),
            attributes: BTreeMap::new(),
            created_at: Timestamp(1),
            updated_at: Timestamp(2),
            started_at: Some(Timestamp(1)),
            completed_at: Some(Timestamp(2)),
            error_code: None,
            workflow_core_version: Some("1.0.0".into()),
            workflow_encryption_enabled: Some(false),
        })),
        ClientResult::AnalyticsAttributes(PaginatedResponse {
            data: vec![AnalyticsAttributeKey {
                key: "tier".into(),
                run_count: 2,
                first_seen_at: Timestamp(1),
                last_seen_at: Timestamp(2),
            }],
            cursor: None,
            has_more: false,
            page_info: None,
        }),
        ClientResult::AnalyticsEventsByIds(vec![AnalyticsEvent {
            run_id: run.clone(),
            event_id: EventId::for_slot(1),
            event_type: EventType::HookCreated,
            correlation_id: Some("hook_1".into()),
            entity_id: None,
            step_name: None,
            workflow_name: "order".into(),
            deployment_id: "dpl".into(),
            spec_version: Some(SPEC_VERSION),
            run_created_at: Timestamp(1),
            created_at: Timestamp(2),
            region: None,
            vercel_id: None,
            request_id: None,
            compute_instance_id: None,
            resume_at: None,
            retry_after: None,
            error_code: None,
            workflow_core_version: None,
            is_webhook: Some(true),
            is_system: Some(false),
            workflow_encryption_enabled: None,
        }]),
        ClientResult::AnalyticsHooks(PaginatedResponse {
            data: vec![AnalyticsHook {
                run_id: run.clone(),
                hook_id: HookId::from("hook_1"),
                status: AnalyticsHookStatus::Received,
                created_at: Timestamp(1),
                updated_at: Timestamp(2),
                received_at: Some(Timestamp(2)),
                disposed_at: None,
                is_webhook: Some(false),
                is_system: Some(false),
                workflow_core_version: None,
                workflow_encryption_enabled: None,
            }],
            ..PaginatedResponse::default()
        }),
        ClientResult::AnalyticsWait(Box::new(AnalyticsWait {
            run_id: run.clone(),
            wait_id: "wait_1".into(),
            status: WaitStatus::Completed,
            resume_at: Some(Timestamp(5)),
            created_at: Timestamp(1),
            updated_at: Timestamp(5),
            completed_at: Some(Timestamp(5)),
            workflow_core_version: None,
            workflow_encryption_enabled: None,
        })),
        ClientResult::AnalyticsStep(Box::new(AnalyticsStep {
            run_id: run.clone(),
            step_id: StepId::from("step_1"),
            step_name: Some("send".into()),
            status: Status::Running,
            attempt: Some(1),
            created_at: Timestamp(1),
            updated_at: Timestamp(1),
            started_at: None,
            completed_at: None,
            retry_after: None,
            error_code: None,
            workflow_core_version: None,
            workflow_encryption_enabled: None,
            compute_instance_id: None,
        })),
        ClientResult::Done,
    ];
    for result in &results {
        round_trip(result);
    }
    round_trip(&Features {
        analytics: true,
        delete_data: true,
        max_queue_delay_ms: Some(82_800_000),
        ..Default::default()
    });
}

#[test]
fn stripped_events_leave_out_their_payloads() {
    let mut event = step_created_event();
    event.strip_data();
    assert_eq!(
        serde_json::to_value(&event).unwrap()["data"],
        json!({"stepName": "sendEmail", "inline": false})
    );
}

#[test]
fn an_event_read_without_its_payload_has_empty_data() {
    let event = |event_type: &str| {
        let read = json!({
            "runId": "wrun_1", "eventId": "evnt_00000000000000000000000004",
            "eventType": event_type, "correlationId": "step_1",
            "createdAt": 1_760_000_000_000_i64, "specVersion": 9
        });
        serde_json::from_value::<Event>(read).unwrap().kind
    };
    assert_eq!(
        event("step_completed"),
        EventKind::StepCompleted(Default::default())
    );
    assert_eq!(event("wait_completed"), EventKind::WaitCompleted(None));
    assert_eq!(event("noop"), EventKind::Noop);
}

#[test]
fn world_rules_round_trip() {
    use workflow_sdk_rs_protocol::rules::{
        RulesAnswer, RulesDecision, RulesNext, RulesRead, RulesRecord, RulesStart, RulesWrite,
    };

    let run_id = "wrun_01JAAAAAAAAAAAAAAAAAAAAAAA";
    let run = json!({
        "runId": run_id, "workflowName": "order", "status": "running",
        "deploymentId": "dpl_1", "specVersion": 9,
        "createdAt": 1_760_000_000_000_i64, "updatedAt": 1_760_000_000_000_i64,
        "input": "ZGV2bFsxXQ=="
    });
    let step = json!({
        "runId": run_id, "stepId": "step_1", "stepName": "sendEmail", "status": "pending",
        "attempt": 0, "specVersion": 9,
        "createdAt": 1_760_000_000_000_i64, "updatedAt": 1_760_000_000_000_i64
    });
    let wait = json!({
        "waitId": format!("{run_id}-wait_1"), "runId": run_id, "status": "waiting",
        "resumeAt": 1_760_000_001_000_i64, "specVersion": 9,
        "createdAt": 1_760_000_000_000_i64, "updatedAt": 1_760_000_000_000_i64
    });
    let hook = json!({
        "runId": run_id, "hookId": "hook_1", "token": "tok", "specVersion": 9,
        "isWebhook": false, "isSystem": false,
        "createdAt": 1_760_000_000_000_i64,
        "resumeContext": {"deploymentId": "dpl_1", "workflowName": "order", "runSpecVersion": 9}
    });
    let owner =
        json!({"hookId": "hook_1", "runId": run_id, "retentionUntil": 1_760_000_100_000_i64});
    let disposal =
        json!({"runId": run_id, "forceClaimedBy": {"runId": "wrun_2", "hookId": "hook_2"}});
    let lock_key = json!({
        "lastToken": 2, "lastSeq": 3,
        "entries": [{
            "runId": run_id, "correlationId": "lock_1", "status": "held", "concurrency": 1,
            "leaseTtlMs": 60_000, "wake": {"deploymentId": "dpl_1", "workflowName": "order"},
            "seq": 1, "fencingToken": 2, "grantedAtMs": 1_760_000_000_000_i64,
            "heldAtMs": 1_760_000_000_000_i64, "leaseExpiresAtMs": 1_760_000_060_000_i64
        }]
    });
    let lock_call = json!({
        "runId": run_id, "correlationId": "lock_1", "tag": "", "key": "k", "concurrency": 1,
        "leaseTtlMs": 60_000,
        "closed": {"reason": "released", "fencingToken": 2, "closedAtMs": 1_760_000_000_000_i64}
    });
    let event = serde_json::to_value(step_created_event()).unwrap();

    let start: RulesStart = serde_json::from_value(json!({
        "call": {"method": "events.create", "input": {"runId": run_id, "event": event}},
        "now": 1_760_000_000_000_i64,
        "limits": {"maxEvents": 25_000, "hookRetentionDays": 30.0},
        "tag": "blue"
    }))
    .unwrap();
    round_trip(&start);
    let batch: RulesStart = serde_json::from_value(json!({
        "call": {"method": "events.createBatch", "input": {
            "runId": run_id, "inBand": true, "expectedSeqInBand": 1, "events": [event]
        }},
        "now": 1_760_000_000_000_i64,
        "limits": {"maxEvents": 25_000, "hookRetentionDays": 30.0}
    }))
    .unwrap();
    round_trip(&batch);
    let tick: RulesStart = serde_json::from_value(json!({
        "call": {"method": "locks.tick", "input": {"id": "lk:db", "deploymentId": "dpl_1"}},
        "now": 1_760_000_000_000_i64,
        "limits": {
            "maxEvents": 25_000, "hookRetentionDays": 30.0, "maxLockWaiters": 1000,
            "maxLockConcurrency": 64, "maxRunEndRecords": 90
        }
    }))
    .unwrap();
    assert_eq!(tick.limits.max_lock_waiters, Some(1000));
    assert_eq!(tick.limits.max_lock_concurrency, Some(64));
    assert_eq!(tick.limits.max_run_end_records, Some(90));
    round_trip(&tick);
    let reclaim: RulesStart = serde_json::from_value(json!({
        "call": {"method": "runs.reclaim", "input": {"runId": run_id}},
        "now": 1_760_000_000_000_i64,
        "limits": {"maxEvents": 25_000, "hookRetentionDays": 30.0, "maxRunEndRecords": 90}
    }))
    .unwrap();
    round_trip(&reclaim);
    let delete_data: RulesStart = serde_json::from_value(json!({
        "call": {"method": "runs.deleteData", "input": {"runId": run_id}},
        "now": 1_760_000_000_000_i64,
        "limits": {"maxEvents": 25_000, "hookRetentionDays": 30.0}
    }))
    .unwrap();
    round_trip(&delete_data);
    let expire: RulesStart = serde_json::from_value(json!({
        "call": {"method": "runs.expire", "input": {"runId": run_id}},
        "now": 1_760_000_000_000_i64,
        "limits": {
            "maxEvents": 25_000, "hookRetentionDays": 30.0,
            "dataRetentionMs": 86_400_000, "metadataRetentionMs": 604_800_000_i64
        }
    }))
    .unwrap();
    assert_eq!(expire.limits.data_retention_ms, Some(86_400_000));
    assert_eq!(expire.limits.metadata_retention_ms, Some(604_800_000));
    round_trip(&expire);
    // An encoder may write a whole number of days as an integer.
    let limits: workflow_sdk_rs_protocol::rules::RulesLimits =
        serde_json::from_value(json!({"maxEvents": 1, "hookRetentionDays": 30})).unwrap();
    assert_eq!(limits.hook_retention_days, 30.0);

    let reads: Vec<RulesRead> = serde_json::from_value(json!([
        {"type": "run", "runId": run_id},
        {"type": "runAnyTag", "runId": run_id},
        {"type": "lastSlot", "runId": run_id},
        {"type": "step", "runId": run_id, "stepId": "step_1"},
        {"type": "wait", "runId": run_id, "correlationId": "wait_1"},
        {"type": "hook", "hookId": "hook_1"},
        {"type": "runHooks", "runId": run_id},
        {"type": "token", "token": "tok"},
        {"type": "disposal", "hookId": "hook_1"},
        {"type": "resume", "runId": run_id, "resumeId": "r1"},
        {"type": "startHookRejection", "runId": run_id},
        {"type": "eventAt", "runId": run_id, "slot": 2},
        {"type": "findEvent", "runId": run_id, "correlationId": "hook_1", "eventType": "hook_created"},
        {"type": "correlationAfter", "runId": run_id, "correlationId": "rate_1", "after": 3},
        {"type": "events", "runId": run_id, "after": 1, "before": 5},
        {"type": "lockKey", "key": "k", "tag": ""},
        {"type": "lockCall", "runId": run_id, "correlationId": "lock_1"},
        {"type": "runLockCalls", "runId": run_id},
        {"type": "rateKey", "key": "k"},
        {"type": "lockTick", "id": "lk:db"},
        {"type": "runPayloads", "runId": run_id},
        {"type": "stepPayloads", "runId": run_id, "stepId": "step_1"},
        {"type": "hookPayloads", "hookId": "hook_1"}
    ]))
    .unwrap();
    round_trip(&RulesNext::Read {
        reads: reads.clone(),
    });
    round_trip(&workflow_sdk_rs_protocol::store::CallNext::Read {
        reads: reads.clone(),
    });
    round_trip(&workflow_sdk_rs_protocol::worker::Action::Read { reads });

    let answers: Vec<RulesRecord> = serde_json::from_value(json!([
        {"type": "none"},
        {"type": "run", "record": {"run": run, "eventCount": 4, "seqInBand": 2}},
        {"type": "run", "record": {"run": run, "eventCount": 4, "seqInBand": 2, "dataPurged": true}},
        {"type": "slot", "slot": 4},
        {"type": "step", "step": step},
        {"type": "wait", "wait": wait},
        {"type": "hook", "hook": hook},
        {"type": "hooks", "hooks": [hook]},
        {"type": "token", "owner": owner},
        {"type": "disposal", "disposal": disposal},
        {"type": "resume", "resume": {"hookId": "hook_1", "slot": 5, "payloadDigest": "abc"}},
        {"type": "startHookRejection", "rejection": {"token": "tok", "conflictingRunId": "wrun_2"}},
        {"type": "event", "event": event},
        {"type": "events", "events": [event]},
        {"type": "lockKey", "state": lock_key},
        {"type": "lockCall", "call": lock_call},
        {"type": "lockCalls", "calls": [lock_call]},
        {"type": "rateKey", "state": {"tatUs": 1_760_000_000_000_000_i64}},
        {"type": "lockTick", "tick": {"key": "db", "tag": "blue"}},
        {"type": "swept"}
    ]))
    .unwrap();
    round_trip(&workflow_sdk_rs_protocol::store::StoreAnswer::Records {
        records: answers.clone(),
    });
    round_trip(&RulesAnswer { answers });

    let writes: Vec<RulesWrite> = serde_json::from_value(json!([
        {"type": "putRun", "record": {"run": run, "eventCount": 4, "seqInBand": 2}},
        {"type": "putStep", "step": step},
        {"type": "putWait", "correlationId": "wait_1", "wait": wait},
        {"type": "deleteRunWaits", "runId": run_id},
        {"type": "putHook", "hook": hook},
        {"type": "deleteHook", "hookId": "hook_1"},
        {"type": "putToken", "token": "tok", "owner": owner},
        {"type": "deleteToken", "token": "tok"},
        {"type": "putDisposal", "hookId": "hook_1", "disposal": disposal},
        {"type": "putResume", "runId": run_id, "resumeId": "r1",
            "resume": {"hookId": "hook_1", "slot": 5}},
        {"type": "putStartHookRejection", "runId": run_id,
            "rejection": {"token": "tok", "conflictingRunId": "wrun_2"}},
        {"type": "putLockKey", "key": "k", "tag": "", "state": lock_key},
        {"type": "putLockCall", "call": lock_call},
        {"type": "putRateKey", "key": "k", "state": {"tatUs": 5}},
        {"type": "purgeRun", "runId": run_id},
        {"type": "purgeRun", "runId": run_id, "purgedBefore": true},
        {"type": "purgeStepWrite", "runId": run_id, "stepId": "step_1", "slot": 6},
        {"type": "deleteRun", "runId": run_id},
        {"type": "putLockTick", "id": "lk:db", "key": "db", "tag": "", "deploymentId": "dpl_1"}
    ]))
    .unwrap();
    store_round_trip(&writes, run_id);
    let decision = RulesDecision {
        events: vec![step_created_event()],
        writes,
        result: None,
        error: Some(
            serde_json::from_value(json!({
                "code": "conflict", "sentinel": "entity_conflict", "message": "Step \"step_1\" already created"
            }))
            .unwrap(),
        ),
        ..RulesDecision::default()
    };
    round_trip(&RulesNext::Done {
        decision: Box::new(decision),
    });
    let tick: RulesDecision = serde_json::from_value(json!({
        "writes": [{"type": "putLockKey", "key": "k", "tag": "", "state": lock_key}],
        "result": {"lockTick": {
            "lockHandoffs": [{"runId": "wrun_2", "correlationId": "lock_1", "fencingToken": 3,
                "workflowName": "order", "deploymentId": "dpl_1"}],
            "next": {"id": "lk:db", "at": 1_760_000_065_000_i64}
        }},
        "reclaimPending": run_id
    }))
    .unwrap();
    round_trip(&RulesNext::Done {
        decision: Box::new(tick),
    });
    let reclaimed: RulesDecision = serde_json::from_value(json!({
        "writes": [{"type": "putLockCall", "call": lock_call}],
        "result": "done",
        "lockHandoffs": [{"runId": "wrun_2", "correlationId": "lock_1", "fencingToken": 3}],
        "reclaimPending": run_id
    }))
    .unwrap();
    assert_eq!(reclaimed.lock_handoffs.len(), 1);
    round_trip(&RulesNext::Done {
        decision: Box::new(reclaimed),
    });
    let deleted: RulesDecision = serde_json::from_value(json!({
        "writes": [{"type": "purgeRun", "runId": run_id, "purgedBefore": true}],
        "result": {"runDataDeleted": {"runId": run_id, "outcome": "already_deleted"}}
    }))
    .unwrap();
    round_trip(&RulesNext::Done {
        decision: Box::new(deleted),
    });
    let skipped: RulesDecision = serde_json::from_value(json!({
        "result": {"runDataDeleted": {"runId": run_id, "outcome": "skipped",
            "reason": "run_not_terminal", "status": "running"}}
    }))
    .unwrap();
    round_trip(&RulesNext::Done {
        decision: Box::new(skipped),
    });
    let expired: RulesDecision = serde_json::from_value(json!({
        "writes": [
            {"type": "putLockCall", "call": lock_call},
            {"type": "deleteHook", "hookId": "hook_1"},
            {"type": "deleteRun", "runId": run_id}
        ],
        "result": {"runExpired": {"purged": true, "hooksDeleted": 1, "deleted": true,
            "nextAt": 1_760_000_065_000_i64}},
        "lockHandoffs": [{"runId": "wrun_2", "correlationId": "lock_1", "fencingToken": 3}],
        "reclaimPending": run_id
    }))
    .unwrap();
    round_trip(&RulesNext::Done {
        decision: Box::new(expired),
    });
    let ended: RulesDecision = serde_json::from_value(json!({
        "result": "done",
        "reclaimPending": run_id,
        "expireAt": 1_760_003_600_000_i64
    }))
    .unwrap();
    assert_eq!(ended.expire_at, Some(Timestamp(1_760_003_600_000)));
    round_trip(&RulesNext::Done {
        decision: Box::new(ended),
    });
    let nothing: RulesDecision =
        serde_json::from_value(json!({"result": {"runExpired": {}}})).unwrap();
    round_trip(&RulesNext::Done {
        decision: Box::new(nothing),
    });
}

#[test]
fn sandbox_messages_round_trip() {
    use workflow_sdk_rs_protocol::entities::Run;
    use workflow_sdk_rs_protocol::sandbox::{
        CheckpointLoad, CheckpointSource, OpenHook, SandboxOperation, SandboxResult,
    };
    round_trip(&Action::SandboxReplay {
        engine: WorkflowVm::Quickjs,
        run: Some(Box::new(Run {
            run_id: RunId::from("wrun_01J"),
            workflow_name: "onboard".into(),
            status: Status::Running,
            input: None,
            output: None,
            error: None,
            error_code: String::new(),
            attributes: Default::default(),
            deployment_id: "dpl_1".into(),
            encryption_public_key: String::new(),
            spec_version: 9,
            created_at: Timestamp(10),
            updated_at: Timestamp(10),
            started_at: Some(Timestamp(11)),
            completed_at: None,
            execution_context: [(
                "workflowVm".to_owned(),
                workflow_sdk_rs_protocol::value::Value::String("quickjs".into()),
            )]
            .into_iter()
            .collect(),
            expired_at: None,
            start_hook: None,
        })),
        restore: Some(CheckpointSource::Storage),
        tail_load: true,
        events: vec![step_created_event()],
    });
    round_trip(&Action::SandboxReplay {
        engine: WorkflowVm::Quickjs,
        run: None,
        restore: None,
        tail_load: false,
        events: Vec::new(),
    });
    round_trip(&Action::LoadCheckpoint {
        engine: WorkflowVm::Quickjs,
        run: Box::new(Run {
            run_id: RunId::from("wrun_01J"),
            workflow_name: "onboard".into(),
            status: Status::Running,
            input: None,
            output: None,
            error: None,
            error_code: String::new(),
            attributes: Default::default(),
            deployment_id: "dpl_1".into(),
            encryption_public_key: String::new(),
            spec_version: 9,
            created_at: Timestamp(10),
            updated_at: Timestamp(10),
            started_at: Some(Timestamp(11)),
            completed_at: None,
            execution_context: Default::default(),
            expired_at: None,
            start_hook: None,
        }),
    });
    for result in [
        CheckpointLoad::Missing,
        CheckpointLoad::Unusable {
            stored: true,
            reason: Some("format_mismatch".into()),
        },
        CheckpointLoad::Loaded {
            events_cursor: "c_9".into(),
            event_count: 9,
        },
    ] {
        round_trip(&Answer::CheckpointLoaded { result });
    }
    let operations = vec![
        SandboxOperation::Step {
            correlation_id: "step_01J".into(),
            step_id: "charge".into(),
            input: Some(EncodedValue::from(b"devl[[1]]".to_vec())),
            serialization_error: None,
            has_created_event: false,
        },
        SandboxOperation::Wait {
            correlation_id: "wait_01J".into(),
            resume_at: Timestamp(20),
            has_created_event: true,
        },
        SandboxOperation::Rate {
            correlation_id: "rate_01J".into(),
            key: "k".into(),
            limit: 5,
            period_ms: 60_000,
            burst: Some(2),
            expires_at: Timestamp(30),
            allow_reserved_key: false,
            has_created_event: true,
            resume_at: Some(Timestamp(25)),
            created_slot: Some(4),
        },
        SandboxOperation::Lock {
            correlation_id: "lock_01J".into(),
            key: "k".into(),
            concurrency: 1,
            lease_ttl_ms: 1_000,
            allow_reserved_key: true,
            has_created_event: false,
            retry_at: None,
            created_slot: None,
        },
        SandboxOperation::LockRelease {
            correlation_id: "lock_01J".into(),
            key: "k".into(),
            fencing_token: 3,
            acquired_slot: Some(6),
            has_created_event: false,
        },
        SandboxOperation::Hook {
            correlation_id: "hook_01J".into(),
            token: "abrt_01J".into(),
            token_retention_until: Some(Timestamp(40)),
            is_webhook: false,
            force: false,
            metadata: None,
            has_created_event: true,
            start_hook: false,
            is_system: true,
            is_abort_signal: true,
            abort_requested: true,
            abort_payload: Some(EncodedValue::from(b"devl[{}]".to_vec())),
            disposed: false,
            has_get_conflict_awaiter: false,
        },
        SandboxOperation::Attribute {
            correlation_id: "attr_01J".into(),
            changes: vec![AttributeChange {
                key: "stage".into(),
                value: Some("one".into()),
            }],
            allow_reserved_attributes: false,
            has_created_event: false,
        },
        SandboxOperation::HookDispose {
            correlation_id: "hook_01J".into(),
            token: Some("t".into()),
            has_created_event: false,
        },
    ];
    for result in [
        SandboxResult::Suspended {
            operations: operations.clone(),
            open_hooks: Some(vec![OpenHook {
                correlation_id: "hook_01J".into(),
                token: "t".into(),
                observed: true,
                is_system: false,
                disposed: false,
            }]),
            read_clock: true,
        },
        SandboxResult::Completed {
            output: EncodedValue::from(b"devl[1]".to_vec()),
            operations: operations.clone(),
        },
        SandboxResult::Failed {
            error: EncodedValue::from(b"devl[{}]".to_vec()),
            error_code: "USER_ERROR".into(),
            operations: Vec::new(),
            report: Some(ThrownError {
                name: "TypeError".into(),
                message: "x is not a function".into(),
                stack: Some("TypeError: x is not a function\n    at order".into()),
                cause: None,
            }),
        },
        SandboxResult::Diverged {
            message: "Replay divergence".into(),
            event_id: Some("evnt_1".into()),
        },
    ] {
        round_trip(&Answer::SandboxReplayed { result });
    }
    let json = serde_json::to_value(&operations[5]).unwrap();
    assert_eq!(json["type"], "hook");
    assert_eq!(json["isAbortSignal"], true);
    assert_eq!(json["hasCreatedEvent"], true);
    assert_eq!(
        serde_json::to_value(WorkflowVm::Quickjs).unwrap(),
        "quickjs"
    );
}

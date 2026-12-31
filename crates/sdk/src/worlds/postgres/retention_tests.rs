//! The storage's retention.

use std::collections::BTreeSet;
use std::time::Duration;

use serde_json::Value;
use sqlx::Row;
use workflow_sdk_rs_core::rules::refused_from;
use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult, StreamsGetChunksInput};
use workflow_sdk_rs_protocol::ids::RunId;
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::{StreamsWriteMultiInput, WorldCall};

use crate::worlds::postgres::config::Settings;
use crate::worlds::postgres::retention::{Retention, sweep_within};
use crate::worlds::postgres::testing::{database_url, drop_storage, open, schema};
use crate::worlds::postgres::world::Storage;
use crate::worlds::postgres::{Config, PostgresWorld};

#[tokio::test(flavor = "multi_thread")]
async fn retention_deletes_data_then_runs_and_refuses_late_writes() {
    let Some(url) = database_url() else {
        return;
    };
    let day: i64 = 86_400_000;
    let world = open(
        &url,
        "retention",
        Config {
            data_retention: Some(std::time::Duration::from_millis(day as u64)),
            metadata_retention: Some(std::time::Duration::from_millis(7 * day as u64)),
            ..Config::default()
        },
    )
    .await;
    // Two runs that end, one with a stream.
    let t0 = 1_742_984_105_076_i64;
    for run in [
        "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA",
        "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWB",
    ] {
        for (i, event) in [
            serde_json::json!({"eventType": "run_created", "specVersion": 9, "data": {"deploymentId": "d", "workflowName": "w", "input": "AQID"}}),
            serde_json::json!({"eventType": "run_started", "specVersion": 9}),
            serde_json::json!({"eventType": "run_completed", "specVersion": 9, "data": {"output": "BAU="}}),
        ]
        .into_iter()
        .enumerate()
        {
            let call: WorldCall = serde_json::from_value(serde_json::json!({
                "method": "events.create",
                "input": {"runId": run, "event": event, "options": {}},
            }))
            .unwrap();
            world
                .call(Timestamp(t0 + i as i64), call)
                .await
                .unwrap_or_else(|error| panic!("{run} [{i}]: {error:?}"));
        }
    }
    world
        .call(
            Timestamp(t0),
            WorldCall::StreamsWriteMulti(StreamsWriteMultiInput {
                run_id: RunId("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA".into()),
                name: "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA-out".into(),
                chunks: vec![b"x".to_vec().into()],
            }),
        )
        .await
        .unwrap();
    let writers = async || {
        let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM {}.workflow_stream_writers",
            crate::worlds::postgres::schema::ident(&world.db.schema)
        )))
        .fetch_one(&world.db.pool)
        .await
        .unwrap();
        sqlx::Row::get::<i64, _>(&rows, 0)
    };
    let position = crate::worlds::streamer::WriterPosition {
        writer_id: "wrtr_1",
        chunk_seq: 0,
    };
    let duplicate = crate::worlds::postgres::streamer::append(
        &world.db,
        "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA",
        "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA-out",
        &[b"y".to_vec().into()],
        false,
        Some(position),
    )
    .await
    .ok();
    assert_eq!(duplicate, Some(false));
    assert_eq!(writers().await, 1);
    let run = |id: &'static str| {
        let world = world.clone();
        async move {
            world
                .call(
                    Timestamp(t0),
                    WorldCall::RunsGet(workflow_sdk_rs_protocol::world::RunsGetInput {
                        run_id: RunId(id.into()),
                        ..Default::default()
                    }),
                )
                .await
        }
    };
    let workflow_sdk_rs_protocol::world::WorldResult::Run(stored) =
        run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap()
    else {
        panic!()
    };
    assert!(stored.input.is_some() && stored.output.is_some());

    // Within the data retention, the sweep keeps everything.
    world.sweep(Timestamp(t0 + day / 2), None).await.unwrap();
    let workflow_sdk_rs_protocol::world::WorldResult::Run(stored) =
        run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap()
    else {
        panic!()
    };
    assert!(stored.output.is_some());

    // Past it, the runs' data is deleted, and their streams end empty.
    world.sweep(Timestamp(t0 + 2 * day), None).await.unwrap();
    let workflow_sdk_rs_protocol::world::WorldResult::Run(stored) =
        run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap()
    else {
        panic!()
    };
    assert!(
        stored.input.is_none() && stored.output.is_none(),
        "{stored:?}"
    );
    assert!(stored.expired_at.is_some());
    let ClientResult::StreamChunks(page) = world
        .client_call(
            Timestamp(t0),
            ClientCall::StreamsGetChunks(StreamsGetChunksInput {
                run_id: RunId("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA".into()),
                name: "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA-out".into(),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(page.data.is_empty() && page.done);
    assert_eq!(writers().await, 0);
    let events = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {}.workflow_events WHERE run_id = 'wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA' AND type = 'run_completed' AND payload_cbor IS NOT NULL",
        crate::worlds::postgres::schema::ident(&world.db.schema)
    )))
    .fetch_one(&world.db.pool)
    .await
    .unwrap();
    assert_eq!(sqlx::Row::get::<i64, _>(&events, 0), 0);

    // Past the metadata retention, the runs are deleted, and a late write
    // to one is refused as a write to an ended run.
    world.sweep(Timestamp(t0 + 8 * day), None).await.unwrap();
    let error = run("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA").await.unwrap_err();
    assert_eq!(
        error.code,
        workflow_sdk_rs_protocol::world::WorldErrorCode::NotFound
    );
    let late = |event: Value| {
        let world = world.clone();
        async move {
            let call: WorldCall = serde_json::from_value(serde_json::json!({
                "method": "events.create",
                "input": {"runId": "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWB", "event": event, "options": {}},
            }))
            .unwrap();
            world.call(Timestamp(t0 + 9 * day), call).await.unwrap_err()
        }
    };
    let started = late(serde_json::json!({"eventType": "run_started", "specVersion": 9})).await;
    assert_eq!(started.sentinel, "run_expired", "{started:?}");
    let step = late(serde_json::json!({"eventType": "step_completed", "specVersion": 9, "correlationId": "step_1", "data": {"result": "AQ=="}})).await;
    assert_eq!(
        step.code,
        workflow_sdk_rs_protocol::world::WorldErrorCode::Conflict,
        "{step:?}"
    );
    drop_storage(world).await;
}

/// A day, in milliseconds.
const DAY: i64 = 86_400_000;

/// When the seeded runs are swept, past the window of their IDs.
const NOW: i64 = 1_742_984_105_076 + 30 * DAY;

/// A run as the sweep finds it. The default ended ten days before [`NOW`],
/// in the World's app, without a hook.
#[derive(Clone, Debug)]
struct Seed {
    status: &'static str,
    completed_at: Option<i64>,
    app_prefix: Option<String>,
    job_prefix: Option<String>,
    deployment_id: &'static str,
    /// The token retention of each of its hooks.
    hooks: Vec<Option<i64>>,
}

impl Seed {
    fn new(world: &Storage) -> Self {
        Seed {
            status: "completed",
            completed_at: Some(NOW - 10 * DAY),
            app_prefix: Some(world.db.scope.clone()),
            job_prefix: Some(world.db.scope.clone()),
            deployment_id: "postgres",
            hooks: Vec::new(),
        }
    }
}

/// Runs SQL that names the World's schema as `workflow.`.
async fn execute(world: &Storage, sql: &str) {
    let mut text = world.db.sql();
    text.push(sql);
    sqlx::raw_sql(sqlx::AssertSqlSafe(text.into_string()))
        .execute(&world.db.pool)
        .await
        .unwrap_or_else(|error| panic!("{error}: {sql}"));
}

/// The text column a query reads, in SQL that names the World's schema as
/// `workflow.`.
async fn texts(world: &Storage, sql: &str) -> Vec<String> {
    let mut text = world.db.sql();
    text.push(sql);
    sqlx::raw_sql(sqlx::AssertSqlSafe(text.into_string()))
        .fetch_all(&world.db.pool)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn run_ids(world: &Storage) -> BTreeSet<String> {
    let ids = texts(world, "SELECT id FROM workflow.workflow_runs").await;
    ids.into_iter().collect()
}

/// The ID of the `n`th seeded run, whose time is 30 days before [`NOW`].
fn seed_id(n: usize) -> String {
    format!("wrun_01JQ8Z5K3M{n:016}")
}

/// Stores the runs, each with data and an event, and returns their IDs.
async fn seed(world: &Storage, seeds: &[Seed]) -> Vec<String> {
    let ids: Vec<String> = (0..seeds.len()).map(seed_id).collect();
    let mut runs = Vec::new();
    let mut hooks = Vec::new();
    let at = |at: i64| format!("TIMESTAMPTZ 'epoch' + {at} * INTERVAL '1 millisecond'");
    let text = |value: &Option<String>| value.as_ref().map_or("NULL".into(), |v| format!("'{v}'"));
    for (id, seed) in ids.iter().zip(seeds) {
        runs.push(format!(
            "('{id}', '{}', '{}', 'w', '9', '\\x00', {}, {}, {})",
            seed.deployment_id,
            seed.status,
            text(&seed.app_prefix),
            text(&seed.job_prefix),
            seed.completed_at.map_or("NULL".into(), at),
        ));
        for (n, until) in seed.hooks.iter().enumerate() {
            hooks.push(format!(
                "('{id}', 'hook_{id}_{n}', 'token_{id}_{n}', '', '', '', {})",
                until.map_or("NULL".into(), at)
            ));
        }
    }
    execute(
        world,
        &format!(
            "INSERT INTO workflow.workflow_runs (id, deployment_id, status, name, spec_version, input_cbor, app_prefix, job_prefix, completed_at) VALUES {};
             INSERT INTO workflow.workflow_events (id, type, run_id) SELECT 'evnt_' || right(id, 16), 'run_completed', id FROM workflow.workflow_runs",
            runs.join(", ")
        ),
    )
    .await;
    if !hooks.is_empty() {
        execute(
            world,
            &format!(
                "INSERT INTO workflow.workflow_hooks (run_id, hook_id, token, owner_id, project_id, environment, token_retention_until) VALUES {}",
                hooks.join(", ")
            ),
        )
        .await;
    }
    ids
}

fn keep_runs(days: u64) -> Config {
    Config {
        metadata_retention: Some(Duration::from_millis(days * DAY as u64)),
        ..Config::default()
    }
}

/// Every combination of a run's end, status, app and hooks: the sweep
/// deletes the runs world-postgres's selects, with their rows, and no other.
#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_deletes_the_runs_that_are_due_and_no_other() {
    let Some(url) = database_url() else {
        return;
    };
    let week = 7 * DAY;
    for (name, data, metadata) in [
        ("exact_runs", false, true),
        ("exact_data", true, false),
        ("exact_both", true, true),
        ("exact_none", false, false),
    ] {
        let retention = |on: bool| on.then(|| Duration::from_millis(week as u64));
        let config = Config {
            data_retention: retention(data),
            metadata_retention: retention(metadata),
            ..Config::default()
        };
        let world = open(&url, name, config).await;
        let scope = world.db.scope.clone();
        let own = Some(scope.clone());
        let hour = 3_600_000;
        // The app and job prefix, the deployment, and whether the run is the
        // World's own app's.
        let scopes = [
            (own.clone(), own.clone(), "postgres", true),
            (own.clone(), Some(format!("{scope}d1_")), "d1", true),
            (Some("other_".into()), own.clone(), "postgres", false),
            (Some(format!("{scope}2_")), None, "postgres", false),
            (Some(String::new()), own.clone(), "postgres", false),
            (None, None, "postgres", true),
            (None, own, "postgres", true),
            (None, Some(format!("{scope}d1_")), "d1", true),
            (None, Some(format!("{scope}d1_")), "d2", false),
            (None, Some(format!("{scope}postgres_")), "postgres", false),
            (None, Some("other_".into()), "postgres", false),
        ];
        let ends = [
            (Some(NOW - week - DAY), true),
            (Some(NOW - week), true),
            (Some(NOW - week + hour), false),
            (Some(NOW), false),
            (None, false),
        ];
        // The hooks, and whether one still retains its token.
        let hooks: [(Vec<Option<i64>>, bool); 6] = [
            (vec![], false),
            (vec![None], false),
            (vec![Some(NOW)], false),
            (vec![Some(NOW - DAY), Some(NOW)], false),
            (vec![Some(NOW + 1)], true),
            (vec![Some(NOW), Some(NOW + hour)], true),
        ];
        let mut seeds = Vec::new();
        let mut due = Vec::new();
        for (app_prefix, job_prefix, deployment_id, is_own) in &scopes {
            for (completed_at, past) in ends {
                let statuses: &[&str] = match completed_at {
                    Some(_) => &["completed", "failed", "cancelled"],
                    None => &["pending", "running"],
                };
                for status in statuses {
                    for (hooks, retained) in &hooks {
                        seeds.push(Seed {
                            status,
                            completed_at,
                            app_prefix: app_prefix.clone(),
                            job_prefix: job_prefix.clone(),
                            deployment_id,
                            hooks: hooks.clone(),
                        });
                        due.push((*is_own && past, *retained));
                    }
                }
            }
        }
        // A run that ended a millisecond too late.
        seeds.push(Seed {
            completed_at: Some(NOW - week + 1),
            ..Seed::new(&world)
        });
        due.push((false, false));
        let ids = seed(&world, &seeds).await;
        let chosen = |pick: &dyn Fn(bool, bool) -> bool| -> BTreeSet<String> {
            let chosen = ids.iter().zip(&due).filter(|(_, due)| pick(due.0, due.1));
            chosen.map(|(id, _)| id.clone()).collect()
        };
        let kept = chosen(&|due, retained| !(metadata && due && !retained));
        let purged = chosen(&|due, retained| data && due && (retained || !metadata));

        world.sweep(Timestamp(NOW), None).await.unwrap();

        assert_eq!(run_ids(&world).await, kept, "{name}");
        let events = texts(&world, "SELECT run_id FROM workflow.workflow_events").await;
        assert_eq!(events.into_iter().collect::<BTreeSet<_>>(), kept, "{name}");
        let swept = texts(&world, "SELECT run_id FROM workflow.workflow_swept_runs").await;
        let deleted: BTreeSet<_> = ids.iter().filter(|id| !kept.contains(*id)).collect();
        assert_eq!(swept.iter().collect::<BTreeSet<_>>(), deleted, "{name}");
        let without_data = texts(
            &world,
            "SELECT id FROM workflow.workflow_runs WHERE input_cbor IS NULL AND expired_at IS NOT NULL",
        )
        .await;
        assert_eq!(
            without_data.into_iter().collect::<BTreeSet<_>>(),
            purged,
            "{name}"
        );
        let retained = texts(
            &world,
            &format!("SELECT DISTINCT run_id FROM workflow.workflow_hooks WHERE token_retention_until > TIMESTAMPTZ 'epoch' + {NOW} * INTERVAL '1 millisecond'"),
        )
        .await;
        let hooked = ids.iter().zip(&due).filter(|(_, due)| due.1);
        assert_eq!(
            retained.into_iter().collect::<BTreeSet<_>>(),
            hooked.map(|(id, _)| id.clone()).collect(),
            "{name}"
        );
        drop_storage(world).await;
    }
}

/// More runs than a batch keep their place at its head: those whose hook
/// retains its token, and those whose deletion fails, each tried once.
#[tokio::test(flavor = "multi_thread")]
async fn runs_the_sweep_keeps_hold_back_no_other() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "stalled", keep_runs(7)).await;
    let (retained, failing, due) = (1_000, 1_000, 1_100);
    let seeds: Vec<Seed> = (0..retained + failing + due)
        .map(|n| Seed {
            // Many end at the same time.
            completed_at: Some(NOW - 10 * DAY + (n / 700) as i64),
            hooks: (n < retained)
                .then_some(Some(NOW + DAY))
                .into_iter()
                .collect(),
            ..Seed::new(&world)
        })
        .collect();
    let ids = seed(&world, &seeds).await;
    execute(
        &world,
        &format!(
            "CREATE SEQUENCE workflow.tries;
             CREATE FUNCTION workflow.refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM nextval(TG_ARGV[0]); RAISE 'refused'; END $$;
             CREATE TRIGGER refuse BEFORE DELETE ON workflow.workflow_runs FOR EACH ROW WHEN (OLD.id >= '{}' AND OLD.id < '{}') EXECUTE FUNCTION workflow.refuse('workflow.tries')",
            ids[retained],
            ids[retained + failing]
        ),
    )
    .await;
    world.sweep(Timestamp(NOW), None).await.unwrap();
    assert_eq!(
        run_ids(&world).await,
        ids[..retained + failing].iter().cloned().collect()
    );
    let tries = "SELECT last_value::text FROM workflow.tries";
    assert_eq!(texts(&world, tries).await, [failing.to_string()]);

    // What failed goes once it can, and what is retained once it isn't.
    execute(&world, "DROP TRIGGER refuse ON workflow.workflow_runs").await;
    world.sweep(Timestamp(NOW), None).await.unwrap();
    assert_eq!(
        run_ids(&world).await,
        ids[..retained].iter().cloned().collect()
    );
    world.sweep(Timestamp(NOW + DAY), None).await.unwrap();
    assert_eq!(run_ids(&world).await, BTreeSet::new());
    drop_storage(world).await;
}

/// A batch of runs whose data deletion fails is tried once, and holds back
/// neither the other data deletions nor the runs' own.
#[tokio::test(flavor = "multi_thread")]
async fn failing_data_deletions_hold_back_no_other() {
    let Some(url) = database_url() else {
        return;
    };
    let config = Config {
        data_retention: Some(Duration::from_millis(DAY as u64)),
        ..keep_runs(7)
    };
    let world = open(&url, "stalled_data", config).await;
    let ended = |days: i64| Seed {
        completed_at: Some(NOW - days * DAY),
        ..Seed::new(&world)
    };
    let seeds: Vec<Seed> = (0..150)
        .map(|n| ended(if n < 100 { 6 } else { 5 }))
        .chain((0..5).map(|_| ended(8)))
        .collect();
    let ids = seed(&world, &seeds).await;
    execute(
        &world,
        &format!(
            "CREATE SEQUENCE workflow.tries;
             CREATE FUNCTION workflow.refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM nextval(TG_ARGV[0]); RAISE 'refused'; END $$;
             CREATE TRIGGER refuse BEFORE UPDATE ON workflow.workflow_runs FOR EACH ROW WHEN (OLD.id < '{}') EXECUTE FUNCTION workflow.refuse('workflow.tries')",
            ids[100]
        ),
    )
    .await;
    world.sweep(Timestamp(NOW), None).await.unwrap();
    assert_eq!(
        run_ids(&world).await,
        ids[..150].iter().cloned().collect::<BTreeSet<_>>()
    );
    let with_data = "SELECT id FROM workflow.workflow_runs WHERE expired_at IS NULL ORDER BY id";
    assert_eq!(texts(&world, with_data).await, ids[..100]);
    let tries = "SELECT last_value::text FROM workflow.tries";
    assert_eq!(texts(&world, tries).await, ["100"]);
    drop_storage(world).await;
}

/// A run whose ID could still create it is kept past the retention, and
/// holds back none that ended after it.
#[tokio::test(flavor = "multi_thread")]
async fn runs_are_kept_while_their_id_could_create_them() {
    let Some(url) = database_url() else {
        return;
    };
    let config = Config {
        metadata_retention: Some(Duration::from_secs(3_600)),
        ..Config::default()
    };
    let world = open(&url, "window", config).await;
    // The IDs' time, and a run of it that ends two hours later.
    let created = refused_from(&seed_id(0)).unwrap().0 - DAY - 1;
    let seeds = vec![
        Seed {
            completed_at: Some(created + DAY / 12),
            ..Seed::new(&world)
        };
        1_001
    ];
    let mut kept: BTreeSet<String> = seed(&world, &seeds).await.into_iter().collect();
    // One created a day before the others, with a region's tag, ends last.
    let old = "wrun_41JQ6CRFFM0000000000000000";
    assert!(refused_from(old).unwrap().0 < created);
    let last = seed_id(1_000);
    execute(
        &world,
        &format!("UPDATE workflow.workflow_runs SET id = '{old}', completed_at = completed_at + INTERVAL '1 second' WHERE id = '{last}'"),
    )
    .await;
    kept.remove(&last);
    // The last instant an ID is taken.
    world
        .sweep(Timestamp(created + DAY / 2), None)
        .await
        .unwrap();
    assert_eq!(run_ids(&world).await, kept);
    world
        .sweep(Timestamp(created + DAY + 1), None)
        .await
        .unwrap();
    assert_eq!(run_ids(&world).await, BTreeSet::new());
    drop_storage(world).await;
}

/// Past its budget, a sweep starts no further batch: each half gets one,
/// oldest first, and later sweeps go on.
#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_stops_at_its_budget() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "budget", keep_runs(7)).await;
    let seeds: Vec<Seed> = (0..1_150)
        .map(|n| Seed {
            completed_at: Some(NOW - 10 * DAY + n),
            ..Seed::new(&world)
        })
        .collect();
    let ids = seed(&world, &seeds).await;
    let sweep = async |data: bool, metadata: bool| {
        let retention = |on: bool| on.then_some(7 * DAY as u64);
        let retention = Retention {
            data_ms: retention(data),
            metadata_ms: retention(metadata),
        };
        let now = Timestamp(NOW);
        sweep_within(&world.db, retention, now, None, Duration::ZERO)
            .await
            .unwrap();
    };
    let purged = "SELECT id FROM workflow.workflow_runs WHERE expired_at IS NOT NULL ORDER BY id";
    sweep(true, false).await;
    assert_eq!(texts(&world, purged).await, ids[..100]);
    assert_eq!(run_ids(&world).await.len(), 1_150);
    sweep(true, true).await;
    assert_eq!(texts(&world, purged).await, Vec::<String>::new());
    assert_eq!(
        run_ids(&world).await,
        ids[1_000..].iter().cloned().collect::<BTreeSet<_>>()
    );
    sweep(false, true).await;
    assert_eq!(run_ids(&world).await, BTreeSet::new());
    drop_storage(world).await;
}

/// Two workers that sweep at once delete each due run once, and keep the
/// rest.
#[tokio::test(flavor = "multi_thread")]
async fn two_sweeps_at_once_delete_each_run_once() {
    let Some(url) = database_url() else {
        return;
    };
    let config = Config {
        data_retention: Some(Duration::from_millis(DAY as u64)),
        ..keep_runs(7)
    };
    let world = open(&url, "two", config).await;
    let seeds: Vec<Seed> = (0..300)
        .map(|n| Seed {
            completed_at: Some(NOW - if n % 3 == 0 { 2 } else { 10 } * DAY),
            ..Seed::new(&world)
        })
        .collect();
    let ids = seed(&world, &seeds).await;
    let deletions = "CREATE TABLE workflow.deletions (id varchar);
        CREATE FUNCTION workflow.deleted() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN EXECUTE format('INSERT INTO %I.deletions VALUES ($1)', TG_TABLE_SCHEMA) USING OLD.id; RETURN OLD; END $$;
        CREATE TRIGGER deleted AFTER DELETE ON workflow.workflow_runs FOR EACH ROW EXECUTE FUNCTION workflow.deleted()";
    execute(&world, deletions).await;
    let (first, second) = tokio::join!(
        world.sweep(Timestamp(NOW), None),
        world.sweep(Timestamp(NOW), None)
    );
    first.unwrap();
    second.unwrap();
    let kept = ids.iter().step_by(3).cloned().collect();
    assert_eq!(run_ids(&world).await, kept);
    assert_eq!(
        texts(&world, "SELECT id FROM workflow.deletions")
            .await
            .len(),
        200
    );
    let purged = "SELECT id FROM workflow.workflow_runs WHERE expired_at IS NOT NULL";
    assert_eq!(texts(&world, purged).await.len(), 100);
    drop_storage(world).await;
}

/// Events written to ended runs race the sweep that deletes them: none leaves
/// a row behind, and each to a run the sweep keeps is stored.
#[tokio::test(flavor = "multi_thread")]
async fn late_writes_during_a_sweep_leave_nothing_of_a_deleted_run() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "late", keep_runs(7)).await;
    let created = refused_from(&seed_id(0)).unwrap().0 - DAY;
    let create = async |run: &str, at: i64, event: Value| {
        let call: WorldCall = serde_json::from_value(serde_json::json!({
            "method": "events.create",
            "input": {"runId": run, "event": event, "options": {}},
        }))
        .unwrap();
        world.call(Timestamp(at), call).await
    };
    let step = |kind: &str, id: &str, data: Value| serde_json::json!({"eventType": kind, "specVersion": 9, "correlationId": id, "data": data});
    // A step's ID is its own in the whole table.
    let step_id = |n: usize| format!("step_{n}");
    let ids: Vec<String> = (0..80).map(seed_id).collect();
    for (n, run) in ids.iter().enumerate() {
        let started = [
            serde_json::json!({"eventType": "run_created", "specVersion": 9, "data": {"deploymentId": "d", "workflowName": "w", "input": "AQID"}}),
            serde_json::json!({"eventType": "run_started", "specVersion": 9}),
            step(
                "step_created",
                &step_id(n),
                serde_json::json!({"stepName": "s", "input": "AQID"}),
            ),
            step("step_started", &step_id(n), serde_json::json!({})),
        ];
        for event in started {
            create(run, created, event).await.unwrap();
        }
        // Every fourth ends within the retention.
        let ended = if n % 4 == 0 { NOW - DAY } else { created };
        let event = serde_json::json!({"eventType": "run_completed", "specVersion": 9, "data": {"output": "BAU="}});
        create(run, ended, event).await.unwrap();
    }
    let write = async |n: usize| {
        // Spread over the sweep.
        tokio::time::sleep(Duration::from_millis(n as u64 * 3)).await;
        let run = &ids[n];
        let result = step(
            "step_completed",
            &step_id(n),
            serde_json::json!({"result": "AQ=="}),
        );
        create(run, NOW, result).await.is_ok()
    };
    let writes = futures_util::future::join_all((0..ids.len()).map(write));
    let (swept, stored) = tokio::join!(world.sweep(Timestamp(NOW), None), writes);
    swept.unwrap();
    let kept: BTreeSet<String> = ids.iter().step_by(4).cloned().collect();
    assert_eq!(run_ids(&world).await, kept);
    for table in ["workflow_events", "workflow_steps", "workflow_event_slots"] {
        let of = format!("SELECT DISTINCT run_id FROM workflow.{table}");
        let of: BTreeSet<String> = texts(&world, &of).await.into_iter().collect();
        assert_eq!(of, kept, "{table}");
    }
    assert!(stored.iter().step_by(4).all(|stored| *stored));
    let results =
        "SELECT DISTINCT run_id FROM workflow.workflow_events WHERE type = 'step_completed'";
    assert_eq!(texts(&world, results).await.len(), kept.len());
    drop_storage(world).await;
}

/// A run handed a lock slot by the sweep is woken at once, so a sweep that a
/// shutdown cuts short later loses no handoff, and leaves the run it was
/// deleting whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_cut_short_has_woken_the_runs_it_handed_slots() {
    let Some(url) = database_url() else {
        return;
    };
    let (name, graphile) = (schema("cut"), schema("graphile_cut"));
    let config = || Config {
        connection_string: Some(url.clone()),
        schema: Some(name.clone()),
        graphile_schema: Some(graphile.clone()),
        skip_workers: true,
        ..keep_runs(7)
    };
    let connect = async || {
        PostgresWorld::connect(Settings::new(config()).unwrap())
            .await
            .unwrap()
    };
    let world = connect().await;
    let storage = world.storage();
    // `wrun_..A` holds a lock that `wrun_..B` waits for, then ends without
    // releasing it, as a run whose release was lost.
    let t0 = 1_742_984_105_076_i64;
    let [holder, waiter] = ["A", "B"].map(|end| format!("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VW{end}"));
    for run in [&holder, &waiter] {
        for (i, event) in [
            serde_json::json!({"eventType": "run_created", "specVersion": 11, "data": {"deploymentId": "d", "workflowName": "w", "input": "AQID"}}),
            serde_json::json!({"eventType": "run_started", "specVersion": 11}),
            serde_json::json!({"eventType": "lock_created", "specVersion": 11, "correlationId": "lock_1", "data": {"key": "db", "concurrency": 1, "leaseTtlMs": 60_000}}),
        ]
        .into_iter()
        .enumerate()
        {
            // The orchestrator's own write, after `run_created`.
            let options = match i {
                2 => serde_json::json!({"inBand": true, "expectedSeqInBand": 1}),
                _ => serde_json::json!({}),
            };
            let call: WorldCall = serde_json::from_value(serde_json::json!({
                "method": "events.create",
                "input": {"runId": run, "event": event, "options": options},
            }))
            .unwrap();
            storage
                .call(Timestamp(t0 + i as i64), call)
                .await
                .unwrap_or_else(|error| panic!("{run} [{i}]: {error:?}"));
        }
    }
    let stuck = seed_id(0);
    execute(
        storage,
        &format!(
            "UPDATE workflow.workflow_runs SET status = 'completed', completed_at = TIMESTAMPTZ 'epoch' + {t0} * INTERVAL '1 millisecond' WHERE id = '{holder}';
             INSERT INTO workflow.workflow_runs (id, deployment_id, status, name, spec_version, app_prefix, completed_at) SELECT '{stuck}', 'd', 'completed', 'w', '9', app_prefix, completed_at + INTERVAL '1 second' FROM workflow.workflow_runs WHERE id = '{holder}';
             INSERT INTO workflow.workflow_events (id, type, run_id) VALUES ('evnt_1', 'run_completed', '{stuck}')"
        ),
    )
    .await;
    // Another transaction holds the second run, where the sweep waits.
    let mut other = storage.db.pool.begin().await.unwrap();
    let held = format!(
        "SELECT 1 FROM {}.workflow_runs WHERE id = '{stuck}' FOR UPDATE",
        crate::worlds::postgres::schema::ident(&storage.db.schema)
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(held))
        .execute(&mut *other)
        .await
        .unwrap();
    let sweeping = tokio::spawn({
        let (storage, jobs) = (storage.clone(), world.jobs().clone());
        async move { storage.sweep(Timestamp(NOW), Some(&jobs)).await }
    });
    let woken = format!(
        "SELECT payload::text FROM {}._private_jobs",
        crate::worlds::postgres::schema::ident(&world.config().graphile_schema)
    );
    let woken = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let jobs = texts(storage, &woken).await;
            if !jobs.is_empty() {
                return jobs;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the waiting run is woken while the sweep goes on");
    assert_eq!(woken.len(), 1);
    assert!(!sweeping.is_finished());
    let state = texts(
        storage,
        "SELECT state::text FROM workflow.workflow_lock_keys",
    )
    .await;
    assert!(
        state[0].contains(&waiter) && !state[0].contains(&holder),
        "{state:?}"
    );
    sweeping.abort();
    let _ = sweeping.await;
    assert_eq!(
        run_ids(storage).await,
        [stuck.clone(), waiter.clone()].into()
    );
    let events = format!("SELECT id FROM workflow.workflow_events WHERE run_id = '{stuck}'");
    assert_eq!(texts(storage, &events).await.len(), 1);
    other.rollback().await.unwrap();
    world.close().await;

    // Another worker's sweep goes on. The deletion that waited may have
    // committed.
    let world = connect().await;
    let storage = world.storage();
    storage
        .sweep(Timestamp(NOW), Some(world.jobs()))
        .await
        .unwrap();
    assert_eq!(run_ids(storage).await, [waiter].into());
    assert_eq!(texts(storage, &events).await, Vec::<String>::new());
    for schema in [name, graphile] {
        execute(storage, &format!("DROP SCHEMA \"{schema}\" CASCADE")).await;
    }
    world.close().await;
}

/// Apps that share a database under different job prefixes keep their own
/// retention: a sweep deletes nothing of another app's runs, also not those
/// whose hooks' token retention has ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_leaves_the_runs_of_other_apps() {
    let Some(url) = database_url() else {
        return;
    };
    let day = 86_400_000;
    let now = 1_742_984_105_076 + 30 * day;
    let week = Some(Duration::from_millis(7 * day as u64));
    for (name, data, metadata) in [("scope_data", week, None), ("scope_runs", None, week)] {
        let config = Config {
            data_retention: data,
            metadata_retention: metadata,
            ..Config::default()
        };
        let world = open(&url, name, config).await;
        let scope = world.db.scope.clone();
        let own = format!("'{scope}'");
        // The run's app prefix, job prefix and deployment, and whether it is
        // the World's app's.
        let runs = [
            (own.clone(), own.clone(), "postgres", true),
            ("NULL".into(), "NULL".into(), "postgres", true),
            ("NULL".into(), own.clone(), "postgres", true),
            ("NULL".into(), format!("'{scope}d1_'"), "d1", true),
            ("'other_'".into(), "'other_'".into(), "postgres", false),
            ("NULL".into(), "'other_'".into(), "postgres", false),
            ("NULL".into(), format!("'{scope}d1_'"), "d2", false),
            (
                "NULL".into(),
                format!("'{scope}postgres_'"),
                "postgres",
                false,
            ),
        ];
        let mut others = Vec::new();
        let mut sql = world.db.sql();
        for (n, (app_prefix, job_prefix, deployment, is_own)) in runs.iter().enumerate() {
            let id = format!("wrun_01JQ8Z5K3M{n:016}");
            sql.push(&format!(
                "INSERT INTO workflow.workflow_runs (id, deployment_id, status, name, spec_version, input_cbor, app_prefix, job_prefix, completed_at) VALUES ('{id}', '{deployment}', 'completed', 'w', '9', '\\x00', {app_prefix}, {job_prefix}, "
            ))
            .time(now - 10 * day)
            .push(&format!(
                "); INSERT INTO workflow.workflow_hooks (run_id, hook_id, token, owner_id, project_id, environment, token_retention_until) VALUES ('{id}', 'hook_{n}', 'token_{n}', '', '', '', "
            ))
            .time(now - day)
            .push("); ");
            if !is_own {
                others.push(id);
            }
        }
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.into_string()))
            .execute(&world.db.pool)
            .await
            .unwrap();

        world.sweep(Timestamp(now), None).await.unwrap();

        for (what, query) in [
            (
                "runs with their data",
                "SELECT id FROM workflow.workflow_runs WHERE expired_at IS NULL ORDER BY id",
            ),
            (
                "hooks",
                "SELECT run_id FROM workflow.workflow_hooks ORDER BY run_id",
            ),
        ] {
            let left = texts(&world, query).await;
            assert_eq!(left, others, "{name}: {what}");
        }
        drop_storage(world).await;
    }
}

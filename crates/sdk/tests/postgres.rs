//! Workflows run on the Postgres World, delivered by Graphile Worker. They
//! run on the database `DATABASE_URL` names, each test in schemas of its
//! own, and are skipped when it names none.

#![cfg(all(feature = "postgres", not(feature = "client")))]

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::Row;
use workflow::worlds::postgres::{
    self, Config, EncryptionKeyEntry, EncryptionKeyFn, KeyFrom, PostgresWorld, RootKey,
    derive_run_key,
};
use workflow::worlds::{
    AnalyticsAttributesListInput, AnalyticsEventsGetManyInput, AnalyticsEventsListInput,
    AnalyticsHooksListInput, AnalyticsRunsGetInput, AnalyticsRunsListInput, AnalyticsStepsGetInput,
    AnalyticsStepsListInput, AnalyticsWaitsListInput, BoxFuture, EventsListByCorrelationIdInput,
    EventsSubscribeInput, Executor, HooksGetByTokenInput, HooksListInput, PaginationOptions, Queue,
    QueueHandlerResult, QueueInput, QueueMeta, QueueOptions, QueuePayload, ResolveData,
    RunsGetManyInput, RunsListInput, RunsWaitForTerminalStatusInput, Runtime, StepsListInput,
    Storage, World,
};
use workflow::{Registry, StartOptions, WorkflowRunStatus, step, workflow};
use workflow_sdk_rs_core::protocol::ids::RunId;
use workflow_sdk_rs_core::protocol::queue::WorkflowInvokePayload;

#[step]
async fn shout(text: String) -> String {
    text.to_uppercase()
}

#[workflow]
async fn greet(name: String) -> String {
    let loud = shout(format!("hello {name}")).await;
    workflow::sleep(Duration::from_millis(50)).await;
    format!("{loud}!")
}

static FLAKY_CALLS: AtomicU32 = AtomicU32::new(0);

/// Fails its first attempt.
#[step]
async fn flaky(name: String) -> Result<String, workflow::Error> {
    let attempt = workflow::get_step_metadata().map_or(1, |metadata| metadata.attempt);
    FLAKY_CALLS.fetch_add(1, Ordering::Relaxed);
    if attempt < 2 {
        return Err(workflow::RetryableError::new(
            workflow::Error::new("not yet"),
            Duration::from_millis(100),
        )
        .into());
    }
    Ok(format!("{name} on attempt {attempt}"))
}

#[workflow]
async fn retried(name: String) -> Result<String, workflow::Error> {
    flaky(name).await
}

#[step]
async fn enter(name: String, token: u64) -> String {
    tokio::time::sleep(Duration::from_millis(30)).await;
    format!("{name}:{token}")
}

#[workflow]
async fn exclusive(name: String) -> Result<(String, bool, bool), workflow::Error> {
    let slot = workflow::lock("exclusive", workflow::LockOptions::new()).await?;
    let entered = enter(name, slot.fencing_token()).await;
    let release = slot.release().await;
    Ok((entered, release.released, release.lease_expired))
}

/// Holds the lock `exclusive` until the hook `token` is resumed.
#[workflow]
async fn exclusive_held(token: String) -> Result<bool, workflow::Error> {
    let slot = workflow::lock("exclusive", workflow::LockOptions::new()).await?;
    workflow::create_hook_with::<bool>(workflow::HookOptions::new().token(token)).await?;
    Ok(slot.release().await.released)
}

#[workflow]
async fn limited(calls: u32) -> Result<u32, workflow::Error> {
    let mut passed = 0;
    for _ in 0..calls {
        let options = workflow::RateLimitOptions::new("limited", 1, Duration::from_secs(60))
            .max_wait(Duration::from_secs(1));
        match workflow::rate_limit(options).await {
            Ok(()) => passed += 1,
            Err(error) if workflow::RateLimitMaxWaitError::is(&error) => break,
            Err(error) => return Err(error),
        }
    }
    Ok(passed)
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_delivered_by_graphile_worker() {
    let Some(config) = config("delivered") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, greet, "ada".to_owned())
        .await
        .unwrap();
    assert_eq!(
        timeout(run.return_value()).await.unwrap(),
        "HELLO ADA!".to_owned()
    );
    assert_eq!(run.status().await.unwrap(), WorkflowRunStatus::Completed);
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT status::text, (SELECT count(*) FROM {schema}.workflow_steps WHERE run_id = r.id), (SELECT count(*) FROM {schema}.workflow_events WHERE run_id = r.id) FROM {schema}.workflow_runs r WHERE id = '{}'",
        run.run_id()
    )))
    .fetch_one(world.pool())
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>(0), "completed");
    assert_eq!(row.get::<i64, _>(1), 1);
    assert!(row.get::<i64, _>(2) >= 6);
    world.close().await;
}

static SLOW_CALLS: AtomicU32 = AtomicU32::new(0);

/// Whether the workflow saw its sleep win over [`slow`].
static SLEEP_WON: AtomicBool = AtomicBool::new(false);

/// Counts its runs and takes a while, and until its race is lost.
#[step]
async fn slow(value: u32) -> u32 {
    SLOW_CALLS.fetch_add(1, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    while !SLEEP_WON.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    value
}

/// Races an inline step against a shorter sleep, then awaits the step.
#[workflow]
async fn races_a_step(value: u32) -> Result<u32, workflow::Error> {
    let step = std::pin::pin!(slow(value));
    match workflow::future::select(step, workflow::sleep(Duration::from_millis(100))).await {
        workflow::future::Either::Left((value, _)) => {
            Err(workflow::Error::new(format!("the step won with {value}")))
        }
        workflow::future::Either::Right(((), step)) => {
            SLEEP_WON.store(true, Ordering::SeqCst);
            Ok(step.await)
        }
    }
}

/// The timer's delivery leaves its wake on the run's delivery lease, which
/// the delivery still running the step takes after it, rather than running
/// the step again beside it.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_raced_against_a_sleep_runs_once() {
    let Some(config) = config("raced") else {
        return;
    };
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, races_a_step, 7).await.unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), 7);
    assert_eq!(SLOW_CALLS.load(Ordering::SeqCst), 1);
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_are_jobs_in_world_postgres_shape() {
    let Some(config) = config("shape") else {
        return;
    };
    let graphile = config.graphile_schema.clone().unwrap();
    let world = PostgresWorld::open(Config {
        skip_workers: true,
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, greet, "bo".to_owned())
        .await
        .unwrap();
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT t.identifier, j.payload, j.key, j.max_attempts, q.queue_name FROM {graphile}._private_jobs j JOIN {graphile}._private_tasks t ON t.id = j.task_id LEFT JOIN {graphile}._private_job_queues q ON q.id = j.job_queue_id"
    )))
    .fetch_one(world.pool())
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>(0), "workflow_flows");
    let payload: serde_json::Value = row.get::<sqlx::types::Json<_>, _>(1).0;
    assert!(
        payload["id"].as_str().unwrap().ends_with("greet"),
        "{payload}"
    );
    assert_eq!(payload["prefix"], "__wkf_workflow_");
    assert_eq!(payload["attempt"], 1);
    let message_id = payload["messageId"].as_str().unwrap();
    assert!(message_id.starts_with("msg_"), "{payload}");
    assert_eq!(row.get::<Option<String>, _>(2).as_deref(), Some(message_id));
    assert_eq!(row.get::<i16, _>(3), 73);
    // As in world-postgres, a run's orchestrator jobs are in no Graphile
    // queue: the run's delivery lease serializes them.
    assert_eq!(row.get::<Option<String>, _>(4), None);
    use base64::Engine;
    let data = base64::engine::general_purpose::STANDARD
        .decode(payload["data"].as_str().unwrap())
        .unwrap();
    let message: serde_json::Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(message["runId"], run.run_id());
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_deliveries_and_steps_are_retried() {
    let Some(config) = config("retried") else {
        return;
    };
    let executor = FailFirst::new();
    let attempts = executor.attempts.clone();
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(executor)),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, retried, "cy".to_owned())
        .await
        .unwrap();
    assert_eq!(
        timeout(run.return_value()).await.unwrap(),
        "cy on attempt 2".to_owned()
    );
    // The first delivery failed, and Graphile Worker retried its job as
    // the message's second attempt.
    let attempts = attempts.lock().unwrap().clone();
    assert_eq!(attempts[..2], [(1, 1), (2, 2)], "{attempts:?}");
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn delayed_messages_wait_until_due() {
    let Some(config) = config("delayed") else {
        return;
    };
    let (executor, mut delivered) = Recorder::new();
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(executor)),
        ..config
    })
    .await
    .unwrap();
    for (key, delay) in [("now", 0.0), ("later", 1.5)] {
        let sent = Instant::now();
        world
            .queue(QueueInput {
                queue_name: "__wkf_workflow_greet".into(),
                message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                    run_id: RunId(format!("wrun_{key}")),
                    ..WorkflowInvokePayload::default()
                })),
                opts: QueueOptions {
                    delay_seconds: Some(delay),
                    idempotency_key: key.into(),
                    ..QueueOptions::default()
                },
            })
            .await
            .unwrap();
        let (run_id, at, meta) = timeout(delivered.recv()).await.unwrap();
        assert_eq!(run_id.as_str(), format!("wrun_{key}"));
        if delay > 0.0 {
            assert!(at.duration_since(sent) >= Duration::from_millis(1400));
        }
        assert_eq!(meta.queue_name, "__wkf_workflow_greet");
    }
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_workers_share_the_runs_and_their_locks() {
    let Some(config) = config("shared") else {
        return;
    };
    let one = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let two = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let mut runs = Vec::new();
    for i in 0..6 {
        let world = if i % 2 == 0 { &one } else { &two };
        runs.push(
            workflow::start_on(world, exclusive, format!("r{i}"))
                .await
                .unwrap(),
        );
    }
    let mut tokens = Vec::new();
    for run in runs {
        let (entered, released, expired) = timeout(run.return_value()).await.unwrap();
        assert!(released && !expired);
        tokens.push(entered.split(':').nth(1).unwrap().parse::<u64>().unwrap());
    }
    tokens.sort_unstable();
    tokens.dedup();
    assert_eq!(tokens.len(), 6, "each run held the lock with its own token");

    let runs: Vec<_> = futures_util::future::join_all((0..8).map(|i| {
        let world = if i % 2 == 0 { one.clone() } else { two.clone() };
        async move {
            workflow::start_on(&world, greet, format!("p{i}"))
                .await
                .unwrap()
        }
    }))
    .await;
    for (i, run) in runs.into_iter().enumerate() {
        assert_eq!(
            timeout(run.return_value()).await.unwrap(),
            format!("HELLO P{i}!")
        );
    }
    one.close().await;
    two.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rate_limits_refuse_calls_past_their_longest_wait() {
    let Some(config) = config("rates") else {
        return;
    };
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, limited, 3).await.unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), 1);
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_queues_runs_that_have_not_ended() {
    let Some(config) = config("recovered") else {
        return;
    };
    let graphile = config.graphile_schema.clone().unwrap();
    let idle = PostgresWorld::open(Config {
        skip_workers: true,
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let run = workflow::start_on(&idle, greet, "di".to_owned())
        .await
        .unwrap();
    // The run's job is lost.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {graphile}._private_jobs"
    )))
    .execute(idle.pool())
    .await
    .unwrap();

    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::with_world(world.clone(), async {
        workflow::get_run::<String>(run.run_id())
    })
    .await
    .unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO DI!");
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sweep_deletes_the_data_of_ended_runs() {
    let Some(config) = config("swept") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let world = PostgresWorld::open(Config {
        data_retention: Some(Duration::from_millis(1)),
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, greet, "ed".to_owned())
        .await
        .unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO ED!");
    tokio::time::sleep(Duration::from_millis(20)).await;
    world.sweep().await.unwrap();
    // A run is deleted only once its ID's window has closed, a day after
    // it was created: the storage's tests cover that.
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT expired_at IS NOT NULL, input_cbor IS NULL AND output_cbor IS NULL, (SELECT count(*) FROM {schema}.workflow_steps s WHERE s.run_id = r.id AND (s.input_cbor IS NOT NULL OR s.output_cbor IS NOT NULL)) FROM {schema}.workflow_runs r WHERE id = '{}'",
        run.run_id()
    )))
    .fetch_one(world.pool())
    .await
    .unwrap();
    assert_eq!(
        (
            row.get::<bool, _>(0),
            row.get::<bool, _>(1),
            row.get::<i64, _>(2)
        ),
        (true, true, 0)
    );
    assert_eq!(run.status().await.unwrap(), WorkflowRunStatus::Completed);
    world.close().await;
}

/// The time now, in epoch milliseconds.
/// A list that names no limit answers pages of the sizes world-postgres's
/// storage does.
#[tokio::test(flavor = "multi_thread")]
async fn lists_have_world_postgres_default_page_sizes() {
    let Some(config) = config("pages") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let world = PostgresWorld::open(config).await.unwrap();
    let run = workflow::start_on(&world, greet, "ada".to_owned())
        .await
        .unwrap();
    let run_id = RunId(run.run_id().to_owned());
    // Rows enough for more than a page of each, made of the run's own.
    let rows = format!(
        "INSERT INTO {schema}.workflow_runs SELECT (jsonb_populate_record(r, jsonb_build_object('id', r.id || n))).* FROM {schema}.workflow_runs r, generate_series(1, 200) n;
        INSERT INTO {schema}.workflow_steps (run_id, step_id, step_name, status, attempt) SELECT '{0}', 'step_' || n, 'shout', 'pending', 0 FROM generate_series(1, 200) n;
        INSERT INTO {schema}.workflow_hooks (run_id, hook_id, token, owner_id, project_id, environment) SELECT '{0}', 'hook_' || n, 'token_' || n, '', '', '' FROM generate_series(1, 200) n;
        INSERT INTO {schema}.workflow_events (id, run_id, type, correlation_id) SELECT 'evnt_' || lpad(n::text, 26, '0'), '{0}', 'step_started', 'step_1' FROM generate_series(1000, 1199) n",
        run_id.0
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(rows))
        .execute(world.pool())
        .await
        .unwrap();
    let runs = world.runs().list(RunsListInput::default()).await.unwrap();
    let steps = world
        .steps()
        .list(StepsListInput {
            run_id: run_id.clone(),
            pagination: PaginationOptions::default(),
            resolve_data: ResolveData::None,
        })
        .await
        .unwrap();
    let hooks = world.hooks().list(HooksListInput::default()).await.unwrap();
    let events = world
        .events()
        .list_by_correlation_id(EventsListByCorrelationIdInput {
            run_id,
            correlation_id: "step_1".into(),
            pagination: PaginationOptions::default(),
            resolve_data: ResolveData::None,
        })
        .await
        .unwrap();
    assert!(runs.has_more && steps.has_more && hooks.has_more && events.has_more);
    let pages = [
        runs.data.len(),
        steps.data.len(),
        hooks.data.len(),
        events.data.len(),
    ];
    assert_eq!(pages, [20, 20, 100, 100]);
    world.close().await;
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// 32 random bytes in base64: a root key for one test.
fn test_root_key() -> String {
    use base64::Engine;
    let mut key = [0u8; 32];
    getrandom::fill(&mut key).unwrap();
    base64::engine::general_purpose::STANDARD.encode(key)
}

/// Whether the run's input and output are stored encrypted (`encr`).
async fn stored_encrypted(world: &PostgresWorld, schema: &str, run_id: &str) -> (bool, bool) {
    let row = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT position('\\x656e6372'::bytea in input_cbor) > 0, position('\\x656e6372'::bytea in output_cbor) > 0 FROM {schema}.workflow_runs WHERE id = '{run_id}'"
    )))
    .fetch_one(world.pool())
    .await
    .unwrap();
    (row.get(0), row.get(1))
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_encrypted_with_keys_from_the_key_list() {
    let Some(config) = config("encrypted") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let key = test_root_key();
    let keys = vec![EncryptionKeyEntry {
        id: "k1".into(),
        from: KeyFrom::Millis(0.0),
        key: Some(RootKey::Base64(key.clone())),
    }];
    let world = PostgresWorld::open(Config {
        encryption_keys: Some(keys.clone()),
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, greet, "eve".to_owned())
        .await
        .unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO EVE!");
    assert_eq!(
        stored_encrypted(&world, &schema, run.run_id()).await,
        (true, true)
    );
    // The World answers the run's key: HKDF of the root key.
    let answered = world
        .get_encryption_key_for_run(workflow::worlds::RunsGetEncryptionKeyInput {
            run_id: RunId(run.run_id().to_owned()),
            deployment_id: String::new(),
        })
        .await
        .unwrap()
        .expect("a key");
    use base64::Engine;
    let root: [u8; 32] = base64::engine::general_purpose::STANDARD
        .decode(&key)
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(
        answered.as_bytes(),
        derive_run_key(&root, run.run_id()).as_slice()
    );
    world.close().await;

    // A rotation: a newer entry applies to runs created from its time,
    // and runs before it keep the older key.
    let rotated = PostgresWorld::open(Config {
        encryption_keys: Some(vec![
            EncryptionKeyEntry {
                id: "k2".into(),
                from: KeyFrom::Millis(now_millis() as f64),
                key: Some(RootKey::Base64(test_root_key())),
            },
            keys[0].clone(),
        ]),
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let old = workflow::with_world(rotated.clone(), async {
        workflow::get_run::<String>(run.run_id())
    })
    .await
    .unwrap();
    assert_eq!(old.return_value().await.unwrap(), "HELLO EVE!");
    tokio::time::sleep(Duration::from_millis(5)).await;
    let new = workflow::start_on(&rotated, greet, "ivy".to_owned())
        .await
        .unwrap();
    assert_eq!(timeout(new.return_value()).await.unwrap(), "HELLO IVY!");
    assert_eq!(
        stored_encrypted(&rotated, &schema, new.run_id()).await,
        (true, true)
    );
    rotated.close().await;

    // Without the key, the run's payloads can't be read.
    let keyless = PostgresWorld::open(Config {
        skip_workers: true,
        encryption_keys: Some(Vec::new()),
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let error = workflow::with_world(keyless.clone(), async {
        workflow::get_run::<String>(run.run_id())
    })
    .await
    .unwrap()
    .return_value()
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("no encryption key is available"),
        "{error}"
    );
    keyless.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_stored_unencrypted_without_keys() {
    let Some(config) = config("plain") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let world = PostgresWorld::open(Config {
        encryption_keys: Some(Vec::new()),
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, greet, "max".to_owned())
        .await
        .unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO MAX!");
    assert_eq!(
        stored_encrypted(&world, &schema, run.run_id()).await,
        (false, false)
    );
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_function_resolves_run_keys() {
    let Some(config) = config("key_fn") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let calls = Arc::new(AtomicU32::new(0));
    let counted = calls.clone();
    let world = PostgresWorld::open(Config {
        get_encryption_key_for_run: Some(EncryptionKeyFn::new(move |_run, _deployment| {
            counted.fetch_add(1, Ordering::Relaxed);
            async { Ok(Some([9u8; 32])) }
        })),
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, greet, "fn".to_owned())
        .await
        .unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO FN!");
    assert!(calls.load(Ordering::Relaxed) > 0);
    assert_eq!(
        stored_encrypted(&world, &schema, run.run_id()).await,
        (true, true)
    );
    world.close().await;
    // A function and a key list together are refused.
    let both = PostgresWorld::open(Config {
        encryption_keys: Some(Vec::new()),
        get_encryption_key_for_run: Some(EncryptionKeyFn::new(|_, _| async { Ok(None) })),
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .err()
    .expect("refused");
    assert!(both.to_string().contains("not both"), "{both}");
}

#[tokio::test(flavor = "multi_thread")]
async fn deployments_have_their_own_tasks_and_route_pinned_messages() {
    let Some(config) = config("deployments") else {
        return;
    };
    let graphile = config.graphile_schema.clone().unwrap();
    let world = PostgresWorld::open(Config {
        skip_workers: true,
        deployment_id: Some("v1".into()),
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    assert!(world.capabilities().deployment_affinity);
    assert_eq!(world.get_deployment_id(), "v1");
    for (key, deployment) in [("own", ""), ("other", "v2"), ("unpinned", "postgres")] {
        world
            .queue(QueueInput {
                queue_name: "__wkf_workflow_greet".into(),
                message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
                    run_id: RunId(format!("wrun_{key}")),
                    ..WorkflowInvokePayload::default()
                })),
                opts: QueueOptions {
                    deployment_id: deployment.into(),
                    idempotency_key: key.into(),
                    ..QueueOptions::default()
                },
            })
            .await
            .unwrap();
    }
    let rows = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT t.identifier, j.key FROM {graphile}._private_jobs j JOIN {graphile}._private_tasks t ON t.id = j.task_id ORDER BY j.key"
    )))
    .fetch_all(world.pool())
    .await
    .unwrap();
    let tasks: Vec<(String, String)> = rows.iter().map(|row| (row.get(0), row.get(1))).collect();
    assert_eq!(
        tasks,
        [
            ("workflow_v2_flows".to_owned(), "other".to_owned()),
            ("workflow_v1_flows".to_owned(), "own".to_owned()),
            ("workflow_flows".to_owned(), "unpinned".to_owned()),
        ]
    );
    // A deployment whose prefix would pass Graphile's limit is refused.
    let long = PostgresWorld::open(Config {
        deployment_id: Some("d".repeat(80)),
        skip_workers: true,
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .err()
    .expect("refused");
    assert!(long.to_string().contains("deployment"), "{long}");
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn analytics_reads_runs_steps_events_and_waits() {
    let Some(config) = config("analytics") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    assert!(world.features().analytics);
    let run = workflow::start_on(&world, greet, "an".to_owned())
        .await
        .unwrap();
    timeout(run.return_value()).await.unwrap();
    let other = workflow::start_on(&world, greet, "al".to_owned())
        .await
        .unwrap();
    timeout(other.return_value()).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.workflow_runs SET attributes = '{{\"team\": \"a\"}}' WHERE id = '{}'",
        run.run_id()
    )))
    .execute(world.pool())
    .await
    .unwrap();
    let analytics = world.analytics().expect("analytics");
    let run_id = RunId(run.run_id().to_owned());

    let got = analytics
        .runs()
        .get(AnalyticsRunsGetInput {
            run_id: run_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        got.status,
        workflow_sdk_rs_core::protocol::status::Status::Completed
    );
    assert!(got.workflow_name.ends_with("greet"));
    assert_eq!(got.attributes.get("team").map(String::as_str), Some("a"));
    let missing = analytics
        .runs()
        .get(AnalyticsRunsGetInput {
            run_id: RunId("wrun_missing".into()),
        })
        .await
        .unwrap_err();
    assert_eq!(missing.code, workflow::worlds::WorldErrorCode::NotFound);

    // Runs, newest first, a page at a time.
    let first = analytics
        .runs()
        .list(AnalyticsRunsListInput {
            pagination: PaginationOptions {
                limit: Some(1),
                ..PaginationOptions::default()
            },
            ..AnalyticsRunsListInput::default()
        })
        .await
        .unwrap();
    assert_eq!(first.data[0].run_id.0, other.run_id());
    assert!(first.has_more);
    let second = analytics
        .runs()
        .list(AnalyticsRunsListInput {
            pagination: PaginationOptions {
                limit: Some(1),
                cursor: first.cursor.clone(),
                ..PaginationOptions::default()
            },
            ..AnalyticsRunsListInput::default()
        })
        .await
        .unwrap();
    assert_eq!(second.data[0].run_id, run_id);
    assert!(!second.has_more);
    let filtered = analytics
        .runs()
        .list(AnalyticsRunsListInput {
            attributes: [("team".to_owned(), "a".to_owned())].into(),
            ..AnalyticsRunsListInput::default()
        })
        .await
        .unwrap();
    assert_eq!(filtered.data.len(), 1);
    let refused = analytics
        .runs()
        .list(AnalyticsRunsListInput {
            pagination: PaginationOptions {
                limit: Some(101),
                ..PaginationOptions::default()
            },
            ..AnalyticsRunsListInput::default()
        })
        .await
        .unwrap_err();
    assert!(refused.message.contains("pagination.limit"), "{refused:?}");

    let keys = analytics
        .attributes()
        .list(AnalyticsAttributesListInput::default())
        .await
        .unwrap();
    assert_eq!(keys.data.len(), 1);
    assert_eq!(keys.data[0].key, "team");
    assert_eq!(keys.data[0].run_count, 1);

    let steps = analytics
        .steps()
        .list(AnalyticsStepsListInput {
            run_id: run_id.clone(),
            pagination: PaginationOptions::default(),
        })
        .await
        .unwrap();
    assert_eq!(steps.data.len(), 1);
    let step = analytics
        .steps()
        .get(AnalyticsStepsGetInput {
            run_id: run_id.clone(),
            step_id: steps.data[0].step_id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(step.attempt, Some(1));

    let events = analytics
        .events()
        .list(AnalyticsEventsListInput {
            run_id: run_id.clone(),
            event_type: None,
            correlation_id: None,
            pagination: PaginationOptions {
                limit: Some(2),
                ..PaginationOptions::default()
            },
        })
        .await
        .unwrap();
    assert_eq!(events.data.len(), 2);
    assert!(events.has_more);
    assert_eq!(events.data[0].event_type.as_str(), "run_created");
    let rest = analytics
        .events()
        .list(AnalyticsEventsListInput {
            run_id: run_id.clone(),
            event_type: None,
            correlation_id: None,
            pagination: PaginationOptions {
                cursor: events.cursor.clone(),
                ..PaginationOptions::default()
            },
        })
        .await
        .unwrap();
    assert!(!rest.has_more);
    let completed = rest
        .data
        .iter()
        .find(|event| event.event_type.as_str() == "step_completed")
        .expect("a step_completed event");
    assert!(completed.step_name.as_deref().unwrap().ends_with("shout"));
    let by_ids = analytics
        .events()
        .get_many(AnalyticsEventsGetManyInput {
            run_id: run_id.clone(),
            event_ids: vec![
                events.data[1].event_id.clone(),
                events.data[0].event_id.clone(),
            ],
        })
        .await
        .unwrap();
    assert_eq!(by_ids.len(), 2);

    let waits = analytics
        .waits()
        .list(AnalyticsWaitsListInput {
            run_id: run_id.clone(),
            status: None,
            pagination: PaginationOptions::default(),
        })
        .await
        .unwrap();
    assert_eq!(waits.data.len(), 1);
    assert_eq!(
        waits.data[0].status,
        workflow_sdk_rs_core::protocol::status::WaitStatus::Completed
    );
    let hooks = analytics
        .hooks()
        .list(AnalyticsHooksListInput {
            run_id: run_id.clone(),
            pagination: PaginationOptions::default(),
        })
        .await
        .unwrap();
    assert!(hooks.data.is_empty());
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_read_together_and_waited_on() {
    let Some(config) = config("waited") else {
        return;
    };
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let missing = world
        .hooks()
        .get_by_token(HooksGetByTokenInput {
            token: "nobody".into(),
            ..HooksGetByTokenInput::default()
        })
        .await
        .expect_err("no hook holds the token");
    assert_eq!(missing.sentinel, "hook_not_found");
    let run = workflow::start_on(&world, greet, "wa".to_owned())
        .await
        .unwrap();
    let ended = timeout(
        world
            .runs()
            .wait_for_terminal_status(RunsWaitForTerminalStatusInput {
                run_id: RunId(run.run_id().to_owned()),
                timeout: Duration::from_secs(30),
                resolve_data: ResolveData::All,
            }),
    )
    .await
    .unwrap();
    assert_eq!(
        ended.status,
        workflow_sdk_rs_core::protocol::status::Status::Completed
    );
    let runs = world
        .runs()
        .get_many(RunsGetManyInput {
            run_ids: vec![RunId("wrun_missing".into()), RunId(run.run_id().to_owned())],
            resolve_data: ResolveData::None,
        })
        .await
        .unwrap();
    assert!(runs[0].is_none());
    let got = runs[1].as_ref().unwrap();
    assert_eq!(got.run_id.0, run.run_id());
    assert!(got.output.is_none(), "data is left out");
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_feed_delivers_a_runs_events_in_order() {
    let Some(config) = config("feed") else {
        return;
    };
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, greet, "fe".to_owned())
        .await
        .unwrap();
    // There is none until the World's listening connection is open.
    let mut feed = timeout(async {
        loop {
            let input = EventsSubscribeInput {
                run_id: RunId(run.run_id().to_owned()),
                after_slot: 0,
            };
            if let Some(feed) = world.events().subscribe(input).await.unwrap() {
                return feed;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let mut types = Vec::new();
    while let Some(event) = timeout(futures_util::StreamExt::next(&mut feed)).await {
        let event = event.unwrap();
        let kind = event.kind.event_type();
        types.push(kind.as_str().to_owned());
        if kind.as_str() == "run_completed" {
            break;
        }
    }
    assert_eq!(types.first().map(String::as_str), Some("run_created"));
    assert_eq!(types.last().map(String::as_str), Some("run_completed"));
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_world_without_workers_starts_none_and_recovers_nothing() {
    let Some(config) = config("idle") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let graphile = config.graphile_schema.clone().unwrap();
    let idle = PostgresWorld::open(Config {
        skip_workers: true,
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    assert!(idle.worker_ids().await.is_empty());
    let run = workflow::start_on(&idle, greet, "id".to_owned())
        .await
        .unwrap();
    // A run's wake stays pending until an orchestrator delivery completes.
    let pending = |world: PostgresWorld, run: String| {
        let schema = schema.clone();
        async move {
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                "SELECT wake_pending FROM {schema}.workflow_runs WHERE id = '{run}'"
            )))
            .fetch_one(world.pool())
            .await
            .unwrap()
            .get::<bool, _>(0)
        }
    };
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {graphile}._private_jobs"
    )))
    .execute(idle.pool())
    .await
    .unwrap();
    let jobs = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {graphile}._private_jobs"
    )))
    .fetch_one(idle.pool())
    .await
    .unwrap()
    .get::<i64, _>(0);
    assert_eq!(jobs, 0, "a process without workers recovers nothing");

    // A run of another job prefix is not recovered by this one.
    let other = PostgresWorld::open(Config {
        skip_workers: true,
        job_prefix: Some("other_".into()),
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let foreign = workflow::start_on(&other, greet, "fo".to_owned())
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {graphile}._private_jobs"
    )))
    .execute(idle.pool())
    .await
    .unwrap();

    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    assert_eq!(world.worker_ids().await.len(), 8);
    let run = workflow::with_world(world.clone(), async {
        workflow::get_run::<String>(run.run_id())
    })
    .await
    .unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO ID!");
    // The delivery that ended the run clears its wake once it completes.
    let deadline = Instant::now() + Duration::from_secs(60);
    while pending(world.clone(), run.run_id().to_owned()).await {
        assert!(Instant::now() < deadline, "the wake stays pending");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let foreign_jobs = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {graphile}._private_jobs j JOIN {graphile}._private_tasks t ON t.id = j.task_id WHERE t.identifier = 'other_flows'"
    )))
    .fetch_one(world.pool())
    .await
    .unwrap()
    .get::<i64, _>(0);
    assert_eq!(foreign_jobs, 0, "{} is another prefix's", foreign.run_id());
    world.close().await;
    assert!(world.worker_ids().await.is_empty());
    assert!(world.pool().is_closed());
    idle.close().await;
    other.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_recovered_onto_their_recorded_namespace() {
    let Some(config) = config("namespaced") else {
        return;
    };
    let graphile = config.graphile_schema.clone().unwrap();
    let idle = PostgresWorld::open(Config {
        skip_workers: true,
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let run = workflow::with_world(idle.clone(), async {
        workflow::start_with(greet, "ns".to_owned(), StartOptions::new().namespace("eve")).await
    })
    .await
    .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {graphile}._private_jobs"
    )))
    .execute(idle.pool())
    .await
    .unwrap();
    // Recovery queues the run's wake on the namespace it recorded, and
    // stamps the job with that queue prefix.
    let (executor, mut delivered) = Recorder::new();
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(executor)),
        ..config
    })
    .await
    .unwrap();
    let (run_id, _, meta) = timeout(delivered.recv()).await.unwrap();
    assert_eq!(run_id, run.run_id());
    assert!(
        meta.queue_name.starts_with("__eve_wkf_workflow_"),
        "{}",
        meta.queue_name
    );
    world.close().await;
    idle.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_with_an_invalid_row_is_left_out_of_recovery() {
    let Some(config) = config("invalid") else {
        return;
    };
    let (schema, graphile) = (
        config.schema.clone().unwrap(),
        config.graphile_schema.clone().unwrap(),
    );
    let idle = PostgresWorld::open(Config {
        skip_workers: true,
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let invalid = workflow::start_on(&idle, greet, "in".to_owned())
        .await
        .unwrap();
    let valid = workflow::start_on(&idle, greet, "ok".to_owned())
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.workflow_runs SET execution_context_cbor = '\\xff' WHERE id = '{}';
         DELETE FROM {graphile}._private_jobs",
        invalid.run_id()
    )))
    .execute(idle.pool())
    .await
    .unwrap();
    let (executor, mut delivered) = Recorder::new();
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(executor)),
        ..config
    })
    .await
    .unwrap();
    let (run_id, _, _) = timeout(delivered.recv()).await.unwrap();
    assert_eq!(run_id, valid.run_id());
    world.close().await;
    idle.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn parked_runs_are_recovered_only_while_their_delivery_runs() {
    let Some(config) = config("parked") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let graphile = config.graphile_schema.clone().unwrap();
    let idle = PostgresWorld::open(Config {
        skip_workers: true,
        executor: Some(Arc::new(Registry::registered())),
        ..config.clone()
    })
    .await
    .unwrap();
    let parked = workflow::start_on(&idle, greet, "pa".to_owned())
        .await
        .unwrap();
    let delivering = workflow::start_on(&idle, greet, "de".to_owned())
        .await
        .unwrap();
    // Both runs wait on a wait due in an hour, with no wake pending.
    for run in [parked.run_id(), delivering.run_id()] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.workflow_runs SET status = 'running', wake_pending = false WHERE id = '{run}';
             INSERT INTO {schema}.workflow_waits (wait_id, run_id, status, resume_at) VALUES ('wait_{run}', '{run}', 'waiting', now() + interval '1 hour')"
        )))
        .execute(idle.pool())
        .await
        .unwrap();
    }
    // The runs' jobs are gone, but a worker of another process is
    // delivering the second run's orchestrator message.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {graphile}._private_jobs"
    )))
    .execute(idle.pool())
    .await
    .unwrap();
    idle.queue(QueueInput {
        queue_name: "__wkf_workflow_greet".into(),
        message: QueuePayload::Invoke(Box::new(WorkflowInvokePayload {
            run_id: RunId(delivering.run_id().to_owned()),
            ..WorkflowInvokePayload::default()
        })),
        opts: QueueOptions::default(),
    })
    .await
    .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "UPDATE {graphile}._private_jobs SET locked_at = now(), locked_by = 'elsewhere'"
    )))
    .execute(idle.pool())
    .await
    .unwrap();

    let (executor, mut delivered) = Recorder::new();
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(executor)),
        ..config
    })
    .await
    .unwrap();
    let (run_id, _, _) = timeout(delivered.recv()).await.unwrap();
    assert_eq!(run_id, delivering.run_id());
    let keys: Vec<String> = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "SELECT key FROM {graphile}._private_jobs WHERE key LIKE 'startup-recovery:%'"
    )))
    .fetch_all(world.pool())
    .await
    .unwrap()
    .iter()
    .map(|row| row.get(0))
    .collect();
    assert!(
        keys.iter().all(|key| key.ends_with(delivering.run_id())),
        "only the delivering run is recovered: {keys:?}"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        delivered.try_recv().is_err(),
        "the parked run is left parked"
    );
    world.close().await;
    idle.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_world_with_a_base_url_posts_to_the_flow_route_once_it_listens() {
    let Some(config) = config("flow_route") else {
        return;
    };
    let address = free_address().await;
    let world = PostgresWorld::open(Config {
        base_url: Some(format!("http://{address}/app/")),
        public_url: Some("https://app.example.com/".into()),
        ..config
    })
    .await
    .unwrap();
    assert_eq!(world.public_url(), "https://app.example.com");
    let run = workflow::start_on(&world, greet, "ada".to_owned())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(world.worker_ids().await.is_empty());

    let app = axum::Router::new().nest(
        "/app",
        postgres::handler(world.clone(), Registry::registered()),
    );
    let listener = tokio::net::TcpListener::bind(address).await.unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO ADA!");
    assert_eq!(world.worker_ids().await.len(), 8);
    world.close().await;
    server.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn close_ends_the_wait_for_the_flow_route() {
    let Some(config) = config("unreachable") else {
        return;
    };
    let world = PostgresWorld::open(Config {
        base_url: Some(format!("http://{}", free_address().await)),
        ..config
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(60), world.close())
        .await
        .expect("close doesn't wait for the app");
    assert!(world.worker_ids().await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_executor_is_used_before_a_base_url() {
    let Some(config) = config("executor_first") else {
        return;
    };
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        base_url: Some(format!("http://{}", free_address().await)),
        ..config
    })
    .await
    .unwrap();
    assert_eq!(world.worker_ids().await.len(), 8);
    let run = workflow::start_on(&world, greet, "bo".to_owned())
        .await
        .unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO BO!");
    world.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_world_without_workers_leaves_its_jobs_to_another() {
    let Some(config) = config("workerless") else {
        return;
    };
    let skipping = PostgresWorld::open(Config {
        skip_workers: true,
        executor: Some(Arc::new(Registry::registered())),
        base_url: Some(format!("http://{}", free_address().await)),
        ..config.clone()
    })
    .await
    .unwrap();
    let undelivered = PostgresWorld::open(config.clone()).await.unwrap();
    let mut runs = Vec::new();
    for world in [&skipping, &undelivered] {
        assert!(world.worker_ids().await.is_empty());
        runs.push(
            workflow::start_on(world, greet, "cy".to_owned())
                .await
                .unwrap(),
        );
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    for run in &runs {
        assert_eq!(run.status().await.unwrap(), WorkflowRunStatus::Pending);
    }
    let world = PostgresWorld::open(Config {
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    for run in runs {
        assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO CY!");
    }
    for world in [skipping, undelivered, world] {
        world.close().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_flow_route_serves_only_deliveries_with_the_databases_queue_key() {
    let Some(config) = config("queue_key") else {
        return;
    };
    let schema = config.schema.clone().unwrap();
    let one = PostgresWorld::open(config.clone()).await.unwrap();
    let key: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT value FROM {schema}.workflow_settings WHERE name = 'queue_auth_key'"
    )))
    .fetch_one(one.pool())
    .await
    .unwrap();
    assert_eq!(key.len(), 43);
    let two = PostgresWorld::open(config).await.unwrap();
    for world in [one, two] {
        let (recorder, mut delivered) = Recorder::new();
        let flow = postgres::flow(world.clone(), recorder);
        for (presented, status) in [("", 401), (&*"a".repeat(43), 401), (&*key, 200)] {
            let request = http::Request::post("/.well-known/workflow/v1/flow")
                .header("x-vqs-queue-name", "__wkf_workflow_greet")
                .header("x-vqs-message-id", "msg_1")
                .header("x-workflow-auth", presented)
                .body(bytes::Bytes::from_static(br#"{"runId":"wrun_1"}"#))
                .unwrap();
            assert_eq!(flow.handle(request).await.status(), status, "{presented:?}");
        }
        assert_eq!(delivered.recv().await.unwrap().0, "wrun_1");
        assert!(delivered.try_recv().is_err());
        world.close().await;
    }
}

/// An address of this machine nothing listens at.
async fn free_address() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap()
}

/// Runs complete without named prepared statements.
#[tokio::test(flavor = "multi_thread")]
async fn runs_complete_without_prepared_statements() {
    let Some(config) = config("unprepared") else {
        return;
    };
    let world = PostgresWorld::open(Config {
        prepared_statements: Some(false),
        executor: Some(Arc::new(Registry::registered())),
        ..config
    })
    .await
    .unwrap();
    let run = workflow::start_on(&world, greet, "ed".to_owned())
        .await
        .unwrap();
    assert_eq!(timeout(run.return_value()).await.unwrap(), "HELLO ED!");
    let run = workflow::start_on(&world, exclusive, "ed".to_owned())
        .await
        .unwrap();
    assert!(timeout(run.return_value()).await.unwrap().1);
    world.close().await;
}

/// The World migrates and listens over its direct connection, which it closes
/// though it leaves the pool it was given open.
#[tokio::test(flavor = "multi_thread")]
async fn direct_connections_migrate_and_listen() {
    let Some(config) = config("direct") else {
        return;
    };
    let url = config.connection_string.clone().unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let name = config.schema.clone().unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let config = Config {
        connection_string: None,
        pool: Some(pool.clone()),
        direct_connection_string: Some(format!("{url}{separator}application_name={name}")),
        data_retention: Some(Duration::from_secs(86_400)),
        executor: Some(Arc::new(Registry::registered())),
        ..config
    };
    let connections = async |filter: &str| -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1{filter}"
        )))
        .bind(&name)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let world = timeout(PostgresWorld::open(config.clone())).await.unwrap();
    timeout(async {
        while connections(" AND query LIKE 'LISTEN%'").await != 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(connections("").await, 1);
    timeout(world.close()).await;
    timeout(async {
        while connections("").await != 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(!pool.is_closed());

    let missing = format!("{url}{separator}dbname={name}");
    let refused = PostgresWorld::open(Config {
        direct_connection_string: Some(missing),
        ..config
    });
    assert!(timeout(refused).await.is_err());
}

/// A configuration on the database `DATABASE_URL` names, in schemas no
/// other test uses, or `None` when it names none.
fn config(name: &str) -> Option<Config> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let url = std::env::var("DATABASE_URL")
        .ok()
        .filter(|url| !url.trim().is_empty());
    let Some(url) = url else {
        eprintln!("DATABASE_URL is not set: skipping the Postgres World's tests");
        return None;
    };
    let id = format!(
        "{}_{}_{name}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    Some(Config {
        connection_string: Some(url),
        max_pool_size: Some(10),
        schema: Some(format!("wt_{id}")),
        graphile_schema: Some(format!("gw_{id}")),
        queue_concurrency: Some(8),
        poll_interval: Some(Duration::from_millis(100)),
        shutdown_grace: Some(Duration::from_millis(500)),
        ..Config::default()
    })
}

async fn timeout<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("timed out")
}

/// Fails its first delivery, then executes the registered workflows,
/// recording each delivery's attempt and delivery count.
struct FailFirst {
    registry: Registry,
    failed: std::sync::atomic::AtomicBool,
    attempts: Arc<Mutex<Vec<(u32, u32)>>>,
}

impl FailFirst {
    fn new() -> Self {
        FailFirst {
            registry: Registry::registered(),
            failed: Default::default(),
            attempts: Default::default(),
        }
    }
}

impl Executor for FailFirst {
    fn execute<'a>(
        &'a self,
        runtime: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        self.attempts
            .lock()
            .unwrap()
            .push((meta.attempt, meta.delivery_count));
        if !self.failed.swap(true, Ordering::Relaxed) {
            return Box::pin(std::future::ready(Err(workflow::Error::new(
                "the first delivery fails",
            ))));
        }
        self.registry.execute(runtime, message, meta)
    }
}

/// Records each delivery's run, when it arrived and its meta.
struct Recorder {
    sender: tokio::sync::mpsc::UnboundedSender<(String, Instant, QueueMeta)>,
}

impl Recorder {
    fn new() -> (
        Self,
        tokio::sync::mpsc::UnboundedReceiver<(String, Instant, QueueMeta)>,
    ) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        (Recorder { sender }, receiver)
    }
}

impl Executor for Recorder {
    fn execute<'a>(
        &'a self,
        _: &'a Runtime,
        message: QueuePayload,
        meta: QueueMeta,
    ) -> BoxFuture<'a, Result<QueueHandlerResult, workflow::Error>> {
        let run_id = message
            .invoke()
            .map(|message| message.run_id.0.clone())
            .unwrap_or_default();
        let _ = self.sender.send((run_id, Instant::now(), meta));
        Box::pin(std::future::ready(Ok(QueueHandlerResult::default())))
    }
}

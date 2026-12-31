//! The order, cursors and filters of the storage's lists, against the
//! queries world-postgres's storage makes on the same tables.

use serde_json::{Value, json};
use sqlx::Row;
use workflow_sdk_rs_protocol::client::{ClientCall, ClientResult, RunsListInput};
use workflow_sdk_rs_protocol::time::Timestamp;
use workflow_sdk_rs_protocol::world::WorldCall;

use crate::worlds::postgres::testing::{database_url, drop_storage, open};
use crate::worlds::postgres::world::Storage;
use crate::worlds::postgres::{Config, schema};

const NOW: i64 = 1_742_984_105_076;

/// The IDs of the runs the tests list, in creation order: ULIDs minted out
/// of order, a region-tagged one, and IDs whose order differs between
/// collations.
const RUNS: [&str; 10] = [
    "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWC",
    "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA",
    "wrun_41JQ8Z5K3M4N5P6Q7R8S9T0VWB",
    "wrun_order-10",
    "wrun_order-9",
    "wrun_Order_9",
    "wrun_order|9",
    "wrun_it's",
    "wrun_ärger",
    "wrun_zebra",
];

/// Cursors no list answered, which are compared as IDs all the same, and
/// the empty one, which is none.
const OTHER_CURSORS: [&str; 6] = [
    "",
    "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWB",
    "wrun_ORDER",
    "'",
    "zzz",
    "2025-03-26T10:15:05.076Z|wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWA",
];

#[tokio::test(flavor = "multi_thread")]
async fn runs_are_listed_by_id_as_world_postgres_lists_them() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "list_runs", Config::default()).await;
    for (index, run) in RUNS.iter().enumerate() {
        let name = if index % 2 == 0 { "even" } else { "odd" };
        let minted = format!("wrun_01JQ8Z5K3M4N5P6Q7R8S9T0W{index:02}");
        create_run(&world, NOW + index as i64 / 3, &minted, name).await;
        let next = match index % 5 {
            0 => {
                json!({"eventType": "run_completed", "specVersion": 9, "data": {"output": "BAU="}})
            }
            1 => json!({"eventType": "run_cancelled", "specVersion": 9}),
            2 => json!({"eventType": "run_started", "specVersion": 9}),
            _ => Value::Null,
        };
        if !next.is_null() {
            create(&world, NOW + 100, &minted, next).await;
        }
        // A creation takes only ULIDs; the list reads any ID.
        let run = run.replace('\'', "''");
        let rename =
            format!("UPDATE workflow.workflow_runs SET id = '{run}' WHERE id = '{minted}'");
        execute(&world, &sql(&world, &rename)).await;
    }
    for collation in ["default", "en-x-icu"] {
        if !collate(&world, "workflow_runs", "id", collation).await {
            continue;
        }
        for (input, filter) in [
            (json!({}), "true"),
            (json!({"workflowName": ""}), "true"),
            (json!({"workflowName": "odd"}), "name = 'odd'"),
            (json!({"workflowName": "none"}), "name = 'none'"),
            (json!({"status": ["completed"]}), "status = 'completed'"),
            (json!({"status": ["failed"]}), "status = 'failed'"),
            (
                json!({"status": ["running", "pending", "running"]}),
                "status IN ('running', 'pending', 'running')",
            ),
            (json!({"status": []}), "false"),
            (
                json!({"workflowName": "even", "status": ["cancelled", "completed"]}),
                "name = 'even' AND status IN ('cancelled', 'completed')",
            ),
        ] {
            lists_as(&world, "runs.list", input, "workflow_runs", "id", filter).await;
        }
    }
    drop_storage(world).await;
}

#[test]
fn a_status_that_is_none_of_a_runs_is_refused() {
    for status in [json!(["paused"]), json!(["running", ""]), json!([null])] {
        let input = serde_json::from_value::<RunsListInput>(json!({ "status": status }));
        assert!(input.is_err(), "{status}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn hooks_are_listed_by_id_without_disposed_and_unavailable_ones() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "list_hooks", Config::default()).await;
    let [live, ended, ..] = RUNS;
    for run in [live, ended] {
        create_run(&world, NOW, run, "w").await;
    }
    for (index, (run, hook, retention)) in [
        (live, "hook_c", None),
        (ended, "hook_retained", Some(NOW + 1_000)),
        (live, "hook_B", None),
        (ended, "hook_expired", Some(NOW + 10)),
        (live, "hook_disposed", None),
        (live, "hook_left", None),
        (ended, "hook_ended", None),
        (live, "hook_a", None),
    ]
    .into_iter()
    .enumerate()
    {
        let data = json!({"token": format!("tok_{index}"), "tokenRetentionUntil": retention, "isWebhook": false});
        let event = json!({"eventType": "hook_created", "specVersion": 9, "correlationId": hook, "data": data});
        create(&world, NOW, run, event).await;
    }
    create(
        &world,
        NOW,
        ended,
        json!({"eventType": "run_completed", "specVersion": 9, "data": {"output": "BAU="}}),
    )
    .await;
    let left = sql(
        &world,
        "CREATE TABLE workflow.left_hooks AS SELECT * FROM workflow.workflow_hooks WHERE hook_id = 'hook_left'",
    );
    execute(&world, &left).await;
    for hook in ["hook_disposed", "hook_left"] {
        let event = json!({"eventType": "hook_disposed", "specVersion": 9, "correlationId": hook});
        create(&world, NOW, live, event).await;
    }
    // A disposed hook whose row is still there, as releases of
    // world-postgres that wrote a hook and its event apart could leave it.
    let left = sql(
        &world,
        "INSERT INTO workflow.workflow_hooks SELECT * FROM workflow.left_hooks",
    );
    execute(&world, &left).await;

    let now = NOW + 100;
    let all = "hook_id IN ('hook_a', 'hook_B', 'hook_c', 'hook_retained')";
    let of_live = "hook_id IN ('hook_a', 'hook_B', 'hook_c')";
    for collation in ["default", "en-x-icu"] {
        if !collate(&world, "workflow_hooks", "hook_id", collation).await {
            continue;
        }
        for (input, filter) in [
            (json!({}), all),
            (json!({"runId": ""}), all),
            (json!({"runId": live}), of_live),
            (json!({"runId": "wrun_none"}), "false"),
        ] {
            lists_as(
                &world,
                "hooks.list",
                input,
                "workflow_hooks",
                "hook_id",
                filter,
            )
            .await;
        }
    }
    for (hook, found) in [
        ("hook_a", true),
        ("hook_left", false),
        ("hook_ended", false),
    ] {
        let call = json!({"method": "hooks.get", "input": {"hookId": hook}});
        let call: ClientCall = serde_json::from_value(call).unwrap();
        assert_eq!(world.client_call(Timestamp(now), call).await.is_ok(), found);
    }
    drop_storage(world).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn steps_are_listed_by_id_as_world_postgres_lists_them() {
    let Some(url) = database_url() else {
        return;
    };
    let world = open(&url, "list_steps", Config::default()).await;
    let [run, other, ..] = RUNS;
    for run in [run, other] {
        create_run(&world, NOW, run, "w").await;
    }
    // Created in another order than their IDs', two at a time.
    for (index, step) in ["step_d", "step_B", "step_a", "step_10", "step_9", "step_c"]
        .into_iter()
        .enumerate()
    {
        let data = json!({"stepName": "s", "input": "AQID"});
        // A step's ID is its own among all runs'.
        for (run, step) in [(run, step.to_owned()), (other, format!("{step}_other"))] {
            let event = json!({"eventType": "step_created", "specVersion": 9, "correlationId": step, "data": data});
            create(&world, NOW + index as i64 / 2, run, event).await;
        }
    }
    let (all, _, _) = page(&world, "steps.list", json!({ "runId": run })).await;
    assert_eq!(all.len(), 6);
    for collation in ["default", "en-x-icu"] {
        if !collate(&world, "workflow_steps", "step_id", collation).await {
            continue;
        }
        for run in [run, "wrun_none"] {
            lists_as(
                &world,
                "steps.list",
                json!({ "runId": run }),
                "workflow_steps",
                "step_id",
                &format!("run_id = '{run}'"),
            )
            .await;
        }
    }
    drop_storage(world).await;
}

/// Asserts that a list answers what world-postgres's query selects: the
/// rows of `filter` after the cursor, ordered by ID, each page's cursor its
/// last ID.
async fn lists_as(
    world: &Storage,
    method: &str,
    input: Value,
    table: &str,
    id: &str,
    filter: &str,
) {
    let default_order = if method == "hooks.list" {
        "asc"
    } else {
        "desc"
    };
    for order in [None, Some("asc"), Some("desc")] {
        let direction = order.unwrap_or(default_order);
        let op = if direction == "asc" { ">" } else { "<" };
        let select = async |cursor: &str| {
            let mut text = format!("SELECT {id} FROM workflow.{table} WHERE {filter}");
            if !cursor.is_empty() {
                let cursor = cursor.replace('\'', "''");
                text.push_str(&format!(" AND {id} {op} '{cursor}'"));
            }
            ids(world, &format!("{text} ORDER BY {id} {direction}")).await
        };
        let list = async |cursor: &str, limit: usize| {
            let mut input = input.clone();
            input["pagination"] = json!({"cursor": cursor, "limit": limit, "sortOrder": order});
            page(world, method, input).await
        };
        for cursor in OTHER_CURSORS {
            let want = select(cursor).await;
            let (listed, next, has_more) = list(cursor, 3).await;
            assert_eq!(listed, want[..want.len().min(3)], "{input} after {cursor}");
            assert_eq!(next.as_ref(), listed.last());
            assert_eq!(has_more, want.len() > 3);
        }
        let want = select("").await;
        for limit in [1, 2, 3, 100] {
            let (mut listed, mut cursor) = (Vec::new(), String::new());
            loop {
                let (page, next, has_more) = list(&cursor, limit).await;
                assert_eq!(next.as_ref(), page.last());
                listed.extend(page);
                if !has_more {
                    break;
                }
                cursor = next.unwrap();
            }
            assert_eq!(listed, want, "{input} {direction}, {limit} a page");
        }
    }
}

/// A page's IDs and cursor, and whether more follow.
async fn page(world: &Storage, method: &str, input: Value) -> (Vec<String>, Option<String>, bool) {
    let call = serde_json::from_value(json!({"method": method, "input": input})).unwrap();
    match world.client_call(Timestamp(NOW + 100), call).await.unwrap() {
        ClientResult::Runs(page) => (
            page.data.into_iter().map(|run| run.run_id.0).collect(),
            page.cursor,
            page.has_more,
        ),
        ClientResult::Steps(page) => (
            page.data.into_iter().map(|step| step.step_id.0).collect(),
            page.cursor,
            page.has_more,
        ),
        ClientResult::Hooks(page) => (
            page.data.into_iter().map(|hook| hook.hook_id.0).collect(),
            page.cursor,
            page.has_more,
        ),
        other => panic!("{method} answered {other:?}"),
    }
}

/// Gives an ID column another collation, or answers false when the server
/// lacks it.
async fn collate(world: &Storage, table: &str, id: &str, collation: &str) -> bool {
    let known = format!("SELECT collname::text FROM pg_collation WHERE collname = '{collation}'");
    if ids(world, &known).await.is_empty() {
        return false;
    }
    let alter = format!(
        "ALTER TABLE workflow.{table} ALTER COLUMN {id} TYPE varchar COLLATE \"{collation}\""
    );
    execute(world, &sql(world, &alter)).await;
    true
}

async fn create_run(world: &Storage, now: i64, run: &str, name: &str) {
    let data = json!({"deploymentId": "d", "workflowName": name, "input": "AQID"});
    let event = json!({"eventType": "run_created", "specVersion": 9, "data": data});
    create(world, now, run, event).await;
}

async fn create(world: &Storage, now: i64, run: &str, event: Value) {
    let input = json!({"runId": run, "event": event, "options": {}});
    let call: WorldCall =
        serde_json::from_value(json!({"method": "events.create", "input": input})).unwrap();
    world
        .call(Timestamp(now), call)
        .await
        .unwrap_or_else(|error| panic!("{run}: {error:?}"));
}

/// SQL text for the World's schema.
fn sql(world: &Storage, text: &str) -> String {
    schema::qualify(text, &world.db.schema)
}

async fn execute(world: &Storage, sql: &str) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&world.db.pool)
        .await
        .unwrap();
}

/// The first column of the rows `text` selects.
async fn ids(world: &Storage, text: &str) -> Vec<String> {
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql(world, text)))
        .fetch_all(&world.db.pool)
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

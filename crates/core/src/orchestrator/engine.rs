//! The engine a run's workflow code runs on, as the Workflow SDK's
//! `useQuickJSVm` chooses it, and the failure of a run whose engine the
//! host can't run.

use std::collections::BTreeMap;

use super::*;
use crate::protocol::event::JsonValue;
use crate::protocol::sandbox::WorkflowVm;

/// Chooses the engine of a run whose `executionContext` is `context` on a
/// host whose `WORKFLOW_VM` is `env` and that runs `supported`, as the
/// Workflow SDK's `useQuickJSVm`: the engine the run records, else the
/// host's `WORKFLOW_VM`, else `node`. A value that names no engine the host
/// runs is the SDK's error, listing the engines the host runs.
pub(crate) fn resolve(
    context: &BTreeMap<String, JsonValue>,
    env: Option<&str>,
    supported: &[WorkflowVm],
) -> Result<WorkflowVm, String> {
    let names = || {
        WorkflowVm::NAMES
            .iter()
            .filter(|name| WorkflowVm::from_name(name).is_some_and(|vm| supported.contains(&vm)))
            .copied()
            .collect::<Vec<_>>()
            .join(", ")
    };
    let known = |name: &str| WorkflowVm::from_name(name).filter(|vm| supported.contains(vm));
    if let Some(value) = context.get("workflowVm") {
        let named = match value {
            JsonValue::String(name) => known(name),
            _ => None,
        };
        return named.ok_or_else(|| {
            format!(
                "Invalid executionContext.workflowVm value: \"{}\". Expected one of: {}.",
                template_string(value),
                names()
            )
        });
    }
    match env.filter(|raw| !raw.is_empty()) {
        None => Ok(WorkflowVm::Node),
        Some(raw) => known(raw).ok_or_else(|| {
            format!(
                "Invalid WORKFLOW_VM value: \"{raw}\". Expected one of: {}.",
                names()
            )
        }),
    }
}

/// A value as the Workflow SDK's messages write it.
pub(super) fn template_string(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "null".to_owned(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Integer(value) => value.to_string(),
        JsonValue::Float(value) => value.to_string(),
        JsonValue::String(value) => value.clone(),
        JsonValue::Array(items) => items
            .iter()
            .map(|item| match item {
                JsonValue::Null => String::new(),
                item => template_string(item),
            })
            .collect::<Vec<_>>()
            .join(","),
        JsonValue::Object(_) => "[object Object]".to_owned(),
    }
}

impl OrchestratorDelivery {
    /// The engine of the run's workflow code, or the error that fails the
    /// run when the host can't run the engine it names.
    pub(super) fn engine(&self) -> Result<WorkflowVm, String> {
        resolve(
            &self.run().execution_context,
            self.start.workflow_vm.as_deref(),
            &self.start.workflow_vms,
        )
    }

    /// Whether the run's workflow code runs on a sandboxed engine.
    pub(super) fn sandboxed(&self) -> bool {
        self.engine().is_ok_and(|engine| engine != WorkflowVm::Node)
    }

    /// Whether the host keeps the run's state, so the core leaves state
    /// records as they are: the guest of a sandboxed engine does, and so
    /// does a host that asks for it ([`Start::host_keeps_state`]).
    pub(super) fn host_keeps_state(&self) -> bool {
        self.start.host_keeps_state() || self.sandboxed()
    }

    /// Fails the run with a `WorkflowRuntimeError` its setup threw, as the
    /// SDK's `recordFatalRunError` records it: out of band, as a write for
    /// the run's spec version, or the SDK's current one on the turbo path,
    /// which has read no run.
    pub(super) fn fail_setup(&mut self, message: String) -> Action {
        let error = ErrorRecord {
            cause: Some(Box::new(Cause::Undefined)),
            workflow_error: true,
            ..ErrorRecord::named("WorkflowRuntimeError", message)
        };
        self.fail_setup_with(error, RUNTIME_ERROR)
    }

    /// Ends the delivery after a World call of the run's setup failed with
    /// `error`: a World that broke its contract fails the run, as no
    /// delivery reads it better, and any other failure delivers the message
    /// again.
    pub(super) fn setup_call_failed(&mut self, call: &str, error: &WorldError) -> Action {
        if error.sentinel == WORLD_CONTRACT {
            return self.fail_setup_with(world_error(error), "WORLD_CONTRACT_ERROR");
        }
        crate::delivery::retry_call(call, error)
    }

    /// Fails the run whose log the World answered without the count its
    /// in-band writes are fenced at, as the SDK's `requireLoadSnapshot`.
    pub(super) fn fence_snapshot_missing(&mut self) -> Action {
        let message = format!(
            "The World returned no in-band fence snapshot (`snapshot: {{ seq, seqInBand }}`) with the event log of run \"{}\". A World that drives spec 9 runs must return it on their logs; see `WorldCapabilities.inBandFence`.",
            self.message.run_id.0
        );
        self.fail_setup_with(
            ErrorRecord::named("WorkflowWorldError", message),
            "WORLD_CONTRACT_ERROR",
        )
    }

    /// Acknowledges the message of a run whose `run_started` the World
    /// refused with `error` because the run ended.
    pub(super) fn ended_in_setup(&mut self, error: &WorldError) -> Action {
        self.info(
            "Run already finished during setup, skipping",
            vec![
                ("workflowRunId", self.message.run_id.0.clone().into()),
                ("message", error.message.clone().into()),
            ],
        );
        Action::Done(DeliveryOutcome::Ack)
    }

    /// Fails the run with `error`, which its setup threw, under `code`.
    fn fail_setup_with(&mut self, error: ErrorRecord, code: &str) -> Action {
        let record = LogRecord::new(LogLevel::Error, "Fatal runtime error during workflow setup")
            .with("workflowRunId", self.message.run_id.0.clone())
            .with("errorCode", code)
            .with("error", error.message.clone());
        self.log(record);
        let spec_version = match &self.run {
            Some(run) if !self.turbo_taken => run.spec_version,
            _ => crate::protocol::SPEC_VERSION_CURRENT,
        };
        let spec_version = spec_version.min(crate::rules::SPEC_VERSION_MAX_SUPPORTED);
        let compression = crate::pure::compression(
            if self.turbo_taken || self.run.is_none() {
                0
            } else {
                spec_version
            },
            self.codec,
        );
        let encryption = self.keys.as_ref().map_or(Encryption::None, Encryption::Run);
        let error = Payload::from(envelope::wrap(
            error.to_devalue().as_bytes(),
            compression,
            encryption,
            &mut self.entropy,
        ));
        let event = CreateEventRequest {
            kind: EventKind::RunFailed(RunFailedData {
                error: Some(error),
                error_code: code.into(),
            }),
            correlation_id: String::new(),
            occurred_at: None,
            consumed_through: None,
            spec_version,
        };
        self.state = State::SetupFailed;
        Action::Effects(vec![WorldCall::EventsCreate(Box::new(EventsCreateInput {
            run_id: self.message.run_id.clone(),
            event,
            options: EventsCreateOptions::default(),
        }))])
    }

    /// Takes the answer to the failure of a run's setup: a run that ended
    /// first is left as it is, as is one the World refuses as invalid,
    /// and any other refusal delivers the message again.
    pub(super) fn setup_failed(
        &mut self,
        result: Option<Result<WorldResult, WorldError>>,
    ) -> Action {
        match result {
            Some(Ok(WorldResult::Event(result))) => {
                self.take_handoffs(&result.lock_handoffs);
                let run = result.run.as_ref().or(self.run.as_ref());
                self.parent_notice =
                    run.and_then(|run| parent_notice(run, &result.appended().kind));
                Action::Done(DeliveryOutcome::Ack)
            }
            Some(Err(error)) if run_ended(&error) => Action::Done(DeliveryOutcome::Ack),
            Some(Err(error)) if validation_failure(&error) || error.sentinel == WORLD_CONTRACT => {
                let record = LogRecord::new(
                    LogLevel::Error,
                    "Fatal world contract error while recording workflow failure",
                )
                .with("workflowRunId", self.message.run_id.0.clone())
                .with("errorCode", "WORLD_CONTRACT_ERROR")
                .with("error", error.message.clone());
                self.log(record);
                Action::Done(DeliveryOutcome::Ack)
            }
            Some(Err(error)) => crate::delivery::retry_call("events.create", &error),
            _ => retry("events.create returned no event"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOTH: [WorkflowVm; 2] = [WorkflowVm::Node, WorkflowVm::Quickjs];

    fn context(value: Option<JsonValue>) -> BTreeMap<String, JsonValue> {
        value
            .map(|value| ("workflowVm".to_owned(), value))
            .into_iter()
            .collect()
    }

    /// The engine vectors: the SDK's `useQuickJSVm` on the inputs of its
    /// tests, on a host that runs both engines.
    #[test]
    fn engine_vectors() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../spec/vectors/engine/resolve.json"
        );
        let text = std::fs::read_to_string(path).expect("the engine vectors");
        let vectors: serde_json::Value = serde_json::from_str(&text).unwrap();
        for case in vectors["cases"].as_array().unwrap() {
            let ctx = case["executionContext"]
                .as_object()
                .map(|ctx| {
                    ctx.iter()
                        .map(|(key, value)| {
                            (key.clone(), serde_json::from_value(value.clone()).unwrap())
                        })
                        .collect()
                })
                .unwrap_or_default();
            let env = case["env"].as_str();
            let got = resolve(&ctx, env, &BOTH);
            match (&case["engine"], &case["error"]) {
                (serde_json::Value::String(engine), _) => {
                    assert_eq!(got.map(WorkflowVm::name), Ok(engine.as_str()), "{case}")
                }
                (_, serde_json::Value::String(error)) => {
                    assert_eq!(got.as_ref().err(), Some(error), "{case}")
                }
                _ => panic!("a case names an engine or an error: {case}"),
            }
        }
    }

    #[test]
    fn a_host_without_quickjs_lists_the_engines_it_runs() {
        let node = [WorkflowVm::Node];
        assert_eq!(
            resolve(&context(Some(JsonValue::from("quickjs"))), None, &node),
            Err(
                "Invalid executionContext.workflowVm value: \"quickjs\". Expected one of: node."
                    .to_owned()
            )
        );
        assert_eq!(
            resolve(&context(None), Some("quickjs"), &node),
            Err("Invalid WORKFLOW_VM value: \"quickjs\". Expected one of: node.".to_owned())
        );
        assert_eq!(
            resolve(&context(None), Some(""), &node),
            Ok(WorkflowVm::Node)
        );
    }
}

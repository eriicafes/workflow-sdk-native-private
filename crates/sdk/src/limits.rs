//! The execution limits, runtime optimizations and payload codec a delivery
//! reads from the environment, as the Workflow SDK sets them.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};
#[cfg(feature = "vercel")]
use std::time::Duration;

use crate::Limits;
use workflow_sdk_rs_core::protocol::pure::Codec;
use workflow_sdk_rs_core::protocol::time::Millis;
use workflow_sdk_rs_core::protocol::worker::Optimizations;

/// The most steps `WORKFLOW_MAX_INLINE_STEPS` may set, as the Workflow SDK's
/// `MAX_MAX_INLINE_STEPS`.
const MAX_INLINE_STEPS_LIMIT: u32 = 16;

/// Returns `limits` with each limit it leaves unset that the environment
/// sets filled in from it.
pub(crate) fn with_env(limits: &Limits) -> Limits {
    with_vars(limits, |name| std::env::var(name).ok())
}

/// The codec payloads are compressed with, as the environment chooses it.
pub(crate) fn codec() -> Codec {
    codec_from(|name| std::env::var(name).ok())
}

/// The runtime optimizations the environment turns on or off.
pub(crate) fn optimizations() -> Optimizations {
    optimizations_from(|name| std::env::var(name).ok())
}

/// The runtime optimizations the variables `var` reads set, as the Workflow
/// SDK reads them: `WORKFLOW_TURBO` is on unless `0` or `false`, and
/// `WORKFLOW_OPTIMISTIC_INLINE_START` and
/// `WORKFLOW_OPTIMISTIC_BACKGROUND_START` are set by `0`, `1`, `false` or
/// `true`, in any case. An empty or other value leaves a setting to the
/// SDK's default.
fn optimizations_from(var: impl Fn(&str) -> Option<String>) -> Optimizations {
    let flag = |name: &str| {
        let raw = var(name)?.to_ascii_lowercase();
        match raw.as_str() {
            "0" | "false" => Some(false),
            "1" | "true" => Some(true),
            _ => None,
        }
    };
    Optimizations {
        turbo: var("WORKFLOW_TURBO")
            .filter(|raw| !raw.is_empty())
            .map(|_| flag("WORKFLOW_TURBO") != Some(false)),
        optimistic_inline_start: flag("WORKFLOW_OPTIMISTIC_INLINE_START"),
        optimistic_background_start: flag("WORKFLOW_OPTIMISTIC_BACKGROUND_START"),
        // `WORKFLOW_RETAINED_VM` is the Workflow SDK's.
        retained_workflow: None,
    }
}

/// The codec the variables `var` reads choose, as the Workflow SDK's
/// writers read them: none with `WORKFLOW_DISABLE_COMPRESSION=1`, gzip with
/// `WORKFLOW_COMPRESSION_CODEC=gzip`, and zstd otherwise.
fn codec_from(var: impl Fn(&str) -> Option<String>) -> Codec {
    if var("WORKFLOW_DISABLE_COMPRESSION").as_deref() == Some("1") {
        Codec::None
    } else if var("WORKFLOW_COMPRESSION_CODEC").as_deref() == Some("gzip") {
        Codec::Gzip
    } else {
        Codec::Zstd
    }
}

/// Returns `limits` with each limit it leaves unset filled in from the
/// variables `var` reads:
///
/// - `WORKFLOW_MAX_INLINE_STEPS`: how many new steps an orchestrator runs
///   inline at once, clamped to 16.
/// - `WORKFLOW_V2_TIMEOUT_MS`: how long an orchestrator runs steps inline,
///   when it is a positive number.
/// - `WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS`: how long before the end of
///   that window it stops starting them, when it is a nonnegative number.
/// - `WORKFLOW_REPLAY_TIMEOUT_MS`: how long one replay may run.
/// - `WORKFLOW_MAX_EVENTS_OVERRIDE`: the most events a run may record.
/// - `WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS`: the longest hop of a
///   wait's timer, an integer of at least 1 second; the World's own limit
///   still applies when it is lower.
/// - `WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS`: the near-elapsed
///   threshold of waits, a nonnegative number of seconds.
/// - `WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS`: how often an orchestrator
///   polls its run's log while it waits without the World's push, a
///   nonnegative number of milliseconds; 0 turns the poll off.
/// - `WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS`: how often it polls while
///   the push is up, a nonnegative number of milliseconds.
/// - `WORKFLOW_REPLAY_DIVERGENCE_MAX_RETRIES`: how many replays a delivery
///   makes after its replay diverged before the run fails, an integer.
/// - `WORKFLOW_REPLAY_TIMEOUT_MAX_RETRIES`: how many deliveries may run out
///   of replay budget before the run fails, an integer.
/// - `WORKFLOW_MAX_QUEUE_DELIVERIES`: the most deliveries of a message, an
///   integer the core clamps to 1 through 48.
/// - `WORKFLOW_DEPLOYMENT_MISMATCH_MAX_RETRIES`: how often a delivery that
///   reached another deployment queues its message again, an integer.
/// - `WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS`: how far ahead a rate limit slot
///   may be for an orchestrator to wait for it, a nonnegative number of
///   milliseconds; 0 turns the wait off.
/// - `WORKFLOW_RUN_AHEAD_DEPTH`: how many inline step outcomes an
///   orchestrator hands its workflow before they are written, an integer
///   the core caps at 16; 0 turns running ahead off.
/// - `WORKFLOW_ALLOW_SPECULATIVE_DECISIONS`: `1` or `true` allows
///   speculative decisions for runs whose start stamped no setting, `0` or
///   `false` forbids them for every run.
/// - `WORKFLOW_OPEN_WAIT_CLOCK_SKEW_MS`: how long before an open wait is due
///   an orchestrator stops running ahead, a nonnegative number of
///   milliseconds the core raises to 1 second.
/// - `WORKFLOW_ORCHESTRATOR_READ_TIMEOUT_MS`: how long an orchestrator's poll
///   of its run's log may take before it is abandoned, a nonnegative number
///   of milliseconds; 0 reads without a deadline.
/// - `WORKFLOW_ORCHESTRATOR_LINGER_MS`, `WORKFLOW_ORCHESTRATOR_HOOK_LINGER_MS`
///   and `WORKFLOW_ORCHESTRATOR_WAIT_LINGER_MS`: how long an orchestrator
///   with nothing left to run stays while its run waits on a background
///   step, on open hooks, and for a wait due soon, nonnegative numbers of
///   milliseconds; 0 turns a linger off.
/// - `WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD` and
///   `WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD`: when the core warns of a
///   step the run keeps repeating and of one that keeps running out of
///   retries, nonnegative integers; 0 turns a warning off, and any other
///   value is ignored with a warning.
///
/// The wait thresholds are read as the SDK's `envNumber` reads them: a value that
/// isn't a finite number, or an integer where one is wanted, is ignored, and
/// one below the minimum is clamped to it.
///
/// An invalid value is ignored, with a warning for those the Workflow SDK
/// warns about.
pub(crate) fn with_vars(limits: &Limits, var: impl Fn(&str) -> Option<String>) -> Limits {
    let var = |name: &str| var(name).filter(|value| !value.is_empty());
    let mut limits = limits.clone();
    limits.max_inline_steps = limits
        .max_inline_steps
        .or_else(|| var("WORKFLOW_MAX_INLINE_STEPS").and_then(|raw| max_inline_steps(&raw)));
    limits.max_inline_steps_duration = limits.max_inline_steps_duration.or_else(|| {
        var("WORKFLOW_V2_TIMEOUT_MS")
            .and_then(|raw| millis(&raw))
            .filter(|ms| ms.0 > 0)
    });
    limits.inline_step_deadline_margin = limits
        .inline_step_deadline_margin
        .or_else(|| var("WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS").and_then(|raw| millis(&raw)));
    limits.replay_timeout = limits.replay_timeout.or_else(|| {
        var("WORKFLOW_REPLAY_TIMEOUT_MS").and_then(|raw| {
            let timeout = millis(&raw).filter(|ms| ms.0 > 0);
            if timeout.is_none() {
                warn_once(
                    &raw,
                    "Ignoring WORKFLOW_REPLAY_TIMEOUT_MS: not a positive finite number; using default",
                );
            }
            timeout
        })
    });
    limits.max_events = limits.max_events.or_else(|| {
        var("WORKFLOW_MAX_EVENTS_OVERRIDE").and_then(|raw| {
            let limit = raw.trim().parse::<u32>().ok().filter(|&n| n > 0);
            if limit.is_none() {
                warn_once(
                    &raw,
                    "Ignoring WORKFLOW_MAX_EVENTS_OVERRIDE: not a positive integer; using server limit",
                );
            }
            limit
        })
    });
    limits.wait_continuation_max_delay = limits.wait_continuation_max_delay.or_else(|| {
        var("WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS").and_then(|raw| {
            env_seconds(
                "WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS",
                &raw,
                true,
                1.0,
            )
        })
    });
    limits.near_elapsed_wait_threshold = limits.near_elapsed_wait_threshold.or_else(|| {
        var("WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS").and_then(|raw| {
            env_seconds(
                "WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS",
                &raw,
                false,
                0.0,
            )
        })
    });
    limits.orchestrator_poll_interval = limits
        .orchestrator_poll_interval
        .or_else(|| var("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS").and_then(|raw| millis(&raw)));
    limits.orchestrator_feed_poll_interval = limits.orchestrator_feed_poll_interval.or_else(|| {
        var("WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS").and_then(|raw| millis(&raw))
    });
    limits.replay_divergence_max_retries = limits
        .replay_divergence_max_retries
        .or_else(|| var("WORKFLOW_REPLAY_DIVERGENCE_MAX_RETRIES").and_then(|raw| count(&raw)));
    limits.replay_timeout_max_retries = limits
        .replay_timeout_max_retries
        .or_else(|| var("WORKFLOW_REPLAY_TIMEOUT_MAX_RETRIES").and_then(|raw| count(&raw)));
    limits.max_deliveries = limits
        .max_deliveries
        .or_else(|| var("WORKFLOW_MAX_QUEUE_DELIVERIES").and_then(|raw| count(&raw)));
    limits.deployment_mismatch_max_retries = limits
        .deployment_mismatch_max_retries
        .or_else(|| var("WORKFLOW_DEPLOYMENT_MISMATCH_MAX_RETRIES").and_then(|raw| count(&raw)));
    limits.rate_wait = limits
        .rate_wait
        .or_else(|| var("WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS").and_then(|raw| millis(&raw)));
    limits.run_ahead_depth = limits
        .run_ahead_depth
        .or_else(|| var("WORKFLOW_RUN_AHEAD_DEPTH").and_then(|raw| count(&raw)));
    limits.orchestrator_read_timeout = limits
        .orchestrator_read_timeout
        .or_else(|| var("WORKFLOW_ORCHESTRATOR_READ_TIMEOUT_MS").and_then(|raw| millis(&raw)));
    limits.orchestrator_linger = limits
        .orchestrator_linger
        .or_else(|| var("WORKFLOW_ORCHESTRATOR_LINGER_MS").and_then(|raw| millis(&raw)));
    limits.orchestrator_hook_linger = limits
        .orchestrator_hook_linger
        .or_else(|| var("WORKFLOW_ORCHESTRATOR_HOOK_LINGER_MS").and_then(|raw| millis(&raw)));
    limits.orchestrator_wait_linger = limits
        .orchestrator_wait_linger
        .or_else(|| var("WORKFLOW_ORCHESTRATOR_WAIT_LINGER_MS").and_then(|raw| millis(&raw)));
    limits.open_wait_clock_skew = limits
        .open_wait_clock_skew
        .or_else(|| var("WORKFLOW_OPEN_WAIT_CLOCK_SKEW_MS").and_then(|raw| millis(&raw)));
    limits.allow_speculative_decisions = limits
        .allow_speculative_decisions
        .or_else(|| speculative_decisions_from(var("WORKFLOW_ALLOW_SPECULATIVE_DECISIONS")));
    for (name, threshold) in [
        (
            "WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD",
            &mut limits.repeated_step_warning_threshold,
        ),
        (
            "WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD",
            &mut limits.retry_exhaustion_warning_threshold,
        ),
    ] {
        if threshold.is_none() {
            *threshold = var(name).and_then(|raw| warning_threshold(name, &raw));
        }
    }
    limits
}

/// Reads `WORKFLOW_ALLOW_SPECULATIVE_DECISIONS` as the Workflow SDK's
/// `getSpeculativeDecisionsEnv` does: `1` or `true` allows speculative
/// decisions, `0` or `false` forbids them, and anything else says nothing.
pub(crate) fn speculative_decisions() -> Option<bool> {
    speculative_decisions_from(std::env::var("WORKFLOW_ALLOW_SPECULATIVE_DECISIONS").ok())
}

fn speculative_decisions_from(raw: Option<String>) -> Option<bool> {
    match raw.as_deref() {
        Some("1" | "true") => Some(true),
        Some("0" | "false") => Some(false),
        _ => None,
    }
}

/// Reads a warning threshold as the Workflow SDK does: a nonnegative
/// integer, or else the core's default with a warning.
fn warning_threshold(name: &str, raw: &str) -> Option<u32> {
    if raw.is_empty() {
        return None;
    }
    let threshold = raw
        .trim()
        .parse::<f64>()
        .ok()
        .filter(|n| n.fract() == 0.0 && *n >= 0.0 && *n <= f64::from(u32::MAX))
        .map(|n| n as u32);
    if threshold.is_none() {
        warn_once(
            raw,
            &format!("Ignoring {name}: not a nonnegative integer; using default"),
        );
    }
    threshold
}

/// Reads an integer as the Workflow SDK's `envNumber` does, a negative one
/// as 0.
fn count(raw: &str) -> Option<u32> {
    let n = raw.trim().parse::<f64>().ok()?;
    (n.is_finite() && n.fract() == 0.0).then(|| n.clamp(0.0, f64::from(u32::MAX)) as u32)
}

/// Reads a limit of at least 1 as the Workflow SDK's `envNumber` does: one
/// that isn't set is the default, and one that is no integer is too, with a
/// warning.
fn limit(name: &str, raw: Option<String>, default: u32) -> u32 {
    let Some(raw) = raw.filter(|raw| !raw.is_empty()) else {
        return default;
    };
    count(&raw).map_or_else(
        || {
            warn_once(
                &raw,
                &format!("Ignoring {name}: not a finite integer; using default"),
            );
            default
        },
        |limit| limit.max(1),
    )
}

/// How often a stream's reader reads again after failed reads.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct ReconnectLimits {
    /// The most in a row, without a chunk.
    pub(crate) consecutive: u32,
    /// The most of one reader.
    pub(crate) total: u32,
}

impl ReconnectLimits {
    /// The Workflow SDK's `FRAMED_STREAM_MAX_RECONNECTS` and
    /// `FRAMED_STREAM_MAX_TOTAL_RECONNECTS`, or what their environment
    /// variables set.
    pub(crate) fn from_env() -> Self {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        let limit = |name: &str, default| limit(name, var(name), default);
        ReconnectLimits {
            consecutive: limit("WORKFLOW_FRAMED_STREAM_MAX_RECONNECTS", 50),
            total: limit("WORKFLOW_FRAMED_STREAM_MAX_TOTAL_RECONNECTS", 1000),
        }
    }
}

/// What a stream writer buffers and stores at once.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StreamLimits {
    /// How much a writer holds, buffered or being stored, before a write
    /// waits.
    pub(crate) buffered_bytes: usize,
    pub(crate) buffered_chunks: usize,
    /// The most one store takes. A larger chunk is stored alone.
    pub(crate) batch_bytes: usize,
    pub(crate) batch_chunks: usize,
}

impl StreamLimits {
    /// The Workflow SDK's limits, or what their environment variables set.
    pub(crate) fn from_env() -> Self {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Self {
        let limit = |name: &str, default| limit(name, var(name), default) as usize;
        StreamLimits {
            buffered_bytes: limit("WORKFLOW_STREAM_MAX_BUFFERED_BYTES", 8 << 20),
            buffered_chunks: limit("WORKFLOW_STREAM_MAX_INFLIGHT_CHUNKS", 1000),
            batch_bytes: limit("WORKFLOW_STREAM_MAX_BYTES_PER_BATCH", 1 << 20),
            batch_chunks: limit("WORKFLOW_STREAM_MAX_CHUNKS_PER_BATCH", 1000),
        }
    }
}

/// Reads a variable's milliseconds, kept within `min` and `max`, or
/// `default` when it holds no integer.
#[cfg(feature = "vercel")]
pub(crate) fn timeout(name: &str, default: Duration, min: Duration, max: Duration) -> Duration {
    timeout_from(name, std::env::var(name).ok(), default, min, max)
}

#[cfg(feature = "vercel")]
fn timeout_from(
    name: &str,
    raw: Option<String>,
    default: Duration,
    min: Duration,
    max: Duration,
) -> Duration {
    let Some(raw) = raw.filter(|raw| !raw.is_empty()) else {
        return default;
    };
    let Some(ms) = count(&raw) else {
        warn_once(
            &raw,
            &format!("Ignoring {name}: not a finite integer; using default"),
        );
        return default;
    };
    let timeout = Duration::from_millis(ms.into());
    if timeout < min || timeout > max {
        warn_once(&raw, &format!("{name} out of range; clamped"));
    }
    timeout.clamp(min, max)
}

/// Reads a number of seconds as the Workflow SDK's `envNumber` does, as
/// milliseconds: a value that isn't a finite number (or an integer, when
/// `integer`) is ignored, and one below `min` is clamped to it.
fn env_seconds(name: &str, raw: &str, integer: bool, min: f64) -> Option<Millis> {
    let parsed = raw.trim().parse::<f64>().ok().filter(|n| n.is_finite());
    let Some(seconds) = parsed.filter(|n| !integer || n.fract() == 0.0) else {
        let kind = if integer {
            "finite integer"
        } else {
            "finite number"
        };
        warn_once(
            raw,
            &format!("Ignoring {name}: not a {kind}; using default"),
        );
        return None;
    };
    if seconds < min {
        warn_once(raw, &format!("{name} below minimum {min}; clamped"));
        return Some(Millis((min * 1000.0) as u64));
    }
    Some(Millis((seconds * 1000.0).min(u64::MAX as f64) as u64))
}

/// Reads `WORKFLOW_MAX_INLINE_STEPS`, clamped to 16.
fn max_inline_steps(raw: &str) -> Option<u32> {
    let Ok(steps) = raw.trim().parse::<u64>() else {
        warn_once(
            raw,
            "Ignoring WORKFLOW_MAX_INLINE_STEPS: not a nonnegative integer; using default",
        );
        return None;
    };
    if steps > u64::from(MAX_INLINE_STEPS_LIMIT) {
        warn_once(raw, "WORKFLOW_MAX_INLINE_STEPS above maximum; clamped");
        return Some(MAX_INLINE_STEPS_LIMIT);
    }
    Some(steps as u32)
}

/// Reads a nonnegative finite number of milliseconds, dropping any fraction.
fn millis(raw: &str) -> Option<Millis> {
    let ms = raw.trim().parse::<f64>().ok()?;
    (ms.is_finite() && ms >= 0.0 && ms <= u64::MAX as f64).then_some(Millis(ms as u64))
}

/// Logs `message` once per process for each ignored value `raw`.
fn warn_once(raw: &str, message: &str) {
    static WARNED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let key = format!("{message}\0{raw}");
    let mut warned = WARNED
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if warned.insert(key) {
        tracing::warn!(value = raw, "{message}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconnect_limits_are_at_least_one() {
        for (raw, consecutive, total) in [
            (None, 50, 1000),
            (Some(""), 50, 1000),
            (Some("7"), 7, 7),
            (Some("0"), 1, 1),
            (Some("-3"), 1, 1),
            (Some("2.5"), 50, 1000),
            (Some("many"), 50, 1000),
        ] {
            let limits = ReconnectLimits::from_vars(|_| raw.map(str::to_owned));
            assert_eq!(limits, ReconnectLimits { consecutive, total }, "{raw:?}");
        }
    }

    #[cfg(feature = "vercel")]
    #[test]
    fn timeouts_stay_in_range() {
        let seconds = Duration::from_secs;
        for (raw, want) in [
            ("", 60),
            ("15000", 15),
            ("1", 10),
            ("-1", 10),
            ("600000", 120),
            ("soon", 60),
            ("15000.5", 60),
        ] {
            let timeout = timeout_from(
                "T",
                Some(raw.into()),
                seconds(60),
                seconds(10),
                seconds(120),
            );
            assert_eq!(timeout, seconds(want), "{raw}");
        }
    }

    #[test]
    fn reads_the_codec_from_the_environment() {
        let vars = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| (*value).to_owned())
            }
        };
        assert_eq!(codec_from(vars(&[])), Codec::Zstd);
        assert_eq!(
            codec_from(vars(&[("WORKFLOW_COMPRESSION_CODEC", "gzip")])),
            Codec::Gzip
        );
        assert_eq!(
            codec_from(vars(&[("WORKFLOW_COMPRESSION_CODEC", "zstd")])),
            Codec::Zstd
        );
        assert_eq!(
            codec_from(vars(&[
                ("WORKFLOW_DISABLE_COMPRESSION", "1"),
                ("WORKFLOW_COMPRESSION_CODEC", "gzip")
            ])),
            Codec::None
        );
    }

    #[test]
    fn reads_the_optimizations_from_the_environment() {
        let vars = |pairs: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| (*value).to_owned())
            }
        };
        assert_eq!(optimizations_from(vars(&[])), Optimizations::default());
        assert!(optimizations_from(vars(&[])).turbo());
        assert!(!optimizations_from(vars(&[("WORKFLOW_TURBO", "FALSE")])).turbo());
        assert!(!optimizations_from(vars(&[("WORKFLOW_TURBO", "0")])).turbo());
        assert!(optimizations_from(vars(&[("WORKFLOW_TURBO", "yes")])).turbo());
        assert!(optimizations_from(vars(&[("WORKFLOW_TURBO", "")])).turbo());
        assert!(
            optimizations_from(vars(&[("WORKFLOW_OPTIMISTIC_INLINE_START", "false")]))
                .optimistic_inline_start_disabled()
        );
        assert!(
            optimizations_from(vars(&[("WORKFLOW_OPTIMISTIC_BACKGROUND_START", "TRUE")]))
                .optimistic_background_start()
        );
        assert!(
            !optimizations_from(vars(&[
                ("WORKFLOW_OPTIMISTIC_BACKGROUND_START", "1"),
                ("WORKFLOW_OPTIMISTIC_INLINE_START", "0")
            ]))
            .optimistic_background_start()
        );
    }

    #[test]
    fn reads_the_limits_from_the_environment() {
        let limits = with_vars(
            &Limits::default(),
            vars(&[
                ("WORKFLOW_MAX_INLINE_STEPS", "5"),
                ("WORKFLOW_V2_TIMEOUT_MS", "90000"),
                ("WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS", "0"),
                ("WORKFLOW_REPLAY_TIMEOUT_MS", "120000.5"),
                ("WORKFLOW_MAX_EVENTS_OVERRIDE", "1000"),
                ("WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS", "60"),
                ("WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS", "7.5"),
                ("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS", "0"),
                ("WORKFLOW_ORCHESTRATOR_FEED_POLL_INTERVAL_MS", "30000"),
            ]),
        );
        assert_eq!(limits.orchestrator_poll_interval, Some(Millis(0)));
        assert_eq!(limits.orchestrator_feed_poll_interval, Some(Millis(30_000)));
        assert_eq!(limits.wait_continuation_max_delay, Some(Millis(60_000)));
        assert_eq!(limits.near_elapsed_wait_threshold, Some(Millis(7_500)));
        assert_eq!(limits.max_inline_steps, Some(5));
        assert_eq!(limits.max_inline_steps_duration, Some(Millis(90_000)));
        assert_eq!(limits.inline_step_deadline_margin, Some(Millis(0)));
        assert_eq!(limits.replay_timeout, Some(Millis(120_000)));
        assert_eq!(limits.max_events, Some(1000));
    }

    #[test]
    fn keeps_the_limits_already_set() {
        let set = Limits {
            max_inline_steps: Some(0),
            replay_timeout: Some(Millis(60_000)),
            ..Limits::default()
        };
        let limits = with_vars(
            &set,
            vars(&[
                ("WORKFLOW_MAX_INLINE_STEPS", "5"),
                ("WORKFLOW_REPLAY_TIMEOUT_MS", "120000"),
            ]),
        );
        assert_eq!(limits, set);
    }

    #[test]
    fn reads_the_stream_limits_from_the_environment() {
        let limits = |pairs| {
            let limits = StreamLimits::from_vars(vars(pairs));
            (
                limits.buffered_bytes,
                limits.buffered_chunks,
                limits.batch_bytes,
                limits.batch_chunks,
            )
        };
        assert_eq!(limits(&[]), (8 << 20, 1000, 1 << 20, 1000));
        assert_eq!(
            limits(&[
                ("WORKFLOW_STREAM_MAX_BUFFERED_BYTES", "64"),
                ("WORKFLOW_STREAM_MAX_INFLIGHT_CHUNKS", "0"),
                ("WORKFLOW_STREAM_MAX_BYTES_PER_BATCH", "1.5"),
                ("WORKFLOW_STREAM_MAX_CHUNKS_PER_BATCH", "2"),
            ]),
            (64, 1, 1 << 20, 2)
        );
    }

    #[test]
    fn clamps_the_inline_steps_to_16() {
        let limits = with_vars(
            &Limits::default(),
            vars(&[("WORKFLOW_MAX_INLINE_STEPS", "40")]),
        );
        assert_eq!(limits.max_inline_steps, Some(16));
    }

    #[test]
    fn clamps_the_wait_limits_to_their_minimums() {
        let limits = with_vars(
            &Limits::default(),
            vars(&[
                ("WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS", "0"),
                ("WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS", "-3"),
            ]),
        );
        assert_eq!(limits.wait_continuation_max_delay, Some(Millis(1_000)));
        assert_eq!(limits.near_elapsed_wait_threshold, Some(Millis(0)));
    }

    #[test]
    fn ignores_invalid_values() {
        for (name, value) in [
            ("WORKFLOW_MAX_INLINE_STEPS", "-1"),
            ("WORKFLOW_MAX_INLINE_STEPS", "two"),
            ("WORKFLOW_V2_TIMEOUT_MS", "0"),
            ("WORKFLOW_V2_TIMEOUT_MS", "inf"),
            ("WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS", "-5"),
            ("WORKFLOW_REPLAY_TIMEOUT_MS", "0"),
            ("WORKFLOW_REPLAY_TIMEOUT_MS", "NaN"),
            ("WORKFLOW_MAX_EVENTS_OVERRIDE", "0"),
            ("WORKFLOW_MAX_EVENTS_OVERRIDE", "1.5"),
            ("WORKFLOW_MAX_EVENTS_OVERRIDE", ""),
            ("WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS", "1.5"),
            ("WORKFLOW_WAIT_CONTINUATION_MAX_DELAY_SECONDS", "soon"),
            ("WORKFLOW_NEAR_ELAPSED_WAIT_THRESHOLD_SECONDS", "inf"),
            ("WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS", "-1"),
        ] {
            let limits = with_vars(&Limits::default(), vars(&[(name, value)]));
            assert_eq!(limits, Limits::default(), "{name}={value:?}");
        }
    }

    /// Returns a variable reader over `pairs`.
    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        move |name| {
            pairs
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, value)| value.clone())
        }
    }
}

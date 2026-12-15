//! Global counters and the `Combined stats:` status line (design §7).
//!
//! Counters are process-global atomics (this binary is one process = one
//! `Sz_init`), mirroring `sz_simple_redoer_rust`'s style. Both run paths (the
//! mixed tokio path and the pure-redoer path) share them.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use crate::senzing::SzEnv;
use sz_rust_sdk::prelude::*;

/// Throughput reporting interval, in processed load records (consumer parity:
/// `Processed N adds, R records per second` every 10 000 adds).
pub const THROUGHPUT_INTERVAL: u64 = 10_000;

/// Emits the sibling drivers' `Processed N adds, R records per second` line
/// every [`THROUGHPUT_INTERVAL`] adds. Backend-agnostic: the caller feeds it
/// the running add count after each settled add.
pub struct ThroughputTicker {
    last_at: Instant,
}

impl Default for ThroughputTicker {
    fn default() -> Self {
        Self {
            last_at: Instant::now(),
        }
    }
}

impl ThroughputTicker {
    /// Returns the records/sec figure when `processed` just crossed an interval
    /// boundary (and resets the window), else `None`. `-1` mirrors the Python
    /// sibling when the window is zero-length.
    pub fn observe(&mut self, before: u64, processed: u64) -> Option<i64> {
        if processed > before && processed.is_multiple_of(THROUGHPUT_INTERVAL) {
            let elapsed = self.last_at.elapsed().as_secs_f64();
            let speed = if elapsed > 0.0 {
                (THROUGHPUT_INTERVAL as f64 / elapsed) as i64
            } else {
                -1
            };
            self.last_at = Instant::now();
            Some(speed)
        } else {
            None
        }
    }

    /// Prints the throughput line if an interval boundary was crossed.
    pub fn report(&mut self, before: u64, processed: u64) {
        if let Some(speed) = self.observe(before, processed) {
            println!("Processed {processed} adds, {speed} records per second");
        }
    }
}

/// Response from the dedicated stats thread (blocking engine calls happen
/// there, never on an async task).
pub struct StatsPayload {
    pub engine_stats: Option<String>,
}

/// Dedicated thread owning one engine handle for blocking `get_stats()`.
/// Shared by every async backend (RabbitMQ, SQS); the pure redoer calls
/// `get_stats` on its own monitor thread instead.
///
/// TODO(reporting): reinstate a redo-backlog gauge WITHOUT count_redo_records().
/// count_redo_records() = `COUNT(*) FROM SYS_EVAL_QUEUE` (full table scan) and
/// dominated DB user CPU at billion-record scale. Reintroduce backlog via a cheap source
/// (e.g. engine get_stats redo counters, or a DB-side metadata rowcount like
/// sys.dm_db_partition_stats / pg_class.reltuples) so a backlog field can be
/// reported at ~zero DB cost.
pub fn stats_loop(
    env: Arc<SzEnv>,
    req_rx: std::sync::mpsc::Receiver<()>,
    resp_tx: tokio::sync::mpsc::Sender<StatsPayload>,
) {
    let engine = match env.get_engine() {
        Ok(e) => e,
        Err(e) => {
            tracing::error!("stats thread: failed to get engine: {e}");
            return;
        }
    };
    while req_rx.recv().is_ok() {
        let engine_stats = match engine.get_stats() {
            Ok(stats) => Some(stats),
            Err(e) => {
                tracing::warn!("get_stats failed: {e}");
                None
            }
        };
        if resp_tx
            .blocking_send(StatsPayload { engine_stats })
            .is_err()
        {
            break;
        }
    }
}

/// Handles for the dedicated stats thread of an async backend.
pub struct StatsThread {
    /// One `()` per monitor tick requests a `get_stats()`; dropping it stops
    /// the thread.
    pub req_tx: std::sync::mpsc::Sender<()>,
    pub resp_rx: tokio::sync::mpsc::Receiver<StatsPayload>,
    pub handle: std::thread::JoinHandle<()>,
}

/// Spawns `sz-stats` running [`stats_loop`] (blocking `get_stats` only).
pub fn spawn_stats_thread(env: &Arc<SzEnv>) -> anyhow::Result<StatsThread> {
    use anyhow::Context;
    let stats_env = env.clone();
    let (req_tx, req_rx) = std::sync::mpsc::channel::<()>();
    let (resp_tx, resp_rx) = tokio::sync::mpsc::channel::<StatsPayload>(1);
    let handle = std::thread::Builder::new()
        .name("sz-stats".to_string())
        .spawn(move || stats_loop(stats_env, req_rx, resp_tx))
        .context("failed to spawn stats thread")?;
    Ok(StatsThread {
        req_tx,
        resp_rx,
        handle,
    })
}

/// Rate state for the async backends' `Combined stats:` line: one line per
/// stats-thread answer, rates computed over the time since the previous one.
pub struct StatusTicker {
    redo_percent: u8,
    load_pref: usize,
    redo_pref: usize,
    replicate_pref: usize,
    output: StatusOutput,
    last_status_at: Instant,
    prev_adds: usize,
    prev_redos: usize,
    prev_replicates: usize,
}

impl StatusTicker {
    /// Starts the rate window now. `replicate_pref` is 0 unless a replicate
    /// work class is configured; `output` says where each status goes.
    pub fn new(
        redo_percent: u8,
        load_pref: usize,
        redo_pref: usize,
        replicate_pref: usize,
        output: StatusOutput,
    ) -> Self {
        Self {
            redo_percent,
            load_pref,
            redo_pref,
            replicate_pref,
            output,
            last_status_at: Instant::now(),
            prev_adds: 0,
            prev_redos: 0,
            prev_replicates: 0,
        }
    }

    /// Prints the `Engine stats:` line (when present) then the status line.
    pub fn on_payload(&mut self, payload: &StatsPayload, mq_depth: Option<u32>) {
        if let Some(engine_stats) = &payload.engine_stats {
            // The prefix is MANDATORY: the harness scrapes on
            // "Engine stats:" (the bare {"workload":...} line broke
            // scrape_engine_stats — FAQ-documented bug).
            println!("Engine stats: {engine_stats}");
        }
        let now = Instant::now();
        let dt = now
            .duration_since(self.last_status_at)
            .as_secs_f64()
            .max(0.001);
        let adds = ADDS_PROCESSED.load(Ordering::Relaxed);
        let redos = REDOS_PROCESSED.load(Ordering::Relaxed);
        let replicates = REPLICATES_PROCESSED.load(Ordering::Relaxed);
        report_status(
            &self.output,
            &StatusLine {
                redo_percent: self.redo_percent,
                load_pref: self.load_pref,
                redo_pref: self.redo_pref,
                replicate_pref: self.replicate_pref,
                adds,
                adds_rate: (adds - self.prev_adds) as f64 / dt,
                redos,
                redos_rate: (redos - self.prev_redos) as f64 / dt,
                replicates,
                replicates_rate: replicates.saturating_sub(self.prev_replicates) as f64 / dt,
                mq_depth,
            },
        );
        self.prev_adds = adds;
        self.prev_redos = redos;
        self.prev_replicates = replicates;
        self.last_status_at = now;
    }
}

/// Prints the final `Processed total of ...` line every mode emits (e2e tests
/// and tooling scrape the prefix and the first number). `adds` counts
/// successful adds ONLY; dead-lettered records are reported as `rejected`.
pub fn print_final_totals(adds: u64) {
    println!(
        "{}",
        final_totals_line(
            adds,
            REDOS_PROCESSED.load(Ordering::Relaxed),
            ADDS_REJECTED.load(Ordering::Relaxed),
            REDOS_DROPPED.load(Ordering::Relaxed),
            ERRORS.load(Ordering::Relaxed),
        )
    );
}

/// The `Processed total of ...` line for the given counters.
fn final_totals_line(
    adds: u64,
    redos: usize,
    rejected: usize,
    redos_dropped: usize,
    errors: usize,
) -> String {
    format!(
        "Processed total of {adds} adds, {redos} redo records ({rejected} rejected, \
         {redos_dropped} redo dropped, {errors} errors)"
    )
}

/// Global run flag: flipped to `false` on shutdown (signal or fatal error).
pub static RUNNING: AtomicBool = AtomicBool::new(true);

/// Set when a worker/fetcher hits a fatal condition so the process exits
/// non-zero after orderly teardown.
pub static WORKER_FATAL: AtomicBool = AtomicBool::new(false);

/// Set by the redo fetcher when the file-mode redo drain cap
/// (`--redo-drain-max-secs`) stopped redo fetching before the queue drained.
/// Not a fatal error: the run finishes its orderly teardown and exits with
/// `runtime::EXIT_REDO_DRAIN_CAP`.
pub static REDO_DRAIN_CAP_EXPIRED: AtomicBool = AtomicBool::new(false);

pub static ADDS_PROCESSED: AtomicUsize = AtomicUsize::new(0);
pub static ADDS_REJECTED: AtomicUsize = AtomicUsize::new(0);
pub static REDOS_PROCESSED: AtomicUsize = AtomicUsize::new(0);
pub static REDOS_DROPPED: AtomicUsize = AtomicUsize::new(0);
pub static ERRORS: AtomicUsize = AtomicUsize::new(0);

/// Number of redo records currently inside `process_redo_record`. Used by the
/// fetcher's drain-tail short re-probe (design §9-Q9): while in-flight redo can
/// still enqueue cascades, an empty `get_redo_record()` probe must not sleep
/// the full `redo_sleep_secs`.
pub static REDO_IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);

/// Non-empty `get_redo_record()` results, counted by the fetcher as soon as
/// the record is dequeued (before it is handed to the workers), so
/// `REDO_FETCHED - REDOS_PROCESSED - REDOS_DROPPED` covers records still
/// waiting in the channel and never goes negative. Exported for callers that
/// must prove "no redo outstanding" (e.g. a settle protocol).
pub static REDO_FETCHED: AtomicU64 = AtomicU64::new(0);

/// `get_redo_record()` probes that came back empty.
pub static REDO_EMPTY_PROBES: AtomicU64 = AtomicU64::new(0);

/// Cumulative wall-clock nanoseconds workers spent inside load / redo engine
/// calls. Their ratio is the measured `redo_share_effective`, so the redo
/// capacity floor is verifiable from logs rather than assumed (design §7).
pub static LOAD_BUSY_NS: AtomicU64 = AtomicU64::new(0);
pub static REDO_BUSY_NS: AtomicU64 = AtomicU64::new(0);

/// Replicate-class counters (absent unless a replicate work class is
/// configured): jobs whose handler returned `Ok` / `Err`, and the cumulative
/// wall-clock nanoseconds workers spent inside the replicate handler.
pub static REPLICATES_PROCESSED: AtomicUsize = AtomicUsize::new(0);
pub static REPLICATES_FAILED: AtomicUsize = AtomicUsize::new(0);
pub static REPLICATE_BUSY_NS: AtomicU64 = AtomicU64::new(0);

static START_TIME: OnceLock<Instant> = OnceLock::new();

/// Process start time (first call wins; call once early in `main`).
pub fn start_time() -> Instant {
    *START_TIME.get_or_init(Instant::now)
}

/// Throughput of `count` items over `secs` seconds; 0 when no time has
/// elapsed (never a division by zero).
pub fn per_sec(count: usize, secs: f64) -> f64 {
    if secs > 0.0 { count as f64 / secs } else { 0.0 }
}

/// Inputs for one `Combined stats:` status line (design §7).
pub struct StatusLine {
    pub redo_percent: u8,
    pub load_pref: usize,
    pub redo_pref: usize,
    /// Replicate-preferring workers; 0 when no replicate class is configured
    /// (the stdout line then carries no replicate fields at all).
    pub replicate_pref: usize,
    pub adds: usize,
    pub adds_rate: f64,
    pub redos: usize,
    pub redos_rate: f64,
    pub replicates: usize,
    pub replicates_rate: f64,
    /// Latest passive-declare depth; `None` when unknown (or at redo% = 100,
    /// where no AMQP connection exists and the field is omitted).
    pub mq_depth: Option<u32>,
}

/// Everything one status tick knows: the [`StatusLine`] inputs plus the
/// process-global counters read at the same instant. This is what a
/// [`StatsSink`] receives and what the stdout line is rendered from, so the two
/// can never disagree.
#[derive(Debug, Clone, PartialEq)]
pub struct StatusSnapshot {
    /// Derived mode string (`load_only`, `redo_only`, `mixed`, `redo_drain`).
    pub mode: &'static str,
    pub redo_percent: u8,
    /// Worker counts per preference class.
    pub load_pref: usize,
    pub redo_pref: usize,
    pub replicate_pref: usize,
    pub adds: usize,
    pub adds_rate: f64,
    pub adds_rejected: usize,
    pub redos: usize,
    pub redos_rate: f64,
    pub redos_dropped: usize,
    pub replicates: usize,
    pub replicates_rate: f64,
    pub replicates_failed: usize,
    pub errors: usize,
    pub mq_depth: Option<u32>,
    /// Cumulative wall-clock nanoseconds workers spent in each class's engine
    /// work.
    pub load_busy_ns: u64,
    pub redo_busy_ns: u64,
    pub replicate_busy_ns: u64,
}

impl StatusLine {
    /// Reads the global counters and pairs them with this line's inputs.
    pub fn snapshot(&self) -> StatusSnapshot {
        StatusSnapshot {
            mode: mode(self),
            redo_percent: self.redo_percent,
            load_pref: self.load_pref,
            redo_pref: self.redo_pref,
            replicate_pref: self.replicate_pref,
            adds: self.adds,
            adds_rate: self.adds_rate,
            adds_rejected: ADDS_REJECTED.load(Ordering::Relaxed),
            redos: self.redos,
            redos_rate: self.redos_rate,
            redos_dropped: REDOS_DROPPED.load(Ordering::Relaxed),
            replicates: self.replicates,
            replicates_rate: self.replicates_rate,
            replicates_failed: REPLICATES_FAILED.load(Ordering::Relaxed),
            errors: ERRORS.load(Ordering::Relaxed),
            mq_depth: self.mq_depth,
            load_busy_ns: LOAD_BUSY_NS.load(Ordering::Relaxed),
            redo_busy_ns: REDO_BUSY_NS.load(Ordering::Relaxed),
            replicate_busy_ns: REPLICATE_BUSY_NS.load(Ordering::Relaxed),
        }
    }
}

/// Receives every status tick as a structured [`StatusSnapshot`], on the same
/// cadence and from the same call sites as the stdout `Combined stats:` line
/// (queue loop, file loader, pure redoer). It runs on the monitor thread /
/// async task that emits the status, so it must return promptly and must not
/// block: a slow sink delays the monitor, not the workers.
///
/// `Debug` is a supertrait only because `Config` derives `Debug`.
pub trait StatsSink: Send + Sync + std::fmt::Debug {
    /// One status tick.
    fn status(&self, s: &StatusSnapshot);
}

/// Where a status tick goes: the optional [`StatsSink`] and the stdout switch.
/// The default (no sink, stdout on) is today's behaviour exactly.
#[derive(Clone, Debug)]
pub struct StatusOutput {
    pub sink: Option<Arc<dyn StatsSink>>,
    pub stdout: bool,
}

impl Default for StatusOutput {
    fn default() -> Self {
        Self {
            sink: None,
            stdout: true,
        }
    }
}

impl StatusOutput {
    /// The output selected by `config` (`stats_sink`, `status_stdout`).
    pub fn from_config(config: &crate::config::Config) -> Self {
        Self {
            sink: config.stats_sink.clone(),
            stdout: config.status_stdout,
        }
    }
}

/// Delivers one status tick: to the sink (if any) and, when `output.stdout`,
/// as the `Combined stats:` line on stdout.
pub fn report_status(output: &StatusOutput, line: &StatusLine) {
    report_status_to(output, line, &mut std::io::stdout().lock());
}

/// [`report_status`] with the stdout writer injected.
pub fn report_status_to(output: &StatusOutput, line: &StatusLine, out: &mut impl std::io::Write) {
    let snapshot = line.snapshot();
    if let Some(sink) = &output.sink {
        sink.status(&snapshot);
    }
    if output.stdout {
        // A broken stdout is not worth failing the monitor over (println!
        // would panic on it; this drops the line instead).
        let _ = writeln!(out, "Combined stats: {}", status_json(&snapshot));
    }
}

/// Emits the machine-parseable `Combined stats: {...}` line to stdout (the
/// pre-hook entry point; equivalent to [`report_status`] with the default
/// output).
pub fn emit_status_line(s: &StatusLine) {
    report_status(&StatusOutput::default(), s);
}

/// The JSON object of the `Combined stats:` line.
///
/// Endpoint consistency (design §7): at redo% = 0 the redo fields are omitted
/// (no redo work happens there, design §3); at redo% = 100 the add/MQ fields are omitted (no
/// AMQP connection exists). Replicate fields appear only when a replicate
/// class exists, so a binary without one prints the exact same line as before.
/// The prefix `Combined stats:` is distinct from `Engine stats:` so harness
/// parsers can split driver-level from engine-level metrics.
fn status_json(s: &StatusSnapshot) -> serde_json::Value {
    let mut obj = serde_json::Map::new();
    if s.redo_percent < 100 {
        obj.insert("adds".into(), s.adds.into());
        obj.insert("adds_rate".into(), round1(s.adds_rate).into());
        obj.insert("adds_rejected".into(), s.adds_rejected.into());
        if let Some(depth) = s.mq_depth {
            obj.insert("mq_depth".into(), depth.into());
        }
    }
    if s.redo_percent > 0 {
        obj.insert("redos".into(), s.redos.into());
        obj.insert("redos_rate".into(), round1(s.redos_rate).into());
        obj.insert("redos_dropped".into(), s.redos_dropped.into());
    }
    if s.replicate_pref > 0 {
        obj.insert("replicates".into(), s.replicates.into());
        obj.insert("replicates_rate".into(), round1(s.replicates_rate).into());
        obj.insert("replicates_failed".into(), s.replicates_failed.into());
    }
    obj.insert("errors".into(), s.errors.into());

    if s.load_busy_ns + s.redo_busy_ns > 0 {
        let share = s.redo_busy_ns as f64 / (s.load_busy_ns + s.redo_busy_ns) as f64;
        obj.insert(
            "redo_share_effective".into(),
            ((share * 1000.0).round() / 1000.0).into(),
        );
    }

    obj.insert("mode".into(), s.mode.into());
    let mut threads = serde_json::json!({ "load_pref": s.load_pref, "redo_pref": s.redo_pref });
    if s.replicate_pref > 0 {
        threads["replicate_pref"] = s.replicate_pref.into();
    }
    obj.insert("threads".into(), threads);
    serde_json::Value::Object(obj)
}

fn round1(v: f64) -> f64 {
    (v * 10.0).round() / 10.0
}

/// Mode is derived, not tracked: the scheduler has no mode state machine
/// (design §2.2) — this string exists purely for log readability.
fn mode(s: &StatusLine) -> &'static str {
    match s.redo_percent {
        0 => "load_only",
        100 => "redo_only",
        _ => match s.mq_depth {
            Some(0) => "redo_drain",
            _ => "mixed",
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_sec_divides_and_never_by_zero() {
        assert_eq!(per_sec(10, 4.0), 2.5);
        assert_eq!(per_sec(10, 0.0), 0.0, "no elapsed time: 0, not inf");
        assert_eq!(per_sec(0, 3.0), 0.0);
    }

    #[test]
    fn throughput_ticker_fires_only_on_interval_boundary_crossings() {
        let mut t = ThroughputTicker::default();
        assert_eq!(t.observe(0, 1), None);
        assert_eq!(t.observe(9_999, 9_999), None, "no progress -> no report");
        assert!(t.observe(9_999, 10_000).is_some());
        assert_eq!(t.observe(10_000, 10_001), None);
        assert!(t.observe(19_999, 20_000).is_some());
    }

    #[test]
    fn status_ticker_advances_its_rate_window_per_payload() {
        let mut t = StatusTicker::new(20, 10, 2, 0, StatusOutput::default());
        let first = t.last_status_at;
        std::thread::sleep(std::time::Duration::from_millis(2));
        t.on_payload(&StatsPayload { engine_stats: None }, Some(3));
        assert!(t.last_status_at > first);
        // Counters only grow, so the snapshot never exceeds the live value.
        assert!(t.prev_adds <= ADDS_PROCESSED.load(Ordering::Relaxed));
        assert!(t.prev_redos <= REDOS_PROCESSED.load(Ordering::Relaxed));
        assert_eq!((t.redo_percent, t.load_pref, t.redo_pref), (20, 10, 2));
    }

    #[test]
    fn final_totals_line_keeps_prefix_and_add_count_first() {
        assert_eq!(
            final_totals_line(1, 4, 2, 0, 3),
            "Processed total of 1 adds, 4 redo records (2 rejected, 0 redo dropped, 3 errors)"
        );
    }

    #[test]
    fn mode_derivation() {
        let mut s = StatusLine {
            redo_percent: 20,
            load_pref: 10,
            redo_pref: 2,
            replicate_pref: 0,
            adds: 0,
            adds_rate: 0.0,
            redos: 0,
            redos_rate: 0.0,
            replicates: 0,
            replicates_rate: 0.0,
            mq_depth: Some(5),
        };
        assert_eq!(mode(&s), "mixed");
        s.mq_depth = Some(0);
        assert_eq!(mode(&s), "redo_drain");
        s.redo_percent = 0;
        assert_eq!(mode(&s), "load_only");
        s.redo_percent = 100;
        assert_eq!(mode(&s), "redo_only");
    }

    // --- C4: stats hook + stdout switch -----------------------------------------

    #[derive(Debug, Default)]
    struct Collect(std::sync::Mutex<Vec<StatusSnapshot>>);

    impl StatsSink for Collect {
        fn status(&self, s: &StatusSnapshot) {
            self.0.lock().unwrap().push(s.clone());
        }
    }

    fn line(replicate_pref: usize) -> StatusLine {
        StatusLine {
            redo_percent: 20,
            load_pref: 7,
            redo_pref: 2,
            replicate_pref,
            adds: 100,
            adds_rate: 12.34,
            redos: 10,
            redos_rate: 1.0,
            replicates: 5,
            replicates_rate: 0.5,
            mq_depth: Some(3),
        }
    }

    #[test]
    fn the_stats_sink_receives_each_snapshot() {
        let sink = Arc::new(Collect::default());
        let out = StatusOutput {
            sink: Some(sink.clone()),
            stdout: false,
        };
        let mut stdout = Vec::new();
        report_status_to(&out, &line(1), &mut stdout);
        report_status_to(&out, &line(1), &mut stdout);
        let got = sink.0.lock().unwrap();
        assert_eq!(got.len(), 2, "one snapshot per tick");
        let s = &got[0];
        assert_eq!((s.load_pref, s.redo_pref, s.replicate_pref), (7, 2, 1));
        assert_eq!((s.adds, s.redos, s.replicates), (100, 10, 5));
        assert_eq!(s.mq_depth, Some(3));
        assert_eq!(s.mode, "mixed");
        assert!(stdout.is_empty(), "status_stdout = false prints nothing");
    }

    #[test]
    fn stdout_stays_on_by_default_and_with_a_sink() {
        let mut stdout = Vec::new();
        report_status_to(&StatusOutput::default(), &line(0), &mut stdout);
        let text = String::from_utf8(stdout).unwrap();
        assert!(text.starts_with("Combined stats: {"), "{text}");
        let sink = Arc::new(Collect::default());
        let out = StatusOutput {
            sink: Some(sink.clone()),
            stdout: true,
        };
        let mut stdout = Vec::new();
        report_status_to(&out, &line(0), &mut stdout);
        assert!(!stdout.is_empty(), "sink does not silence stdout by itself");
        assert_eq!(sink.0.lock().unwrap().len(), 1);
    }

    /// With no replicate class the line has no replicate fields at all: the
    /// output of an existing binary is byte-for-byte the pre-hook shape.
    #[test]
    fn the_stdout_line_has_replicate_fields_only_with_a_replicate_class() {
        let without = status_json(&line(0).snapshot()).to_string();
        assert!(!without.contains("replicate"), "{without}");
        let with = status_json(&line(1).snapshot());
        assert_eq!(with["replicates"], 5);
        assert_eq!(with["replicates_rate"], 0.5);
        assert_eq!(with["threads"]["replicate_pref"], 1);
        assert_eq!(with["threads"]["load_pref"], 7);
    }

    #[test]
    fn the_snapshot_carries_per_class_busy_time() {
        LOAD_BUSY_NS.fetch_add(3, Ordering::Relaxed);
        REDO_BUSY_NS.fetch_add(2, Ordering::Relaxed);
        REPLICATE_BUSY_NS.fetch_add(1, Ordering::Relaxed);
        let s = line(1).snapshot();
        assert!(s.load_busy_ns >= 3 && s.redo_busy_ns >= 2 && s.replicate_busy_ns >= 1);
    }
}

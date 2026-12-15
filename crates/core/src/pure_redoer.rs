//! The redo% = 100 endpoint: pure redoer, no AMQP, no tokio.
//!
//! The binary degenerates to `sz_simple_redoer_rust`'s pure `std::thread`
//! shape (design §1.1): the AMQP connection is never opened, the tokio runtime
//! is never built, and `SENZING_AMQP_URL` / `SENZING_RABBITMQ_QUEUE` may be
//! entirely unset. One fetcher thread + N redo-preferring workers + a monitor
//! loop on the main thread.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::senzing::SzEnv;
use sz_rust_sdk::prelude::*;
use tracing::{info, warn};

use crate::config::Config;
use crate::info_sink::{FlushTimer, fail_fatal};
use crate::redo::{fetcher_loop, interruptible_sleep};
use crate::stats::{self, ERRORS, REDOS_DROPPED, REDOS_PROCESSED, RUNNING, WORKER_FATAL};
use crate::worker::{
    Class, RedoInFlight, RedoJob, RedoSide, WorkerCtx, join_workers_bounded,
    monitor_redo_in_flight, redo_flags, worker_loop,
};

/// Runs the pure-redoer topology until SIGINT/SIGTERM (installed by `main`
/// via `ctrlc`, which flips [`RUNNING`]) or a fatal error.
///
/// Returns `(workers_clean, result)`: `workers_clean` is `true` iff every
/// engine thread finished within the shutdown grace window; when `false`,
/// `main` must SKIP the native environment destroy (redoer FIX-3).
pub fn run(config: &Config, env: Arc<SzEnv>) -> (bool, anyhow::Result<()>) {
    let n_workers = config.threads;
    if config.replicate_enabled() {
        // `validate_replicate` refuses this split up front; a hand-built
        // Config must not silently drop its replicate class here.
        return (
            true,
            Err(anyhow::anyhow!(
                "a replicate work class cannot be combined with redo% = 100"
            )),
        );
    }
    info!(
        "Pure redoer (redo% = 100): {n_workers} workers, no AMQP connection, \
         no tokio runtime"
    );
    // Log active-config-id vs default at startup (diagnostic; see combined.rs).
    crate::config_reload::log_startup_config(&env);

    // Channel capacity |B| + 2 with |B| = N at this endpoint (design §2.3):
    // small on purpose — fetched-but-unprocessed redo records are lost on
    // crash, so the fetcher must not run far ahead of the workers.
    let (redo_tx, redo_rx) = std::sync::mpsc::sync_channel::<RedoJob>(n_workers + 2);
    let redo_rx = Arc::new(Mutex::new(redo_rx));
    let in_flight: Arc<Mutex<RedoInFlight>> = Arc::new(Mutex::new(HashMap::new()));
    let rflags = redo_flags(config.with_info());

    // --- Workers --------------------------------------------------------------
    let mut handles = Vec::with_capacity(n_workers + 1);
    for worker_id in 0..n_workers {
        let ctx = WorkerCtx {
            worker_id,
            class: Class::RedoPreferring,
            env: env.clone(),
            load: None,
            redo: Some(RedoSide {
                redo_rx: redo_rx.clone(),
                in_flight: in_flight.clone(),
            }),
            replicate: None,
            add_flags: None,
            redo_flags: rflags,
            want_info: config.info,
            transform: Default::default(),
            handler: Default::default(),
            info_sink: config.info_sink.clone(),
            redo_stats_interval: config.redo_stats_interval,
        };
        match std::thread::Builder::new()
            .name(format!("sz-worker-{worker_id}"))
            .spawn(move || worker_loop(ctx))
        {
            Ok(handle) => handles.push(handle),
            Err(e) => {
                RUNNING.store(false, Ordering::Relaxed);
                drop(redo_tx);
                let workers_clean = join_workers_bounded(handles);
                return (
                    workers_clean,
                    Err(anyhow::anyhow!("failed to spawn worker thread: {e}")),
                );
            }
        }
    }

    // --- Fetcher ---------------------------------------------------------------
    // The fetcher derives its own engine handle inside its thread (handles are
    // not Send); a failure there flips WORKER_FATAL/RUNNING, which the monitor
    // loop below observes.
    let fetcher_env = env.clone();
    let sleep_secs = config.redo_sleep_secs;
    match std::thread::Builder::new()
        .name("sz-redo-fetcher".to_string())
        .spawn(move || fetcher_loop(fetcher_env, redo_tx, sleep_secs, None, None, None))
    {
        Ok(handle) => handles.push(handle),
        Err(e) => {
            RUNNING.store(false, Ordering::Relaxed);
            let workers_clean = join_workers_bounded(handles);
            return (
                workers_clean,
                Err(anyhow::anyhow!("failed to spawn redo fetcher: {e}")),
            );
        }
    }

    // --- Monitor loop (main thread, own engine handle) -------------------------
    let monitor_engine = match env.get_engine() {
        Ok(engine) => engine,
        Err(e) => {
            RUNNING.store(false, Ordering::Relaxed);
            let workers_clean = join_workers_bounded(handles);
            return (workers_clean, Err(anyhow::Error::from(e)));
        }
    };

    let interval = Duration::from_secs((config.long_record_secs / 2).max(1));
    // Wake for whichever comes first: the stats tick or the INFO sink flush.
    let tick = if config.info_sink.is_enabled() {
        interval.min(config.info_sink_flush)
    } else {
        interval
    };
    let mut flush_timer = FlushTimer::new(config.info_sink_flush);
    let mut stats_timer = FlushTimer::new(interval);
    let mut last_status_at = Instant::now();
    let mut prev_redos: usize = 0;
    let status_output = stats::StatusOutput::from_config(config);

    while RUNNING.load(Ordering::Relaxed) {
        interruptible_sleep(tick);
        if !RUNNING.load(Ordering::Relaxed) {
            break;
        }
        if config.info_sink.is_enabled()
            && flush_timer.due()
            && let Err(e) = config.info_sink.flush()
        {
            fail_fatal(&e);
            break;
        }
        if !stats_timer.due() {
            continue;
        }

        match monitor_engine.get_stats() {
            // The prefix is MANDATORY: the harness scrapes on "Engine stats:".
            Ok(engine_stats) => println!("Engine stats: {engine_stats}"),
            Err(e) => warn!("Could not retrieve engine stats: {e}"),
        }

        // TODO(reporting): backlog gauge removed. count_redo_records() =
        // `COUNT(*) FROM SYS_EVAL_QUEUE` (full table scan) and dominated DB user
        // CPU at billion-record scale (~25% of total worker_time). Emptiness/drain is
        // already detected by the fetcher's get_redo_record() coming back empty.
        // Restore backlog via a cheap source (engine redo counters or DB-side
        // metadata rowcount) — do NOT reintroduce the COUNT(*) scan.

        let now = Instant::now();
        let dt = now.duration_since(last_status_at).as_secs_f64().max(0.001);
        let redos = REDOS_PROCESSED.load(Ordering::Relaxed);
        stats::report_status(
            &status_output,
            &stats::StatusLine {
                redo_percent: 100,
                load_pref: 0,
                redo_pref: n_workers,
                replicate_pref: 0,
                adds: 0,
                adds_rate: 0.0,
                redos,
                redos_rate: (redos - prev_redos) as f64 / dt,
                replicates: 0,
                replicates_rate: 0.0,
                mq_depth: None, // no AMQP exists; field omitted (design §7)
            },
        );

        monitor_redo_in_flight(&in_flight, config.long_record_secs, n_workers);

        prev_redos = redos;
        last_status_at = now;
    }

    // --- Teardown ---------------------------------------------------------------
    RUNNING.store(false, Ordering::Relaxed);
    let workers_clean = join_workers_bounded(handles);
    // Final INFO seal: after the join (or the grace), before the engine
    // teardown in `main`; explicit because forced exits skip destructors.
    // Bounded (CLOSE_TIMEOUT); a stuck close is fatal and takes the
    // leak-on-exit path.
    let (_, stuck) = config.info_sink.close_or_fail();
    let workers_clean = workers_clean && !stuck;

    let redos = REDOS_PROCESSED.load(Ordering::Relaxed);
    let dropped = REDOS_DROPPED.load(Ordering::Relaxed);
    let errors = ERRORS.load(Ordering::Relaxed);
    info!("Completed processing {redos} redo records ({dropped} dropped, {errors} errors)");
    // Redoer parity: final throughput line, then the same "Processed total of"
    // stdout line every other mode emits (the e2e harness scrapes its prefix).
    let elapsed = crate::stats::start_time().elapsed().as_secs_f64();
    let rate = crate::stats::per_sec(redos, elapsed);
    println!("Stats: {redos} redo records processed, {rate:.1}/sec, runtime: {elapsed:.0}s");
    crate::stats::print_final_totals(0);
    if let Ok(engine_stats) = monitor_engine.get_stats() {
        println!("Engine stats: {engine_stats}");
    }

    if WORKER_FATAL.load(Ordering::Relaxed) {
        return (
            workers_clean,
            Err(anyhow::anyhow!(
                "a worker or the redo fetcher failed fatally (could not obtain an \
                 engine handle, or hit an unrecoverable engine/DB error) — see log"
            )),
        );
    }
    (workers_clean, Ok(()))
}

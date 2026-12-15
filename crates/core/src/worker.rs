//! Engine worker pool: homogeneous workers processing load AND redo items,
//! split into load-preferring / redo-preferring classes with cross-over
//! fallback (design §1.2/§2).
//!
//! # Dispatch discipline (the caught bug — do not "simplify" this)
//!
//! In mixed mode BOTH dequeues are NON-BLOCKING: a blocking `recv` on the
//! preferred channel would park the worker there and the cross-over fallback
//! would never fire (a load-preferring worker would sit on an empty `load_ch`
//! through the entire redo tail). A worker polls its preferred channel, then
//! the other, then sleeps a SHORT poll interval (1 ms) so preferred work and
//! cross-over are both picked up promptly; only after ~25 consecutive empty
//! passes (a genuine drought on BOTH channels) does it fall back to the long
//! 50 ms backoff. A bare 50 ms sleep between passes would be paid per-record
//! whenever prefetch credits are exhausted — a tens-of-% regression (design
//! §1.2). The +2 prefetch overshoot (config) masks the ack round-trip so the
//! short path is rarely taken at all.
//!
//! At the endpoints only one channel exists and there is no cross-over to
//! preserve, so the sibling drivers' exact dispatch is used verbatim:
//! blocking `recv` at redo% = 0 (consumer parity), `try_recv` + 50 ms backoff
//! at redo% = 100 (redoer parity).
//!
//! Locks are held only for the (non-blocking) `try_recv` itself, never across
//! an engine call — the redoer's proven discipline.
//!
//! # Three classes (replicate is optional)
//!
//! With a replicate work class configured there are three sources and three
//! preference classes. Every class polls ALL present sources in a fixed order
//! (see [`try_order`]): load-preferring `load, redo, replicate`; redo-preferring
//! `redo, load, replicate`; replicate-preferring `replicate, load, redo`. The
//! split ([`worker_class`]) guarantees each configured class at least one
//! preferring worker, so a flood on one source never starves another, and the
//! priority load > redo > replicate holds by majority of preferring workers
//! and by try order. With replicate absent the order degenerates to the exact
//! two-source behaviour above. The same non-blocking pass and SHORT_POLL /
//! IDLE_BACKOFF discipline applies to all three.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use crate::senzing::SzEnv;
use sz_rust_sdk::prelude::*;
use tokio::sync::{Notify, mpsc};
use tracing::{debug, error, info, warn};

use crate::handler::{HandlerHandle, HandlerResult};
use crate::info_sink::{InfoKind, InfoSinkHandle};
use crate::record::{ErrorClass, RecordInfo, classify_error, logging_id};
use crate::replicate::{ReplicateHandler, ReplicateJob, Settled};
use crate::stats::{
    ERRORS, LOAD_BUSY_NS, REDO_BUSY_NS, REDO_IN_FLIGHT, REDOS_DROPPED, REDOS_PROCESSED,
    REPLICATE_BUSY_NS, REPLICATES_FAILED, REPLICATES_PROCESSED, RUNNING, WORKER_FATAL, start_time,
};

/// Bit 62, the Senzing `SZ_WITH_INFO` flag (equals `SzFlags::WITH_INFO`). As of
/// sz-rust-sdk v4.3.1 this flag is HONORED: with it set, `add_record` /
/// `process_redo_record` call the with-info FFI entry point and return the info
/// payload; without it they return `SZ_NO_INFO` (empty string). `--info` gates
/// whether the flag is passed (and thus whether the payload is produced/PRINTED).
pub const SZ_WITH_INFO_BITS: u64 = 1 << 62;

/// Flags for `add_record`: WITH_INFO when INFO is wanted (`--info` printing
/// or an INFO sink, see `Config::with_info`).
pub fn add_record_flags(info: bool) -> Option<SzFlags> {
    if info {
        Some(SzFlags::from_bits_retain(SZ_WITH_INFO_BITS))
    } else {
        Some(SzFlags::ADD_RECORD_DEFAULT_FLAGS)
    }
}

/// Flags for `process_redo_record`: WITH_INFO when INFO is wanted (redoer
/// parity otherwise).
pub fn redo_flags(info: bool) -> Option<SzFlags> {
    if info {
        Some(SzFlags::from_bits_retain(SZ_WITH_INFO_BITS))
    } else {
        None
    }
}

/// Short poll interval between non-blocking dispatch passes (mixed mode).
const SHORT_POLL: Duration = Duration::from_millis(1);
/// Consecutive empty passes before escalating to the long idle backoff.
const SHORT_POLL_PASSES: u32 = 25;
/// Long idle backoff once BOTH channels are in a genuine drought (redoer's
/// proven value).
const IDLE_BACKOFF: Duration = Duration::from_millis(50);

/// Total shutdown grace window shared by the in-flight drain and the bounded
/// worker join (both sibling drivers' hardened value). Keeps shutdown under
/// `docker stop`'s SIGTERM grace.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// A load unit of work handed from the async consumer to a worker thread.
pub struct LoadItem {
    pub delivery_tag: u64,
    pub body: Vec<u8>,
    pub info: RecordInfo,
}

/// A redo unit of work: a monotonic id (for the in-flight map) plus the raw
/// redo record JSON from `get_redo_record()`.
pub type RedoJob = (usize, String);

/// In-flight redo records: id -> (pickup time, raw JSON). Scanned by the
/// long-record monitor (redoer parity).
pub type RedoInFlight = HashMap<usize, (Instant, String)>;

/// What the async task should do with a load delivery once a worker finishes.
#[derive(Debug)]
pub enum Action {
    /// Engine accepted the record (optionally carrying the WithInfo response).
    Ack(Option<String>),
    /// Bad data / timeout / SENZ0082 -> dead-letter (reject, no requeue),
    /// carrying the reason (engine error text) for the reject marker and the
    /// dead-letter metadata.
    RejectNoRequeue(String),
    /// A non-recoverable engine error -> trigger graceful shutdown.
    Fatal(String),
}

/// Result message sent from a worker back to the async task (load outcomes
/// only; redo outcomes are terminal in the worker — there is no broker
/// delivery to ack).
pub struct Outcome {
    pub delivery_tag: u64,
    pub info: RecordInfo,
    pub action: Action,
}

/// Static worker preference class (design §1.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    LoadPreferring,
    RedoPreferring,
    ReplicatePreferring,
}

/// Static class of worker `worker_id` given `redo_pref` redo-preferring and
/// `replicate_pref` replicate-preferring workers: ids `0..redo_pref` prefer
/// redo, the next `replicate_pref` prefer replicate, the rest prefer load. The
/// ONE split rule shared by every run path (AMQP, SQS, file) so they cannot
/// drift. Counts come from [`crate::config::redo_preferring_count`] /
/// [`crate::config::replicate_preferring_count`]; `replicate_pref` is 0
/// whenever no replicate class exists.
pub fn worker_class(worker_id: usize, redo_pref: usize, replicate_pref: usize) -> Class {
    if worker_id < redo_pref {
        Class::RedoPreferring
    } else if worker_id < redo_pref + replicate_pref {
        Class::ReplicatePreferring
    } else {
        Class::LoadPreferring
    }
}

/// A work source a worker can take from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkSource {
    Load,
    Redo,
    Replicate,
}

/// The order in which a worker of `class` polls the sources in one
/// non-blocking pass: its own first, then load, then the remaining one. Load is
/// the second choice for both non-load classes so priority load > redo >
/// replicate holds when a preferred source is empty.
pub fn try_order(class: Class) -> [WorkSource; 3] {
    use WorkSource::{Load, Redo, Replicate};
    match class {
        Class::LoadPreferring => [Load, Redo, Replicate],
        Class::RedoPreferring => [Redo, Load, Replicate],
        Class::ReplicatePreferring => [Replicate, Load, Redo],
    }
}

/// The load-side wiring a worker needs (present iff redo% < 100).
#[derive(Clone)]
pub struct LoadSide {
    pub work_rx: Arc<Mutex<mpsc::Receiver<LoadItem>>>,
    pub result_tx: mpsc::Sender<Outcome>,
    /// Delivery tags currently being processed by SOME worker (picked up from
    /// the channel). At shutdown both of design §6's cases are released for
    /// redelivery; this only decides which ones are named as
    /// `Still processing` (in-flight-in-worker) vs queued-but-unstarted.
    pub started: Arc<Mutex<HashSet<u64>>>,
    /// Wakeup optimization for the async loop on fatal errors. The DURABLE
    /// fatal signal is always the `Fatal` Outcome on `result_tx` (`Notify`
    /// stores no permit — consumer FIX-3).
    pub shutdown_notify: Arc<Notify>,
}

/// The redo-side wiring a worker needs (present iff redo% > 0).
#[derive(Clone)]
pub struct RedoSide {
    pub redo_rx: Arc<Mutex<std::sync::mpsc::Receiver<RedoJob>>>,
    pub in_flight: Arc<Mutex<RedoInFlight>>,
}

/// The replicate-side wiring a worker needs (present iff a replicate class is
/// configured).
#[derive(Clone)]
pub struct ReplicateSide {
    pub rx: Arc<Mutex<std::sync::mpsc::Receiver<ReplicateJob>>>,
    /// Finished jobs go back to the fetcher thread, which settles them with the
    /// source.
    pub settle_tx: std::sync::mpsc::Sender<Settled>,
    pub handler: Arc<dyn ReplicateHandler>,
}

/// Everything one worker thread needs (bundled to keep the spawn site tidy).
pub struct WorkerCtx {
    pub worker_id: usize,
    pub class: Class,
    pub env: Arc<SzEnv>,
    pub load: Option<LoadSide>,
    pub redo: Option<RedoSide>,
    pub replicate: Option<ReplicateSide>,
    pub add_flags: Option<SzFlags>,
    pub redo_flags: Option<SzFlags>,
    pub want_info: bool,
    /// Optional record transform applied before `add_record`.
    pub transform: crate::transform::TransformHandle,
    /// What a load worker does with a record (default: `add_record`).
    pub handler: HandlerHandle,
    /// Optional INFO sink receiving every add / redo INFO payload.
    pub info_sink: crate::info_sink::InfoSinkHandle,
    /// Redo throughput line cadence (`--redo-stats-interval`, >= 1).
    pub redo_stats_interval: u64,
}

/// Worker thread entry point: derive an engine handle, then run the dispatch
/// loop appropriate to which work sources exist.
pub fn worker_loop(ctx: WorkerCtx) {
    let engine = match ctx.env.get_engine() {
        Ok(e) => e,
        Err(e) => {
            fatal_no_engine(&ctx, &e);
            return;
        }
    };

    // The pure endpoints keep their exact dispatch; anything with a second
    // source (redo and/or replicate) is the non-blocking mixed loop.
    match (&ctx.load, &ctx.redo, &ctx.replicate) {
        (Some(_), None, None) => pure_load_loop(&ctx, engine.as_ref()),
        (None, Some(_), None) => pure_redo_loop(&ctx, engine.as_ref()),
        (None, None, None) => unreachable!("worker requires at least one work source"),
        _ => mixed_loop(&ctx, engine.as_ref()),
    }
    debug!("worker {} finished", ctx.worker_id);
}

/// A worker that cannot obtain an engine handle is a fatal misconfiguration.
/// If it just returned, the bounded work channel would fill and the async loop
/// would wedge on `send`. Signal durably (result channel) plus a wakeup
/// (Notify), and stop the redo fetcher via the atomics.
fn fatal_no_engine(ctx: &WorkerCtx, e: &SzError) {
    error!("worker {}: failed to get engine: {e}", ctx.worker_id);
    ERRORS.fetch_add(1, Ordering::Relaxed);
    WORKER_FATAL.store(true, Ordering::Relaxed);
    RUNNING.store(false, Ordering::Relaxed);
    if let Some(load) = &ctx.load {
        // `delivery_tag = 0` is a sentinel (lapin tags start at 1).
        let _ = load.result_tx.blocking_send(Outcome {
            delivery_tag: 0,
            info: RecordInfo::empty(),
            action: Action::Fatal(format!(
                "worker {} could not initialize engine: {e}",
                ctx.worker_id
            )),
        });
        load.shutdown_notify.notify_waiters();
    }
}

/// redo% = 0 endpoint: single channel, plain blocking recv — dispatch parity
/// with `sz_rabbit_consumer_rust` (lock held only for the recv).
fn pure_load_loop(ctx: &WorkerCtx, engine: &dyn SzEngine) {
    let load = ctx
        .load
        .as_ref()
        .expect("pure_load_loop requires load side");
    loop {
        let item = {
            let mut rx = load.work_rx.lock().unwrap_or_else(PoisonError::into_inner);
            rx.blocking_recv()
        };
        let Some(item) = item else {
            // Channel closed -> graceful exit.
            break;
        };
        if !process_load(ctx, engine, load, item) {
            break;
        }
    }
}

/// redo% = 100 endpoint: single channel, `try_recv` + 50 ms backoff — dispatch
/// parity with `sz_simple_redoer_rust` (its fetcher runs ahead, so the backoff
/// fires only in a genuine drought).
fn pure_redo_loop(ctx: &WorkerCtx, engine: &dyn SzEngine) {
    let redo = ctx
        .redo
        .as_ref()
        .expect("pure_redo_loop requires redo side");
    loop {
        let try_result = {
            let rx = redo.redo_rx.lock().unwrap_or_else(PoisonError::into_inner);
            rx.try_recv()
        };
        let job = match try_result {
            Ok(job) => job,
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                if RUNNING.load(Ordering::Relaxed) {
                    thread::sleep(IDLE_BACKOFF);
                    continue;
                }
                // Shutdown requested: drain any record queued between the
                // try_recv above and the RUNNING check, then exit.
                let rx = redo.redo_rx.lock().unwrap_or_else(PoisonError::into_inner);
                match rx.try_recv() {
                    Ok(job) => job,
                    Err(_) => break,
                }
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
        };
        if !process_redo(ctx, engine, redo, job) {
            break;
        }
    }
}

enum Next {
    Load(LoadItem),
    Redo(RedoJob),
    Replicate(ReplicateJob),
}

enum TryOutcome<T> {
    Item(T),
    Empty,
    Closed,
}

fn try_recv_load(load: &LoadSide) -> TryOutcome<LoadItem> {
    let mut rx = load.work_rx.lock().unwrap_or_else(PoisonError::into_inner);
    match rx.try_recv() {
        Ok(item) => TryOutcome::Item(item),
        Err(mpsc::error::TryRecvError::Empty) => TryOutcome::Empty,
        Err(mpsc::error::TryRecvError::Disconnected) => TryOutcome::Closed,
    }
}

fn try_recv_redo(redo: &RedoSide) -> TryOutcome<RedoJob> {
    let rx = redo.redo_rx.lock().unwrap_or_else(PoisonError::into_inner);
    match rx.try_recv() {
        Ok(job) => TryOutcome::Item(job),
        Err(std::sync::mpsc::TryRecvError::Empty) => TryOutcome::Empty,
        Err(std::sync::mpsc::TryRecvError::Disconnected) => TryOutcome::Closed,
    }
}

fn try_recv_replicate(rep: &ReplicateSide) -> TryOutcome<ReplicateJob> {
    let rx = rep.rx.lock().unwrap_or_else(PoisonError::into_inner);
    match rx.try_recv() {
        Ok(job) => TryOutcome::Item(job),
        Err(std::sync::mpsc::TryRecvError::Empty) => TryOutcome::Empty,
        Err(std::sync::mpsc::TryRecvError::Disconnected) => TryOutcome::Closed,
    }
}

/// One worker's view of the sources it can take from, with per-source
/// "still open" state: a closed-and-drained source is never polled again.
struct Sources<'a> {
    load: Option<&'a LoadSide>,
    redo: Option<&'a RedoSide>,
    replicate: Option<&'a ReplicateSide>,
    load_open: bool,
    redo_open: bool,
    replicate_open: bool,
}

/// The result of one non-blocking pass over the sources.
enum Poll {
    Item(Next),
    /// Nothing available now; at least one source is still open.
    Idle,
    /// Every source is closed and drained -> graceful exit.
    Drained,
}

impl<'a> Sources<'a> {
    fn new(
        load: Option<&'a LoadSide>,
        redo: Option<&'a RedoSide>,
        replicate: Option<&'a ReplicateSide>,
    ) -> Self {
        Self {
            load,
            redo,
            replicate,
            load_open: load.is_some(),
            redo_open: redo.is_some(),
            replicate_open: replicate.is_some(),
        }
    }

    /// One non-blocking pass in `class`'s [`try_order`].
    fn poll(&mut self, class: Class) -> Poll {
        for source in try_order(class) {
            let outcome = match source {
                WorkSource::Load => match self.load.filter(|_| self.load_open) {
                    Some(load) => try_recv_load(load).map(Next::Load),
                    None => continue,
                },
                WorkSource::Redo => match self.redo.filter(|_| self.redo_open) {
                    Some(redo) => try_recv_redo(redo).map(Next::Redo),
                    None => continue,
                },
                WorkSource::Replicate => match self.replicate.filter(|_| self.replicate_open) {
                    Some(rep) => try_recv_replicate(rep).map(Next::Replicate),
                    None => continue,
                },
            };
            match outcome {
                TryOutcome::Item(next) => return Poll::Item(next),
                TryOutcome::Empty => {}
                TryOutcome::Closed => match source {
                    WorkSource::Load => self.load_open = false,
                    WorkSource::Redo => self.redo_open = false,
                    WorkSource::Replicate => self.replicate_open = false,
                },
            }
        }
        if self.load_open || self.redo_open || self.replicate_open {
            Poll::Idle
        } else {
            Poll::Drained
        }
    }
}

impl<T> TryOutcome<T> {
    fn map<U>(self, f: impl FnOnce(T) -> U) -> TryOutcome<U> {
        match self {
            Self::Item(t) => TryOutcome::Item(f(t)),
            Self::Empty => TryOutcome::Empty,
            Self::Closed => TryOutcome::Closed,
        }
    }
}

/// Mixed mode (more than one source): non-blocking preferred-source dispatch
/// with cross-over fallback (see module docs). A worker exits when ALL sources
/// are closed and drained.
fn mixed_loop(ctx: &WorkerCtx, engine: &dyn SzEngine) {
    let mut sources = Sources::new(ctx.load.as_ref(), ctx.redo.as_ref(), ctx.replicate.as_ref());

    'outer: loop {
        let mut idle_passes: u32 = 0;
        let next = loop {
            match sources.poll(ctx.class) {
                Poll::Item(next) => break next,
                // Every source closed and drained -> graceful exit.
                Poll::Drained => break 'outer,
                Poll::Idle => {}
            }
            idle_passes += 1;
            thread::sleep(if idle_passes <= SHORT_POLL_PASSES {
                SHORT_POLL
            } else {
                IDLE_BACKOFF
            });
        };
        let keep_going = match next {
            Next::Load(item) => process_load(
                ctx,
                engine,
                ctx.load.as_ref().expect("a load item implies a load side"),
                item,
            ),
            Next::Redo(job) => process_redo(
                ctx,
                engine,
                ctx.redo.as_ref().expect("a redo job implies a redo side"),
                job,
            ),
            Next::Replicate(job) => {
                let rep = ctx
                    .replicate
                    .as_ref()
                    .expect("a replicate job implies a replicate side");
                process_replicate(ctx, engine, rep, job);
                true
            }
        };
        if !keep_going {
            break;
        }
    }
}

/// Processes one load item (`add_record`) and reports the outcome to the async
/// side. Returns `false` when the worker should exit (async side gone).
fn process_load(ctx: &WorkerCtx, engine: &dyn SzEngine, load: &LoadSide, item: LoadItem) -> bool {
    let LoadItem {
        delivery_tag,
        body,
        info,
    } = item;

    // Live-config-reload check (throttled process-globally; see config_reload).
    crate::config_reload::poll(&ctx.env);

    {
        let mut started = load.started.lock().unwrap_or_else(PoisonError::into_inner);
        started.insert(delivery_tag);
    }

    let t0 = Instant::now();
    let action = match std::str::from_utf8(&body) {
        Err(_) => {
            // Non-UTF-8 body is bad input -> dead-letter.
            warn!("worker {}: non-UTF-8 message body", ctx.worker_id);
            Action::RejectNoRequeue("non-UTF-8 message body".to_string())
        }
        Ok(body_str) => match apply_transform(ctx, body_str, &info) {
            Err(reason) => Action::RejectNoRequeue(reason),
            Ok((body_str, eff)) => add_record_action(ctx, engine, &body_str, &eff),
        },
    };
    LOAD_BUSY_NS.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);

    {
        let mut started = load.started.lock().unwrap_or_else(PoisonError::into_inner);
        started.remove(&delivery_tag);
    }

    if matches!(action, Action::Fatal(_)) {
        // Stop the redo fetcher and mark the process fatal; the DURABLE fatal
        // signal for the async side is the Outcome below (consumer FIX-3).
        ERRORS.fetch_add(1, Ordering::Relaxed);
        WORKER_FATAL.store(true, Ordering::Relaxed);
        RUNNING.store(false, Ordering::Relaxed);
    }

    load.result_tx
        .blocking_send(Outcome {
            delivery_tag,
            info,
            action,
        })
        .is_ok()
}

/// Applies the optional record transform. Returns the (possibly rewritten)
/// body plus the DATA_SOURCE/RECORD_ID to load it under (re-parsed when the
/// plugin replaced the record, since it may change either), or the reject
/// reason when the record must be dead-lettered (also logged here).
fn apply_transform<'a>(
    ctx: &WorkerCtx,
    body: &'a str,
    info: &RecordInfo,
) -> Result<(std::borrow::Cow<'a, str>, RecordInfo), String> {
    let Some(t) = &ctx.transform.0 else {
        return Ok((std::borrow::Cow::Borrowed(body), info.clone()));
    };
    let reason = match t.transform(body) {
        Ok(std::borrow::Cow::Borrowed(b)) => {
            return Ok((std::borrow::Cow::Borrowed(b), info.clone()));
        }
        Ok(std::borrow::Cow::Owned(o)) => match crate::record::parse_record(o.as_bytes()) {
            Ok(eff) => return Ok((std::borrow::Cow::Owned(o), eff)),
            Err(e) => format!("transformed record is invalid: {e}"),
        },
        Err(e) => format!("record transform failed: {e}"),
    };
    warn!(
        "REJECTING [worker {}]: {} : {} -> {reason}",
        ctx.worker_id, info.data_source, info.record_id
    );
    Err(reason)
}

/// The record handler (default `add_record`) with the stale-config retry,
/// mapped to a delivery [`Action`].
fn add_record_action(
    ctx: &WorkerCtx,
    engine: &dyn SzEngine,
    body_str: &str,
    info: &RecordInfo,
) -> Action {
    let handler = &ctx.handler.0;
    let mut result = handler.handle(engine, body_str, info, ctx.add_flags);
    if result.is_err() && crate::config_reload::reinit_if_stale(&ctx.env) {
        // The registered default config drifted; the engine has been
        // reinitialized (handles stay valid) — retry the record once.
        result = handler.handle(engine, body_str, info, ctx.add_flags);
    }
    finish_add(ctx.worker_id, &ctx.info_sink, ctx.want_info, info, result)
}

/// Maps a handler result to the delivery [`Action`]. The INFO sink is written
/// BEFORE the ack is produced (C3): the `Ack` below is only reachable after
/// `info_sink.write` returned `Ok`, so a sink failure can never be
/// acknowledged.
fn finish_add(
    worker_id: usize,
    info_sink: &InfoSinkHandle,
    want_info: bool,
    info: &RecordInfo,
    result: Result<HandlerResult, SzError>,
) -> Action {
    match result {
        Ok(HandlerResult { info: resp, kind }) => match info_sink.write(kind, &resp) {
            // The record IS in the repository, but its INFO is not persisted:
            // never report it as loaded (no ack / no watermark advance), so a
            // redelivery or resume re-adds it and re-emits the INFO.
            Err(e) => {
                error!(
                    "worker {worker_id}: {e} [{} : {}]",
                    info.data_source, info.record_id
                );
                Action::Fatal(e)
            }
            Ok(()) => Action::Ack(if want_info { Some(resp) } else { None }),
        },
        Err(e) => match classify_error(&e) {
            ErrorClass::BadInputOrTimeout => {
                // The backend logs WHERE the record went (DLQ / reject
                // file); this is the only place the engine error text
                // is known, so log WHY here.
                warn!(
                    "REJECTING due to bad data or timeout [worker {worker_id}]: {} : {} -> {e}",
                    info.data_source, info.record_id
                );
                Action::RejectNoRequeue(e.to_string())
            }
            ErrorClass::Fatal => Action::Fatal(e.to_string()),
        },
    }
}

/// Processes one replicate job: the handler decides what to do with it, the
/// outcome is counted, and the job is settled back to the source (which owns
/// the requeue decision). A handler error is a FAILED job, not a fatal run.
fn process_replicate(
    ctx: &WorkerCtx,
    engine: &dyn SzEngine,
    rep: &ReplicateSide,
    job: ReplicateJob,
) {
    // Live-config-reload check (throttled process-globally; see config_reload).
    crate::config_reload::poll(&ctx.env);

    let t0 = Instant::now();
    let result = rep.handler.replicate(engine, &job);
    REPLICATE_BUSY_NS.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
    let ok = match result {
        Ok(()) => {
            REPLICATES_PROCESSED.fetch_add(1, Ordering::Relaxed);
            true
        }
        Err(e) => {
            warn!(
                "REPLICATE FAILED [worker {}]: job {} -> {e}",
                ctx.worker_id, job.id
            );
            REPLICATES_FAILED.fetch_add(1, Ordering::Relaxed);
            false
        }
    };
    // The fetcher may already be gone (shutdown): nothing to settle to.
    let _ = rep.settle_tx.send((job, ok));
}

/// Processes one redo record. Redo outcomes are terminal here (no broker
/// delivery to ack): success/drop are counted; any non-BadInput error is FATAL
/// (redoer FIX-1 — a DB drop mid-run must not be silently absorbed). Returns
/// `false` when the worker should exit.
fn process_redo(ctx: &WorkerCtx, engine: &dyn SzEngine, redo: &RedoSide, job: RedoJob) -> bool {
    let (id, record) = job;

    // Live-config-reload check (throttled process-globally; see config_reload).
    crate::config_reload::poll(&ctx.env);

    REDO_IN_FLIGHT.fetch_add(1, Ordering::Relaxed);
    if let Ok(mut map) = redo.in_flight.lock() {
        map.insert(id, (Instant::now(), record.clone()));
    }

    let t0 = Instant::now();
    let mut keep_going = true;
    let mut redo_result = engine.process_redo_record(&record, ctx.redo_flags);
    if redo_result.is_err() && crate::config_reload::reinit_if_stale(&ctx.env) {
        // Registered default config drifted; engine reinitialized — retry once.
        redo_result = engine.process_redo_record(&record, ctx.redo_flags);
    }
    match redo_result {
        Ok(result) => match ctx.info_sink.write(InfoKind::Redo, &result) {
            // The redo IS applied, but its INFO is lost: never count or print
            // it as processed (the run is fatal).
            Err(e) => {
                error!(
                    "FATAL [worker {}]: {e} [{}]",
                    ctx.worker_id,
                    logging_id(&record)
                );
                redo_fatal(ctx, e);
                keep_going = false;
            }
            Ok(()) => redo_processed(ctx, &result),
        },
        Err(e) => match classify_error(&e) {
            ErrorClass::BadInputOrTimeout => {
                // Bad data, SENZ0082, or a SENZ0010 retry timeout. Redo records
                // are engine-internal; there is no queue to reject to, so log
                // loudly — WITH the engine error, so the cause is recoverable
                // from the log — and drop (redoer parity).
                warn!(
                    "REDO FAILED due to bad data or timeout [worker {}]: {} -> {e}",
                    ctx.worker_id,
                    logging_id(&record)
                );
                REDOS_DROPPED.fetch_add(1, Ordering::Relaxed);
            }
            ErrorClass::Fatal => {
                error!(
                    "FATAL error processing redo record [worker {}]: {e} [{}]",
                    ctx.worker_id,
                    logging_id(&record)
                );
                redo_fatal(ctx, e.to_string());
                keep_going = false;
            }
        },
    }
    REDO_BUSY_NS.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);

    if let Ok(mut map) = redo.in_flight.lock() {
        map.remove(&id);
    }
    REDO_IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
    keep_going
}

/// Counts (and with `--info` prints) one successfully processed redo
/// record, with the periodic throughput line.
fn redo_processed(ctx: &WorkerCtx, result: &str) {
    let count = REDOS_PROCESSED.fetch_add(1, Ordering::Relaxed) + 1;
    if ctx.want_info && !result.is_empty() {
        println!("{result}");
    }
    if (count as u64).is_multiple_of(ctx.redo_stats_interval) {
        let rate = crate::stats::per_sec(count, start_time().elapsed().as_secs_f64());
        info!("Stats: {count} redo records processed, {rate:.1}/sec");
    }
}

/// A fatal error on the redo path: mark the process fatal, stop the run, and
/// (mixed mode) hand the async side its DURABLE fatal signal.
fn redo_fatal(ctx: &WorkerCtx, msg: String) {
    ERRORS.fetch_add(1, Ordering::Relaxed);
    WORKER_FATAL.store(true, Ordering::Relaxed);
    RUNNING.store(false, Ordering::Relaxed);
    if let Some(load) = &ctx.load {
        let _ = load.result_tx.blocking_send(Outcome {
            delivery_tag: 0,
            info: RecordInfo::empty(),
            action: Action::Fatal(msg),
        });
        load.shutdown_notify.notify_waiters();
    }
}

/// Scans the redo in-flight map for long runners (redoer parity), warning
/// per-class when every redo-capable worker is stuck.
pub fn monitor_redo_in_flight(
    in_flight: &Arc<Mutex<RedoInFlight>>,
    long_record_secs: u64,
    redo_capable_workers: usize,
) {
    let long_threshold = Duration::from_secs(long_record_secs);
    let stuck_threshold = Duration::from_secs(long_record_secs.saturating_mul(2));
    let mut num_stuck = 0usize;
    if let Ok(map) = in_flight.lock() {
        for (started, record) in map.values() {
            let duration = started.elapsed();
            if duration > long_threshold {
                info!(
                    "Long redo record ({:.1} min): {}",
                    duration.as_secs_f64() / 60.0,
                    logging_id(record)
                );
            }
            if duration > stuck_threshold {
                num_stuck += 1;
            }
        }
    }
    if redo_capable_workers > 0 && num_stuck >= redo_capable_workers {
        warn!("All {redo_capable_workers} redo-preferring threads are stuck on long redo records");
    }
}

/// Join all worker handles within [`SHUTDOWN_GRACE`] (redoer FIX-3, verbatim).
///
/// Returns `true` iff ALL workers finished within the window. A `false` return
/// means at least one worker is still inside an uninterruptible engine call;
/// the caller must NOT tear down the native environment in that case
/// (leak-on-exit over use-after-free).
pub fn join_workers_bounded(handles: Vec<thread::JoinHandle<()>>) -> bool {
    let deadline = Instant::now() + SHUTDOWN_GRACE;
    let mut pending = handles;

    loop {
        let mut still_running = Vec::new();
        for handle in pending {
            if handle.is_finished() {
                if handle.join().is_err() {
                    error!("A worker thread panicked");
                    ERRORS.fetch_add(1, Ordering::Relaxed);
                }
            } else {
                still_running.push(handle);
            }
        }
        pending = still_running;

        if pending.is_empty() {
            return true;
        }
        if Instant::now() >= deadline {
            warn!(
                "{} worker(s) still running after {:?} grace; detaching and \
                 skipping native teardown to avoid use-after-free",
                pending.len(),
                SHUTDOWN_GRACE
            );
            drop(pending);
            return false;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_flags_set_bit62_when_info_set() {
        assert_eq!(
            add_record_flags(true),
            Some(SzFlags::from_bits_retain(SZ_WITH_INFO_BITS))
        );
        assert_eq!(
            add_record_flags(false),
            Some(SzFlags::ADD_RECORD_DEFAULT_FLAGS)
        );
    }

    #[test]
    fn redo_flags_match_redoer() {
        assert_eq!(
            redo_flags(true),
            Some(SzFlags::from_bits_retain(SZ_WITH_INFO_BITS))
        );
        assert_eq!(redo_flags(false), None);
    }

    #[test]
    fn worker_class_splits_first_b_ids_to_redo() {
        let classes: Vec<Class> = (0..5).map(|id| worker_class(id, 2, 0)).collect();
        assert_eq!(
            classes,
            vec![
                Class::RedoPreferring,
                Class::RedoPreferring,
                Class::LoadPreferring,
                Class::LoadPreferring,
                Class::LoadPreferring,
            ]
        );
        assert_eq!(worker_class(0, 0, 0), Class::LoadPreferring);
    }

    #[test]
    fn with_info_bit_is_bit_62() {
        assert_eq!(SZ_WITH_INFO_BITS, 1u64 << 62);
    }

    // --- three-class split ----------------------------------------------------

    #[test]
    fn worker_class_splits_redo_then_replicate_then_load() {
        let classes: Vec<Class> = (0..10).map(|id| worker_class(id, 2, 1)).collect();
        assert_eq!(
            classes,
            [
                vec![Class::RedoPreferring; 2],
                vec![Class::ReplicatePreferring],
                vec![Class::LoadPreferring; 7],
            ]
            .concat()
        );
        // No redo: replicate takes the first ids.
        assert_eq!(worker_class(0, 0, 2), Class::ReplicatePreferring);
        assert_eq!(worker_class(2, 0, 2), Class::LoadPreferring);
    }

    /// The building-block shape (10 workers: 20% redo, 10% replicate) through
    /// the shared count functions: every class has preferring workers and load
    /// keeps the majority.
    #[test]
    fn ten_workers_split_two_redo_one_replicate_seven_load() {
        let redo = crate::config::redo_preferring_count(10, 20);
        let rep = crate::config::replicate_preferring_count(10, 10);
        assert_eq!((redo, rep), (2, 1));
        let count = |c| {
            (0..10)
                .filter(|&id| worker_class(id, redo, rep) == c)
                .count()
        };
        assert_eq!(count(Class::RedoPreferring), 2);
        assert_eq!(count(Class::ReplicatePreferring), 1);
        assert_eq!(count(Class::LoadPreferring), 7);
    }

    #[test]
    fn try_orders_are_load_redo_replicate_priority_after_the_preferred_source() {
        use WorkSource::{Load, Redo, Replicate};
        assert_eq!(try_order(Class::LoadPreferring), [Load, Redo, Replicate]);
        assert_eq!(try_order(Class::RedoPreferring), [Redo, Load, Replicate]);
        assert_eq!(
            try_order(Class::ReplicatePreferring),
            [Replicate, Load, Redo]
        );
    }

    // --- dispatch over real channels ------------------------------------------

    struct NoopReplicate;
    impl ReplicateHandler for NoopReplicate {
        fn replicate(&self, _: &dyn SzEngine, _: &ReplicateJob) -> Result<(), String> {
            Ok(())
        }
    }

    /// The three sides over real channels, pre-loaded with `loads`, `redos`
    /// and `reps` items. The senders are returned so a test controls closing.
    struct Rig {
        load: LoadSide,
        redo: RedoSide,
        rep: ReplicateSide,
        load_tx: mpsc::Sender<LoadItem>,
        redo_tx: std::sync::mpsc::SyncSender<RedoJob>,
        rep_tx: std::sync::mpsc::SyncSender<ReplicateJob>,
    }

    fn rig(loads: usize, redos: usize, reps: usize) -> Rig {
        let (load_tx, work_rx) = mpsc::channel::<LoadItem>(loads.max(1));
        let (result_tx, _result_rx) = mpsc::channel::<Outcome>(1);
        for tag in 0..loads {
            load_tx
                .try_send(LoadItem {
                    delivery_tag: tag as u64,
                    body: Vec::new(),
                    info: RecordInfo::empty(),
                })
                .expect("load channel has room");
        }
        let (redo_tx, redo_rx) = std::sync::mpsc::sync_channel::<RedoJob>(redos.max(1));
        for id in 0..redos {
            redo_tx.send((id, String::new())).unwrap();
        }
        let (rep_tx, rep_rx) = std::sync::mpsc::sync_channel::<ReplicateJob>(reps.max(1));
        for id in 0..reps {
            rep_tx
                .send(ReplicateJob {
                    id: id.to_string(),
                    payload: String::new(),
                })
                .unwrap();
        }
        let (settle_tx, _settle_rx) = std::sync::mpsc::channel::<Settled>();
        Rig {
            load: LoadSide {
                work_rx: Arc::new(Mutex::new(work_rx)),
                result_tx,
                started: Arc::default(),
                shutdown_notify: Arc::new(Notify::new()),
            },
            redo: RedoSide {
                redo_rx: Arc::new(Mutex::new(redo_rx)),
                in_flight: Arc::default(),
            },
            rep: ReplicateSide {
                rx: Arc::new(Mutex::new(rep_rx)),
                settle_tx,
                handler: Arc::new(NoopReplicate),
            },
            load_tx,
            redo_tx,
            rep_tx,
        }
    }

    fn which(p: Poll) -> Option<WorkSource> {
        match p {
            Poll::Item(Next::Load(_)) => Some(WorkSource::Load),
            Poll::Item(Next::Redo(_)) => Some(WorkSource::Redo),
            Poll::Item(Next::Replicate(_)) => Some(WorkSource::Replicate),
            Poll::Idle | Poll::Drained => None,
        }
    }

    /// With every source non-empty, the first pick of each class is its own.
    #[test]
    fn each_class_takes_its_preferred_source_first() {
        use WorkSource::{Load, Redo, Replicate};
        for (class, first) in [
            (Class::LoadPreferring, Load),
            (Class::RedoPreferring, Redo),
            (Class::ReplicatePreferring, Replicate),
        ] {
            let r = rig(3, 3, 3);
            let mut s = Sources::new(Some(&r.load), Some(&r.redo), Some(&r.rep));
            assert_eq!(which(s.poll(class)), Some(first), "{class:?}");
        }
    }

    /// A class whose preferred source is empty falls over in try order.
    #[test]
    fn an_empty_preferred_source_falls_over_in_try_order() {
        use WorkSource::{Load, Redo, Replicate};
        // replicate-pref, replicate empty: load first, then redo.
        let r = rig(1, 1, 0);
        let mut s = Sources::new(Some(&r.load), Some(&r.redo), Some(&r.rep));
        let picks: Vec<_> = (0..3)
            .map(|_| which(s.poll(Class::ReplicatePreferring)))
            .collect();
        assert_eq!(picks, [Some(Load), Some(Redo), None]);
        // load-pref, load and redo empty: replicate is the last resort.
        let r = rig(0, 0, 1);
        let mut s = Sources::new(Some(&r.load), Some(&r.redo), Some(&r.rep));
        assert_eq!(which(s.poll(Class::LoadPreferring)), Some(Replicate));
    }

    /// No starvation: while load is flooded (far more queued than the workers
    /// can take) one worker of each class still gets its own work done, and the
    /// load worker is the only one that takes load.
    #[test]
    fn a_flood_on_load_still_services_redo_and_replicate() {
        const ROUNDS: usize = 60;
        let r = rig(ROUNDS * 3, ROUNDS, ROUNDS);
        let mut workers: Vec<(Class, Sources, [usize; 3])> = [
            Class::LoadPreferring,
            Class::RedoPreferring,
            Class::ReplicatePreferring,
        ]
        .into_iter()
        .map(|c| {
            (
                c,
                Sources::new(Some(&r.load), Some(&r.redo), Some(&r.rep)),
                [0; 3],
            )
        })
        .collect();
        for _ in 0..ROUNDS {
            for (class, sources, got) in &mut workers {
                let src = which(sources.poll(*class)).expect("work is available");
                got[src as usize] += 1;
            }
        }
        // Order of `got`: Load, Redo, Replicate (enum discriminants).
        assert_eq!(workers[0].2, [ROUNDS, 0, 0], "load-pref takes only load");
        assert_eq!(workers[1].2, [0, ROUNDS, 0], "redo-pref drains redo");
        assert_eq!(
            workers[2].2,
            [0, 0, ROUNDS],
            "replicate-pref drains replicate"
        );
    }

    /// Priority load > redo > replicate when NO worker prefers the lower class:
    /// replicate is only served once load and redo are empty.
    #[test]
    fn without_a_preferring_worker_replicate_waits_for_load_and_redo() {
        use WorkSource::{Load, Redo, Replicate};
        let r = rig(2, 2, 2);
        let mut s = Sources::new(Some(&r.load), Some(&r.redo), Some(&r.rep));
        let picks: Vec<_> = (0..6)
            .map(|_| which(s.poll(Class::LoadPreferring)).unwrap())
            .collect();
        assert_eq!(picks, [Load, Load, Redo, Redo, Replicate, Replicate]);
    }

    /// Absent replicate = the historical two-source behaviour: only its own
    /// two sources are polled, in the historical order.
    #[test]
    fn without_a_replicate_side_the_order_is_the_two_source_order() {
        use WorkSource::{Load, Redo};
        let r = rig(2, 2, 0);
        let mut load_pref = Sources::new(Some(&r.load), Some(&r.redo), None);
        let mut redo_pref = Sources::new(Some(&r.load), Some(&r.redo), None);
        assert_eq!(which(load_pref.poll(Class::LoadPreferring)), Some(Load));
        assert_eq!(which(redo_pref.poll(Class::RedoPreferring)), Some(Redo));
    }

    /// A worker exits only when EVERY present source is closed and drained.
    #[test]
    fn a_worker_drains_every_source_before_exiting() {
        let Rig {
            load,
            redo,
            rep,
            load_tx,
            redo_tx,
            rep_tx,
        } = rig(0, 1, 1);
        let mut s = Sources::new(Some(&load), Some(&redo), Some(&rep));
        drop((load_tx, redo_tx));
        // Load and redo are closed, but redo still holds a job and replicate
        // is open: neither Drained nor an early exit.
        assert_eq!(which(s.poll(Class::LoadPreferring)), Some(WorkSource::Redo));
        assert!(matches!(
            s.poll(Class::LoadPreferring),
            Poll::Item(Next::Replicate(_))
        ));
        assert!(
            matches!(s.poll(Class::LoadPreferring), Poll::Idle),
            "replicate is still open"
        );
        drop(rep_tx);
        assert!(matches!(s.poll(Class::LoadPreferring), Poll::Drained));
    }

    // --- C3: the INFO sink is written before the ack --------------------------

    /// A real in-process sink recording what it was given.
    #[derive(Default)]
    struct RecordingSink {
        writes: Mutex<Vec<(InfoKind, String)>>,
        fail: bool,
    }

    impl crate::info_sink::InfoSink for RecordingSink {
        fn write(&self, kind: InfoKind, info: &str) -> Result<(), String> {
            if self.fail {
                return Err("disk full".into());
            }
            self.writes.lock().unwrap().push((kind, info.to_string()));
            Ok(())
        }
        fn flush(&self) -> Result<(), String> {
            Ok(())
        }
        fn close(&self) -> Result<(), String> {
            Ok(())
        }
    }

    fn sink(fail: bool) -> (Arc<RecordingSink>, InfoSinkHandle) {
        let s = Arc::new(RecordingSink {
            fail,
            ..Default::default()
        });
        (s.clone(), InfoSinkHandle::from_sink("test-sink", s))
    }

    fn rec() -> RecordInfo {
        RecordInfo {
            data_source: "TEST".into(),
            record_id: "1".into(),
        }
    }

    #[test]
    fn the_info_sink_write_precedes_the_ack() {
        let (recorder, handle) = sink(false);
        let action = finish_add(
            0,
            &handle,
            true,
            &rec(),
            Ok(HandlerResult {
                info: r#"{"AFFECTED_ENTITIES":[]}"#.into(),
                kind: InfoKind::Add,
            }),
        );
        // The Ack exists only because the write already happened.
        assert_eq!(
            *recorder.writes.lock().unwrap(),
            [(InfoKind::Add, r#"{"AFFECTED_ENTITIES":[]}"#.to_string())]
        );
        match action {
            Action::Ack(Some(info)) => assert_eq!(info, r#"{"AFFECTED_ENTITIES":[]}"#),
            other => panic!("expected Ack(Some), got {other:?}"),
        }
    }

    #[test]
    fn a_sink_failure_is_never_acknowledged() {
        let (recorder, handle) = sink(true);
        let action = finish_add(
            0,
            &handle,
            true,
            &rec(),
            Ok(HandlerResult {
                info: "{}".into(),
                kind: InfoKind::Add,
            }),
        );
        match action {
            Action::Fatal(e) => assert!(e.contains("INFO sink write failed"), "{e}"),
            other => panic!("a sink failure must be Fatal, never an Ack: {other:?}"),
        }
        assert!(recorder.writes.lock().unwrap().is_empty());
    }

    /// A handler returning the Delete kind routes its INFO to the sink as Delete.
    #[test]
    fn a_handler_result_kind_selects_the_sink_kind() {
        let (recorder, handle) = sink(false);
        let action = finish_add(
            0,
            &handle,
            false,
            &rec(),
            Ok(HandlerResult {
                info: r#"{"DELETED":1}"#.into(),
                kind: InfoKind::Delete,
            }),
        );
        assert!(matches!(action, Action::Ack(None)), "{action:?}");
        assert_eq!(
            *recorder.writes.lock().unwrap(),
            [(InfoKind::Delete, r#"{"DELETED":1}"#.to_string())]
        );
    }

    /// Engine errors keep their classification and never reach the sink.
    #[test]
    fn handler_errors_map_to_reject_or_fatal_without_touching_the_sink() {
        let (recorder, handle) = sink(false);
        let rejected = finish_add(0, &handle, true, &rec(), Err(SzError::bad_input("bad")));
        assert!(
            matches!(rejected, Action::RejectNoRequeue(_)),
            "{rejected:?}"
        );
        let fatal = finish_add(
            0,
            &handle,
            true,
            &rec(),
            Err(SzError::database_connection_lost("gone")),
        );
        assert!(matches!(fatal, Action::Fatal(_)), "{fatal:?}");
        assert!(recorder.writes.lock().unwrap().is_empty());
    }
}

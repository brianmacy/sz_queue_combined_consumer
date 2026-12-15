//! The replicate work class (C2): a third kind of work next to load and redo.
//!
//! A binary that links the core installs a [`ReplicateHandle`] (a
//! [`ReplicateSource`] factory plus a [`ReplicateHandler`]) and a
//! `replicate_percent` on [`crate::config::Config`]. The core then runs ONE
//! `sz-replicate-fetcher` thread that pulls jobs from the source into a small
//! bounded channel (`replicate_pref + 2`, the redo fetcher's shape: the
//! bounded channel is the gating valve, jobs are not hoarded in process memory)
//! and the replicate-preferring workers hand each job to the handler together
//! with their own engine handle. The core never looks inside a job.
//!
//! With no handle configured nothing here runs: no thread, no channel.
//!
//! # Settling
//!
//! The source owns what a failure means. After the handler returns, the worker
//! sends `(job, ok)` back to the fetcher thread over an unbounded settle channel
//! (bounded in practice by the jobs in flight) and the fetcher calls
//! [`ReplicateSource::settle`]. Jobs the fetcher pulled but could not hand to a
//! worker before shutdown are settled `ok = false` too, so the source can
//! requeue them. The fetcher keeps settling after it stops fetching until every
//! worker has finished (bounded by [`SETTLE_GRACE`]).

use std::fmt;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::time::{Duration, Instant};

use sz_rust_sdk::prelude::*;
use tracing::{debug, warn};

use crate::stats::RUNNING;

/// One unit of replicate work. Opaque to the core: `id` identifies the job to
/// the source (for example an entity id) and `payload` is whatever the source
/// and handler agree on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicateJob {
    pub id: String,
    pub payload: String,
}

/// Where replicate jobs come from. Created by the [`ReplicateHandle`] factory
/// and driven by the single fetcher thread only.
pub trait ReplicateSource: Send {
    /// Returns up to `max` jobs; an empty batch means "nothing now" (the fetcher
    /// sleeps `Config::replicate_sleep`). An `Err` is treated as transient: it
    /// is logged and retried until `Config::replicate_retry_window` has elapsed
    /// without a success, then the run is fatal.
    fn next_batch(&mut self, max: usize) -> Result<Vec<ReplicateJob>, String>;

    /// The outcome of a job the source handed out: `ok` is `true` when the
    /// handler succeeded, `false` when it failed or the job was never handed to
    /// a worker (shutdown). The source decides whether to requeue. Default:
    /// ignore.
    fn settle(&mut self, _job: ReplicateJob, _ok: bool) {}
}

/// What a replicate-preferring (or cross-over) worker does with one job.
pub trait ReplicateHandler: Send + Sync {
    /// Handles one job with the worker's own engine handle. An `Err` counts as
    /// a failed job (logged, `REPLICATES_FAILED`, settled `ok = false`); it is
    /// not fatal to the run.
    fn replicate(&self, engine: &dyn SzEngine, job: &ReplicateJob) -> Result<(), String>;
}

/// Builds the source on the fetcher thread (so a source that is not cheap to
/// create, or not `Sync`, never crosses threads). An `Err` is fatal at startup.
pub type ReplicateSourceFactory =
    Arc<dyn Fn() -> Result<Box<dyn ReplicateSource>, String> + Send + Sync>;

/// The replicate class as stored in `Config`.
#[derive(Clone)]
pub struct ReplicateHandle {
    pub source: ReplicateSourceFactory,
    pub handler: Arc<dyn ReplicateHandler>,
}

impl fmt::Debug for ReplicateHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReplicateHandle(..)")
    }
}

/// A finished job returning to the fetcher thread.
pub type Settled = (ReplicateJob, bool);

/// How long the fetcher keeps settling after it stopped fetching, waiting for
/// the workers to finish. Equals the process shutdown grace.
pub const SETTLE_GRACE: Duration = crate::worker::SHUTDOWN_GRACE;

/// Longest single nap while idle or retrying, so settles are delivered and
/// shutdown is noticed promptly whatever `replicate_sleep` is.
const NAP: Duration = Duration::from_millis(50);

/// Fetcher timing, from `Config`.
#[derive(Debug, Clone, Copy)]
pub struct FetcherPolicy {
    /// Most jobs requested per `next_batch` (the channel capacity).
    pub max_batch: usize,
    /// Pause when the source has nothing (and between retries of an error).
    pub sleep: Duration,
    /// How long consecutive `next_batch` errors are tolerated.
    pub retry_window: Duration,
    /// How long the fetcher keeps settling after it stopped fetching, waiting
    /// for the workers to finish (production: [`SETTLE_GRACE`]).
    pub settle_grace: Duration,
}

fn drain_settles(source: &mut dyn ReplicateSource, settle_rx: &Receiver<Settled>) {
    while let Ok((job, ok)) = settle_rx.try_recv() {
        source.settle(job, ok);
    }
}

/// Waits up to `dur`, delivering settles and waking early when `running`
/// turns false.
fn idle(
    dur: Duration,
    source: &mut dyn ReplicateSource,
    settle_rx: &Receiver<Settled>,
    running: &impl Fn() -> bool,
) {
    let deadline = Instant::now() + dur;
    loop {
        drain_settles(source, settle_rx);
        let now = Instant::now();
        if now >= deadline || !running() {
            return;
        }
        std::thread::sleep(NAP.min(deadline - now));
    }
}

/// Runs the fetcher until `running()` turns false, the channel disconnects, or
/// `next_batch` has failed for the whole retry window (then `on_fatal` is
/// called with the reason). Dropping `tx` on exit closes the replicate channel,
/// which is how the workers learn no more is coming.
///
/// `send` hands one job to the workers (the production `send` re-checks
/// `RUNNING` while the channel is full) and returns the job on failure.
pub fn fetcher_loop_with(
    mut source: Box<dyn ReplicateSource>,
    tx: SyncSender<ReplicateJob>,
    settle_rx: &Receiver<Settled>,
    policy: FetcherPolicy,
    running: impl Fn() -> bool,
    send: impl Fn(&SyncSender<ReplicateJob>, ReplicateJob) -> Result<(), ReplicateJob>,
    on_fatal: impl Fn(String),
) {
    let mut failing_since: Option<Instant> = None;
    'fetch: while running() {
        drain_settles(source.as_mut(), settle_rx);
        match source.next_batch(policy.max_batch) {
            Ok(batch) => {
                failing_since = None;
                if batch.is_empty() {
                    idle(policy.sleep, source.as_mut(), settle_rx, &running);
                    continue;
                }
                let mut batch = batch.into_iter();
                while let Some(job) = batch.next() {
                    if let Err(unsent) = send(&tx, job) {
                        // Shutdown, or the workers are gone: give the source
                        // back everything it handed out that no worker saw.
                        source.settle(unsent, false);
                        for rest in batch {
                            source.settle(rest, false);
                        }
                        break 'fetch;
                    }
                }
            }
            Err(e) => {
                let since = *failing_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= policy.retry_window {
                    on_fatal(format!(
                        "replicate source failed for {:?}: {e}",
                        policy.retry_window
                    ));
                    break;
                }
                warn!("replicate source error (will retry): {e}");
                idle(policy.sleep, source.as_mut(), settle_rx, &running);
            }
        }
    }
    // Stop fetching: close the channel, then keep settling until the workers
    // (which hold the settle senders) are done, bounded.
    drop(tx);
    let deadline = Instant::now() + policy.settle_grace;
    loop {
        match settle_rx.recv_timeout(NAP) {
            Ok((job, ok)) => source.settle(job, ok),
            Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => {
                if Instant::now() >= deadline {
                    debug!("replicate fetcher: settle grace elapsed with workers still running");
                    break;
                }
            }
        }
    }
    // Anything that raced in after the last poll.
    drain_settles(source.as_mut(), settle_rx);
}

/// The production fetcher: builds the source from the handle's factory (a
/// failure is fatal), then runs [`fetcher_loop_with`] against the global
/// `RUNNING` flag and the process fatal path.
pub fn fetcher_loop(
    handle: &ReplicateHandle,
    tx: SyncSender<ReplicateJob>,
    settle_rx: Receiver<Settled>,
    policy: FetcherPolicy,
    result_tx: Option<tokio::sync::mpsc::Sender<crate::worker::Outcome>>,
    shutdown_notify: Option<Arc<tokio::sync::Notify>>,
) {
    let fatal = |msg: String| {
        tracing::error!("replicate fetcher: {msg}");
        crate::redo::fetcher_fatal(result_tx.as_ref(), shutdown_notify.as_ref(), msg);
    };
    let source = match (handle.source)() {
        Ok(source) => source,
        Err(e) => {
            fatal(format!("could not create the replicate source: {e}"));
            return;
        }
    };
    fetcher_loop_with(
        source,
        tx,
        &settle_rx,
        policy,
        || RUNNING.load(std::sync::atomic::Ordering::Relaxed),
        crate::redo::send_or_return,
        fatal,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A real in-memory source: serves queued batches, then idles (or, with
    /// `then_fail`, fails forever); records every settle it receives.
    struct QueueSource {
        batches: VecDeque<Result<Vec<ReplicateJob>, String>>,
        then_fail: Option<String>,
        settled: Arc<Mutex<Vec<Settled>>>,
    }

    impl ReplicateSource for QueueSource {
        fn next_batch(&mut self, _max: usize) -> Result<Vec<ReplicateJob>, String> {
            match (self.batches.pop_front(), &self.then_fail) {
                (Some(r), _) => r,
                (None, Some(e)) => Err(e.clone()),
                (None, None) => Ok(Vec::new()),
            }
        }
        fn settle(&mut self, job: ReplicateJob, ok: bool) {
            self.settled.lock().unwrap().push((job, ok));
        }
    }

    fn job(id: &str) -> ReplicateJob {
        ReplicateJob {
            id: id.into(),
            payload: format!("p-{id}"),
        }
    }

    fn policy() -> FetcherPolicy {
        FetcherPolicy {
            max_batch: 4,
            sleep: Duration::from_millis(5),
            retry_window: Duration::from_millis(60),
            settle_grace: Duration::from_millis(50),
        }
    }

    type Settles = Arc<Mutex<Vec<Settled>>>;

    fn source_with(batches: Vec<Result<Vec<ReplicateJob>, String>>) -> (Box<QueueSource>, Settles) {
        let settled: Settles = Arc::default();
        (
            Box::new(QueueSource {
                batches: batches.into(),
                then_fail: None,
                settled: settled.clone(),
            }),
            settled,
        )
    }

    /// Jobs flow source -> channel in order; a worker settling them reaches the
    /// source; the fetcher stops when `running` turns false and closes the
    /// channel.
    #[test]
    fn jobs_flow_to_the_channel_and_settles_flow_back() {
        let (source, settled) = source_with(vec![Ok(vec![job("a"), job("b")]), Ok(vec![job("c")])]);
        let (tx, rx) = std::sync::mpsc::sync_channel::<ReplicateJob>(8);
        let (settle_tx, settle_rx) = std::sync::mpsc::channel::<Settled>();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop2 = stop.clone();
        let fetcher = std::thread::spawn(move || {
            fetcher_loop_with(
                source,
                tx,
                &settle_rx,
                policy(),
                || !stop2.load(Ordering::Relaxed),
                |tx, j| tx.send(j).map_err(|e| e.0),
                |m| panic!("unexpected fatal: {m}"),
            )
        });
        let got: Vec<ReplicateJob> = (0..3)
            .map(|_| {
                rx.recv_timeout(Duration::from_secs(5))
                    .expect("job arrives")
            })
            .collect();
        assert_eq!(
            got.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
        settle_tx.send((got[0].clone(), true)).unwrap();
        settle_tx.send((got[1].clone(), false)).unwrap();
        stop.store(true, Ordering::Relaxed);
        drop(settle_tx);
        fetcher.join().expect("fetcher panicked");
        assert!(
            rx.recv_timeout(Duration::from_secs(1)).is_err(),
            "channel closed"
        );
        let settled = settled.lock().unwrap();
        assert_eq!(
            settled
                .iter()
                .map(|(j, ok)| (j.id.as_str(), *ok))
                .collect::<Vec<_>>(),
            [("a", true), ("b", false)]
        );
    }

    /// Jobs the source handed out but no worker will ever see are settled
    /// `ok = false` so the source can requeue them.
    #[test]
    fn unsent_jobs_are_settled_failed_when_the_workers_are_gone() {
        let (source, settled) = source_with(vec![Ok(vec![job("a"), job("b"), job("c")])]);
        let (tx, rx) = std::sync::mpsc::sync_channel::<ReplicateJob>(1);
        let (settle_tx, settle_rx) = std::sync::mpsc::channel::<Settled>();
        let sent = AtomicUsize::new(0);
        fetcher_loop_with(
            source,
            tx,
            &settle_rx,
            policy(),
            || true,
            // The first job is delivered, then the workers "disappear".
            |tx, j| {
                if sent.fetch_add(1, Ordering::Relaxed) == 0 {
                    tx.send(j).map_err(|e| e.0)
                } else {
                    Err(j)
                }
            },
            |m| panic!("unexpected fatal: {m}"),
        );
        drop(settle_tx);
        assert_eq!(rx.try_recv().unwrap().id, "a");
        let settled = settled.lock().unwrap();
        assert_eq!(
            settled
                .iter()
                .map(|(j, ok)| (j.id.as_str(), *ok))
                .collect::<Vec<_>>(),
            [("b", false), ("c", false)]
        );
    }

    /// A transient error is retried; only an error lasting the whole window is
    /// fatal, and the fatal reason names the source error.
    #[test]
    fn source_errors_retry_then_turn_fatal_after_the_window() {
        let (mut source, _) = source_with(vec![Err("blip".into()), Ok(vec![job("a")])]);
        source.then_fail = Some("down".into());
        let (tx, rx) = std::sync::mpsc::sync_channel::<ReplicateJob>(8);
        let (_settle_tx, settle_rx) = std::sync::mpsc::channel::<Settled>();
        let fatal: RefCell<Option<String>> = RefCell::new(None);
        fetcher_loop_with(
            source,
            tx,
            &settle_rx,
            policy(),
            || fatal.borrow().is_none(),
            |tx, j| tx.send(j).map_err(|e| e.0),
            |m| *fatal.borrow_mut() = Some(m),
        );
        assert_eq!(rx.try_recv().unwrap().id, "a", "the job after the blip");
        let reason = fatal.into_inner().expect("a persistent error is fatal");
        assert!(reason.contains("down"), "{reason}");
    }

    /// A source with nothing to give, counting how often it is asked.
    struct Idle(Arc<AtomicUsize>);

    impl ReplicateSource for Idle {
        fn next_batch(&mut self, _max: usize) -> Result<Vec<ReplicateJob>, String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Vec::new())
        }
    }

    #[test]
    fn an_empty_source_sleeps_instead_of_spinning() {
        let polls = Arc::new(AtomicUsize::new(0));
        let (tx, _rx) = std::sync::mpsc::sync_channel::<ReplicateJob>(1);
        let (_settle_tx, settle_rx) = std::sync::mpsc::channel::<Settled>();
        let start = Instant::now();
        fetcher_loop_with(
            Box::new(Idle(polls.clone())),
            tx,
            &settle_rx,
            FetcherPolicy {
                sleep: Duration::from_millis(100),
                ..policy()
            },
            || start.elapsed() < Duration::from_millis(350),
            |tx, j| tx.send(j).map_err(|e| e.0),
            |m| panic!("unexpected fatal: {m}"),
        );
        let n = polls.load(Ordering::Relaxed);
        // ~4 polls in 350 ms at a 100 ms pause; a spin would be thousands.
        assert!(
            (2..=8).contains(&n),
            "{n} polls in 350 ms at a 100 ms sleep"
        );
    }
}

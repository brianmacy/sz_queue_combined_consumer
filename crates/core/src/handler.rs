//! The per-record handler hook (C1): what a load worker does with one record.
//!
//! The default, [`AddOnly`], is exactly the combined consumer's historical
//! behaviour: `add_record`. A binary that links the core (for example a CDC
//! consumer whose messages may carry deletes) installs its own
//! [`RecordHandler`] through `Config::handler`; everything around the call
//! stays the core's: the optional transform runs first, the stale-config
//! retry wraps the call, errors are classified the same way (bad input /
//! timeout -> dead-letter, anything else -> fatal), the INFO sink is written
//! before the ack, and the ack mapping is unchanged.
//!
//! # Ownership and threading
//!
//! One handler is shared (`Arc`) by every worker thread, so it must be
//! `Send + Sync` and must not hold state that is not itself thread-safe. The
//! `body` and `rec` arguments are borrowed for the duration of the call only.
//! The stale-config retry calls `handle` a SECOND time with the same
//! arguments, so a handler must be idempotent (add and delete both are).

use std::fmt;
use std::sync::Arc;

use sz_rust_sdk::prelude::*;

use crate::info_sink::InfoKind;
use crate::record::RecordInfo;

/// What a handler returns on success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerResult {
    /// The `WITH_INFO` payload ("" when the flags omit it, or the call has none).
    pub info: String,
    /// Which INFO kind the payload is written to the INFO sink as.
    pub kind: InfoKind,
}

/// Processes one load record against the engine. The default body is
/// `add_record`.
pub trait RecordHandler: Send + Sync {
    /// Handles one record. `body` is the (possibly transformed) record JSON,
    /// `rec` its `DATA_SOURCE` / `RECORD_ID`, `flags` the engine flags the
    /// core computed for an add (`WITH_INFO` when INFO is wanted).
    fn handle(
        &self,
        engine: &dyn SzEngine,
        body: &str,
        rec: &RecordInfo,
        flags: Option<SzFlags>,
    ) -> Result<HandlerResult, SzError> {
        engine
            .add_record(&rec.data_source, &rec.record_id, body, flags)
            .map(|info| HandlerResult {
                info,
                kind: InfoKind::Add,
            })
    }
}

/// The default handler: `add_record` only.
#[derive(Debug, Default, Clone, Copy)]
pub struct AddOnly;

impl RecordHandler for AddOnly {}

/// Shared handler as stored in `Config` / `WorkerCtx` (default [`AddOnly`]).
#[derive(Clone)]
pub struct HandlerHandle(pub Arc<dyn RecordHandler>);

impl Default for HandlerHandle {
    fn default() -> Self {
        Self(Arc::new(AddOnly))
    }
}

impl fmt::Debug for HandlerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HandlerHandle(..)")
    }
}

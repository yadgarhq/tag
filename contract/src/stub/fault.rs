//! The fault hook: per RPC, answer a chosen status instead of the real one.
//!
//! ADR-1804: memory M5 needs `TagStub` "answering `UNAVAILABLE` (or
//! `DEADLINE_EXCEEDED`)", `INTERNAL`, and `INVALID_ARGUMENT` with a chosen
//! message. A faulted call never reaches `Tag` or the in-memory store, and it is
//! logged with the status it answered.

use std::collections::HashMap;
use std::sync::Mutex;

use tonic::{Code, Status};

use super::log::Rpc;

/// For how many calls a fault holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Times {
    /// The next call of the RPC only; the one after it is answered normally.
    Next,
    /// Every call of the RPC, until [`crate::Stub::heal`].
    Always,
}

/// The faults set, per RPC.
#[derive(Default)]
pub(crate) struct Faults(Mutex<HashMap<Rpc, (Code, String, Times)>>);

impl Faults {
    fn rows(&self) -> std::sync::MutexGuard<'_, HashMap<Rpc, (Code, String, Times)>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn set(&self, rpc: Rpc, code: Code, message: String, times: Times) {
        self.rows().insert(rpc, (code, message, times));
    }

    pub(crate) fn clear(&self, rpc: Rpc) {
        self.rows().remove(&rpc);
    }

    /// The status this call of `rpc` answers, if a fault is set. A `Next`
    /// fault is used up.
    pub(crate) fn take(&self, rpc: Rpc) -> Option<Status> {
        let mut rows = self.rows();
        let (code, message, times) = rows.get(&rpc)?.clone();
        if times == Times::Next {
            rows.remove(&rpc);
        }
        Some(Status::new(code, message))
    }
}

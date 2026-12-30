//! The stub `TagService` a writer's test points its own tag client at.
//!
//! **THE REAL LOGIC TIER, OVER A SMALL STORE.** Two loopback servers in the
//! test's own process: the in-memory `tag-db` (`store`), and in front of it the
//! production `yadgar_tag::service::Tag`, so normalisation, the keyless-write
//! refusal and the restoring of each `submitted` spelling are the code `tag`
//! runs. A recorder in front of `Tag` logs every call, of every RPC, as the
//! caller sent it, and the answer it got (plans/the-tag-module.md, "The D51
//! contract test": an in-process TagService that "records each call";
//! ADR-1804 widens the log to every RPC). A fault hook answers a chosen status
//! per RPC (`fault`).
//!
//! **THE WIRE IS THE BOUNDARY.** A writer generates `tagapi` types from its own
//! vendored proto, so its Rust types are not this crate's. It dials
//! [`Stub::endpoint`] with its own client, as it dials `tag` in production.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::Code;
use yadgar_tag::pb::yadgar::tag::v1::tag_db_service_server::TagDbServiceServer;
use yadgar_tag::pb::yadgar::tagapi::v1 as api;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagServiceServer;
use yadgar_tag::service::Tag;

use crate::store::MemoryTagDb;

/// The `-db` request ceiling the stub's `Tag` is built with: the chart's
/// default. Loopback answers in microseconds, so it never cuts a call.
const CEILING: Duration = Duration::from_secs(14); // ADR-0569-EXCEPTION(TF): test-fixture value inside a test double, never configuration — the stub is not deployed.

mod fault;
mod log;
mod recording;

pub use crate::store::AliasError;
pub use fault::Times;
pub use log::{Call, Exchange, Logged, Rpc};

use fault::Faults;
use recording::{Recording, Seen};

/// Why the stub could not start.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error("binding a loopback port for the stub: {0}")]
    Bind(#[from] std::io::Error),
    #[error("dialling the stub's in-memory tag-db: {0}")]
    Dial(String),
}

/// A running stub. Both servers stop when it is dropped.
pub struct Stub {
    addr: SocketAddr,
    seen: Seen,
    faults: Arc<Faults>,
    db: MemoryTagDb,
    tasks: [JoinHandle<()>; 2],
}

impl Drop for Stub {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Bind FIRST, then serve the bound listener: picking a port and reopening it
/// leaves a window in which something else takes it.
async fn loopback() -> std::io::Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}

impl Stub {
    /// Start the in-memory `tag-db` and the recording `TagService` on loopback.
    /// Needs a tokio runtime (every async test has one).
    pub async fn start() -> Result<Self, StartError> {
        let (db_listener, db_addr) = loopback().await?;
        let store = MemoryTagDb::seeded();
        let served = store.clone();
        let db = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(TagDbServiceServer::new(served))
                .serve_with_incoming(TcpListenerStream::new(db_listener))
                .await;
        });
        let channel = yadgar_tag::upstream::connect("127.0.0.1", db_addr.port(), None, CEILING)
            .await
            .map_err(|e| StartError::Dial(e.to_string()))?;
        let seen = Seen::default();
        let faults = Arc::new(Faults::default());
        let recording = Recording {
            inner: Tag::new(channel, CEILING),
            seen: seen.clone(),
            faults: faults.clone(),
        };
        let (listener, addr) = loopback().await?;
        let api = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(TagServiceServer::new(recording))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
        Ok(Self {
            addr,
            seen,
            faults,
            db: store,
            tasks: [db, api],
        })
    }

    /// The URI a writer's own `TagService` client dials: `http://127.0.0.1:<port>`.
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Every call so far, of every RPC, in arrival order (ADR-1804).
    pub fn calls(&self) -> Vec<Call> {
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The `ResolveTags` calls so far, in arrival order.
    pub fn resolve_calls(
        &self,
    ) -> Vec<Exchange<api::ResolveTagsRequest, api::ResolveTagsResponse>> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                Call::ResolveTags(e) => Some(e),
                _ => None,
            })
            .collect()
    }

    /// The `BatchGetTags` calls so far, in arrival order.
    pub fn batch_get_calls(
        &self,
    ) -> Vec<Exchange<api::BatchGetTagsRequest, api::BatchGetTagsResponse>> {
        self.calls()
            .into_iter()
            .filter_map(|c| match c {
                Call::BatchGetTags(e) => Some(e),
                _ => None,
            })
            .collect()
    }

    /// Answer `rpc` with `code` and `message` instead of the real answer, for
    /// the next call or for every call (ADR-1804). The faulted call reaches
    /// neither `Tag` nor the store, and it is logged with this status.
    pub fn fail(&self, rpc: Rpc, code: Code, message: impl Into<String>, times: Times) {
        self.faults.set(rpc, code, message.into(), times);
    }

    /// Seed an ALIAS row: `alias` resolves to the CANONICAL tag `canonical` (a
    /// reserved name; the stub holds no other CANONICAL row). Answers the alias
    /// row's fresh `yadgar:tag:<uuidv7>` id. `ResolveTags` of `alias` then
    /// answers the target's id with `substituted`; `BatchGetTags` of the alias
    /// id answers the ALIAS row with `canonical_urn` and the target row.
    /// Refused as tag-db would refuse it (see [`AliasError`]).
    pub fn alias(&self, alias: &str, canonical: &str) -> Result<String, AliasError> {
        self.db.alias(alias, canonical)
    }

    /// Remove the fault set for `rpc`.
    pub fn heal(&self, rpc: Rpc) {
        self.faults.clear(rpc);
    }
}

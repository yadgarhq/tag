//! The stub `TagService` a writer's test points its own tag client at.
//!
//! **THE REAL LOGIC TIER, OVER A SMALL STORE.** Two loopback servers in the
//! test's own process: the in-memory `tag-db` (`store`), and in front of it the
//! production `yadgar_tag::service::Tag`, so normalisation, the keyless-write
//! refusal and the restoring of each `submitted` spelling are the code `tag`
//! runs. A recorder in front of `Tag` keeps every `ResolveTags` request as the
//! writer sent it, and the answer it got (plans/the-tag-module.md, "The D51
//! contract test": an in-process TagService that "records each call").
//!
//! **THE WIRE IS THE BOUNDARY.** A writer generates `tagapi` types from its own
//! vendored proto, so its Rust types are not this crate's. It dials
//! [`Stub::endpoint`] with its own client, as it dials `tag` in production.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};
use yadgar_tag::pb::yadgar::tag::v1::tag_db_service_server::TagDbServiceServer;
use yadgar_tag::pb::yadgar::tagapi::v1 as api;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::{TagService, TagServiceServer};
use yadgar_tag::service::Tag;

use crate::store::MemoryTagDb;

/// The `-db` request ceiling the stub's `Tag` is built with: the chart's
/// default. Loopback answers in microseconds, so it never cuts a call.
const CEILING: Duration = Duration::from_secs(14); // ADR-0569-EXCEPTION(TF): test-fixture value inside a test double, never configuration — the stub is not deployed.

/// One `ResolveTags` call the stub received.
#[derive(Debug, Clone)]
pub struct Call {
    /// The request exactly as the writer sent it: tags as submitted, the key.
    pub request: api::ResolveTagsRequest,
    /// The answer: the response, or the refusal's code and message.
    pub answer: Result<api::ResolveTagsResponse, (Code, String)>,
}

impl Call {
    /// The idempotency key the writer sent, empty when it sent none.
    pub fn key(&self) -> &str {
        self.request
            .idempotency
            .as_ref()
            .map_or("", |i| i.key.as_str())
    }
}

type Seen = Arc<Mutex<Vec<Call>>>;

/// The recorder in front of the real `Tag`.
struct Recording {
    inner: Tag,
    seen: Seen,
}

#[tonic::async_trait]
impl TagService for Recording {
    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn resolve_tags(
        &self,
        request: Request<api::ResolveTagsRequest>,
    ) -> Result<Response<api::ResolveTagsResponse>, Status> {
        let sent = request.get_ref().clone();
        let answer = self.inner.resolve_tags(request).await;
        let call = Call {
            request: sent,
            answer: match &answer {
                Ok(response) => Ok(response.get_ref().clone()),
                Err(status) => Err((status.code(), status.message().to_string())),
            },
        };
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(call);
        answer
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn batch_get_tags(
        &self,
        request: Request<api::BatchGetTagsRequest>,
    ) -> Result<Response<api::BatchGetTagsResponse>, Status> {
        self.inner.batch_get_tags(request).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn expand_tags(
        &self,
        request: Request<api::ExpandTagsRequest>,
    ) -> Result<Response<api::ExpandTagsResponse>, Status> {
        self.inner.expand_tags(request).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn list_tags(
        &self,
        request: Request<api::ListTagsRequest>,
    ) -> Result<Response<api::ListTagsResponse>, Status> {
        self.inner.list_tags(request).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn promote_tag(
        &self,
        request: Request<api::PromoteTagRequest>,
    ) -> Result<Response<api::PromoteTagResponse>, Status> {
        self.inner.promote_tag(request).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn alias_tag(
        &self,
        request: Request<api::AliasTagRequest>,
    ) -> Result<Response<api::AliasTagResponse>, Status> {
        self.inner.alias_tag(request).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn retire_tag(
        &self,
        request: Request<api::RetireTagRequest>,
    ) -> Result<Response<api::RetireTagResponse>, Status> {
        self.inner.retire_tag(request).await
    }
}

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
        let db = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(TagDbServiceServer::new(MemoryTagDb::seeded()))
                .serve_with_incoming(TcpListenerStream::new(db_listener))
                .await;
        });
        let channel = yadgar_tag::upstream::connect("127.0.0.1", db_addr.port(), None, CEILING)
            .await
            .map_err(|e| StartError::Dial(e.to_string()))?;
        let seen = Seen::default();
        let recording = Recording {
            inner: Tag::new(channel, CEILING),
            seen: seen.clone(),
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
            tasks: [db, api],
        })
    }

    /// The URI a writer's own `TagService` client dials: `http://127.0.0.1:<port>`.
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Every `ResolveTags` call so far, in arrival order.
    pub fn calls(&self) -> Vec<Call> {
        self.seen.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

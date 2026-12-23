//! An in-process fake `tag-db`, served on loopback, as task's tests fake
//! task-db. `tag-db` has no released image yet, and the full resolution is SQL
//! that `tag-db`'s own suite tests (S4, S5). What `tag` must be held to is what
//! it SENDS and what it does with the ANSWER, so the fake records every request
//! and answers as scripted.
//!
//! Unscripted, `ResolveTags` answers the way `tag-db` does for names it has
//! never seen: one PROPOSED `ResolvedTag` per name received, in order, with
//! `submitted` set to the name received (tag-db saw only that). Every other
//! RPC answers its default response.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tonic::{Code, Request, Response, Status};
use yadgar_tag::pb::yadgar::tag::v1 as db;
use yadgar_tag::pb::yadgar::tag::v1::tag_db_service_server::{TagDbService, TagDbServiceServer};
use yadgar_tag::service::Tag;

/// A scripted outcome: an answer, or a status with its code and message.
pub type Canned<T> = Result<T, (Code, String)>;

/// Every request the fake received, per RPC, and each call's `grpc-timeout`.
#[derive(Default)]
pub struct Seen {
    pub resolve: Vec<db::ResolveTagsRequest>,
    pub batch: Vec<db::BatchGetTagsRequest>,
    pub expand: Vec<db::ExpandTagsRequest>,
    pub list: Vec<db::ListTagsRequest>,
    pub promote: Vec<db::PromoteTagRequest>,
    pub alias: Vec<db::AliasTagRequest>,
    pub retire: Vec<db::RetireTagRequest>,
    /// The `grpc-timeout` each call arrived with, in call order. `None` when
    /// the header was absent.
    pub timeouts: Vec<Option<Duration>>,
}

impl Seen {
    /// How many calls reached the fake, over every RPC.
    pub fn calls(&self) -> usize {
        self.timeouts.len()
    }
}

#[derive(Default, Clone)]
pub struct Script {
    pub resolve: Option<Canned<db::ResolveTagsResponse>>,
    pub batch: Option<Canned<db::BatchGetTagsResponse>>,
    pub expand: Option<Canned<db::ExpandTagsResponse>>,
    pub list: Option<Canned<db::ListTagsResponse>>,
    pub promote: Option<Canned<db::PromoteTagResponse>>,
    pub alias: Option<Canned<db::AliasTagResponse>>,
    pub retire: Option<Canned<db::RetireTagResponse>>,
    /// Never answer: park every call forever.
    pub hang: bool,
}

pub struct FakeDb {
    script: Script,
    seen: Arc<Mutex<Seen>>,
}

/// The id the fake gives a name it has never seen.
pub fn id_of(name: &str) -> String {
    format!("yadgar:tag:fake-{name}")
}

/// Decode a `grpc-timeout` header value: up to eight digits and a unit.
fn parse_grpc_timeout(value: &str) -> Duration {
    let (digits, unit) = value.split_at(value.len() - 1);
    let n: u64 = digits.parse().expect("grpc-timeout digits");
    match unit {
        "H" => Duration::from_secs(n * 3600),
        "M" => Duration::from_secs(n * 60),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        other => panic!("unknown grpc-timeout unit {other}"),
    }
}

impl FakeDb {
    async fn arrive<T>(&self, request: &Request<T>) {
        let timeout = request
            .metadata()
            .get("grpc-timeout")
            .map(|v| parse_grpc_timeout(v.to_str().expect("ascii grpc-timeout")));
        self.seen.lock().unwrap().timeouts.push(timeout);
        if self.script.hang {
            std::future::pending::<()>().await;
        }
    }
}

fn answer<T: Clone + Default>(canned: &Option<Canned<T>>) -> Result<Response<T>, Status> {
    match canned {
        Some(Ok(value)) => Ok(Response::new(value.clone())),
        Some(Err((code, message))) => Err(Status::new(*code, message.clone())),
        None => Ok(Response::new(T::default())),
    }
}

#[tonic::async_trait]
impl TagDbService for FakeDb {
    async fn resolve_tags(
        &self,
        request: Request<db::ResolveTagsRequest>,
    ) -> Result<Response<db::ResolveTagsResponse>, Status> {
        self.arrive(&request).await;
        let req = request.into_inner();
        let names = req.tags.clone();
        self.seen.lock().unwrap().resolve.push(req);
        if self.script.resolve.is_some() {
            return answer(&self.script.resolve);
        }
        Ok(Response::new(db::ResolveTagsResponse {
            tags: names
                .iter()
                .map(|name| db::ResolvedTag {
                    submitted: name.clone(),
                    canonical: name.clone(),
                    status: db::TagStatus::Proposed as i32,
                    substituted: false,
                    id: id_of(name),
                })
                .collect(),
        }))
    }

    async fn batch_get_tags(
        &self,
        request: Request<db::BatchGetTagsRequest>,
    ) -> Result<Response<db::BatchGetTagsResponse>, Status> {
        self.arrive(&request).await;
        self.seen.lock().unwrap().batch.push(request.into_inner());
        answer(&self.script.batch)
    }

    async fn expand_tags(
        &self,
        request: Request<db::ExpandTagsRequest>,
    ) -> Result<Response<db::ExpandTagsResponse>, Status> {
        self.arrive(&request).await;
        self.seen.lock().unwrap().expand.push(request.into_inner());
        answer(&self.script.expand)
    }

    async fn list_tags(
        &self,
        request: Request<db::ListTagsRequest>,
    ) -> Result<Response<db::ListTagsResponse>, Status> {
        self.arrive(&request).await;
        self.seen.lock().unwrap().list.push(request.into_inner());
        answer(&self.script.list)
    }

    async fn promote_tag(
        &self,
        request: Request<db::PromoteTagRequest>,
    ) -> Result<Response<db::PromoteTagResponse>, Status> {
        self.arrive(&request).await;
        self.seen.lock().unwrap().promote.push(request.into_inner());
        answer(&self.script.promote)
    }

    async fn alias_tag(
        &self,
        request: Request<db::AliasTagRequest>,
    ) -> Result<Response<db::AliasTagResponse>, Status> {
        self.arrive(&request).await;
        self.seen.lock().unwrap().alias.push(request.into_inner());
        answer(&self.script.alias)
    }

    async fn retire_tag(
        &self,
        request: Request<db::RetireTagRequest>,
    ) -> Result<Response<db::RetireTagResponse>, Status> {
        self.arrive(&request).await;
        self.seen.lock().unwrap().retire.push(request.into_inner());
        answer(&self.script.retire)
    }
}

/// Serve a fake `tag-db` on loopback and return its port and its record.
///
/// Bind FIRST, then serve the bound listener: picking a port and reopening it
/// leaves a window in which something else takes it. The server task is owned
/// by the test's runtime and dies with it.
pub async fn serve(script: Script) -> (u16, Arc<Mutex<Seen>>) {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let fake = FakeDb {
        script,
        seen: seen.clone(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let port = listener.local_addr().expect("the bound address").port();
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(TagDbServiceServer::new(fake))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await;
    });
    (port, seen)
}

/// A `Tag` wired to a fake `tag-db` through the same `upstream::connect` the
/// binary dials with, cleartext, with the chart's default 14 s ceiling.
pub async fn wire(script: Script) -> (Tag, Arc<Mutex<Seen>>) {
    let (port, seen) = serve(script).await;
    (tag_at(port).await, seen)
}

/// As [`wire`], with another `-db` request ceiling.
pub async fn wire_with_ceiling(script: Script, ceiling: Duration) -> (Tag, Arc<Mutex<Seen>>) {
    let (port, seen) = serve(script).await;
    (tag_at_with_ceiling(port, ceiling).await, seen)
}

/// A `Tag` dialling `127.0.0.1:<port>`, whether anything listens there or not.
pub async fn tag_at(port: u16) -> Tag {
    tag_at_with_ceiling(port, Duration::from_secs(14)).await
}

async fn tag_at_with_ceiling(port: u16, ceiling: Duration) -> Tag {
    let channel = yadgar_tag::upstream::connect("127.0.0.1", port, None, ceiling)
        .await
        .expect("a cleartext loopback dial is a valid configuration");
    Tag::new(channel, ceiling)
}

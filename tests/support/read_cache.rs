//! The read cache's rig (S10). Each case gets its own cache namespace, its
//! own ids and its own epoch, so cases that share one Valkey, run in
//! parallel, or rerun against the last run's keys cannot see each other.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

use tonic::{Request, Response, Status};
use yadgar_tag::cache::{Config, ReadCache};
use yadgar_tag::pb::yadgar::tag::v1 as db;
use yadgar_tag::pb::yadgar::tag::v1::tag_db_service_server::{TagDbService, TagDbServiceServer};
use yadgar_tag::service::Tag;

/// The test Valkey, `host:port`. Unset is a FAILURE, never a skip (ADR-0650):
/// a cache test that cannot reach a server has measured nothing. CI's test
/// job runs one for every Rust repository (`ci-pr.yaml`, `services.valkey`).
pub fn valkey() -> String {
    let Ok(addr) = std::env::var("YADGAR_TEST_VALKEY") else {
        panic!("YADGAR_TEST_VALKEY is not set: these tests need a plaintext Valkey (host:port)");
    };
    addr
}

/// A token no earlier case or run used: the clock, the process and a counter.
pub fn fresh() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after 1970")
        .as_nanos();
    format!(
        "{nanos:x}{:x}{:x}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::SeqCst)
    )
}

/// A namespace no other case uses: `[a-z][a-z0-9]{0,31}`.
pub fn namespace() -> String {
    let mut ns = format!("t{}", fresh());
    ns.truncate(32);
    ns
}

/// The configuration through the real parse, the way the chart renders it.
pub fn config(addr: &str, ttl_seconds: u64) -> Config {
    let vars: HashMap<&str, String> = [
        ("TAG_CACHE_ENABLED", "1".to_owned()),
        ("TAG_CACHE_TTL_SECONDS", ttl_seconds.to_string()),
        ("TAG_CACHE_MAX_ENTRY_BYTES", "16384".to_owned()),
        ("TAG_CACHE_TIMEOUT_MS", "250".to_owned()),
        ("YADGAR_VALKEY_ADDR", addr.to_owned()),
        ("VALKEY_TLS_ENABLED", "0".to_owned()),
    ]
    .into_iter()
    .collect();
    Config::from_lookup(&|name| vars.get(name).cloned()).expect("a test cache configuration")
}

/// A cache on the test Valkey in `ns`, connected before it is returned:
/// before its warm-up connects, every lookup is an error with no token and
/// nothing is written, so a case would measure the warm-up, not the cache.
pub async fn connected(ns: &str, ttl_seconds: u64) -> ReadCache {
    let cache = ReadCache::in_namespace(ns, config(&valkey(), ttl_seconds));
    tokio::time::timeout(Duration::from_secs(10), cache.ready())
        .await
        .expect("the test Valkey must answer within 10 s");
    cache
}

/// A cache whose store is unreachable: a closed loopback port.
pub async fn unreachable(ns: &str) -> ReadCache {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let port = listener.local_addr().expect("the bound address").port();
    drop(listener);
    ReadCache::in_namespace(ns, config(&format!("127.0.0.1:{port}"), 300))
}

/// The calls a [`Vocab`] fake received, per RPC.
#[derive(Default, Debug)]
pub struct Calls {
    pub resolve: usize,
    pub batch: usize,
    pub expand: usize,
    pub list: usize,
    pub curation: usize,
}

/// A `tag-db` fake with a real vocabulary: names to rows, and aliases. A
/// curation write changes what the reads answer, so a test can see whether
/// an answer came from the cache or from here.
#[derive(Clone)]
pub struct Vocab {
    /// The run's suffix: every id and name carries it, so no entry from an
    /// earlier run or another case matches.
    pub run: String,
    calls: Arc<Mutex<Calls>>,
    /// alias id -> canonical id.
    aliases: Arc<Mutex<HashMap<String, String>>>,
    retired: Arc<Mutex<HashSet<String>>>,
    promoted: Arc<Mutex<HashSet<String>>>,
    /// A one-shot gate on the next `AliasTag` and the next `ExpandTags`.
    alias_gate: Arc<Mutex<Option<Gate>>>,
    expand_gate: Arc<Mutex<Option<Gate>>>,
}

/// A held call: `arrived` fires when the gated call reaches the fake, and
/// the call waits for `release`. The gated `ExpandTags` has already read the
/// vocabulary when it waits (it answers what it read); the gated `AliasTag`
/// changes the vocabulary only after the release (its commit is held).
#[derive(Clone, Default)]
pub struct Gate {
    pub arrived: Arc<Notify>,
    pub release: Arc<Notify>,
}

impl Gate {
    async fn hold(&self) {
        self.arrived.notify_one();
        self.release.notified().await;
    }
}

impl Vocab {
    pub fn new() -> Self {
        Self {
            run: fresh(),
            calls: Arc::default(),
            aliases: Arc::default(),
            retired: Arc::default(),
            promoted: Arc::default(),
            alias_gate: Arc::default(),
            expand_gate: Arc::default(),
        }
    }

    /// Hold the next `AliasTag` before it commits.
    pub fn gate_alias(&self) -> Gate {
        let gate = Gate::default();
        *self.alias_gate.lock().unwrap() = Some(gate.clone());
        gate
    }

    /// Hold the next `ExpandTags` after it has read the vocabulary.
    pub fn gate_expand(&self) -> Gate {
        let gate = Gate::default();
        *self.expand_gate.lock().unwrap() = Some(gate.clone());
        gate
    }

    /// The normalised name `base` in this run.
    pub fn name(&self, base: &str) -> String {
        format!("{base}-{}", self.run)
    }

    pub fn id(&self, name: &str) -> String {
        format!("yadgar:tag:{name}")
    }

    /// A name is known when it starts with `known`; `nope` and `prefix`
    /// names are unknown or prefix matches.
    fn known(name: &str) -> bool {
        !name.starts_with("nope") && !name.starts_with("prefix")
    }

    pub fn calls(&self) -> std::sync::MutexGuard<'_, Calls> {
        self.calls.lock().unwrap()
    }

    fn row(&self, id: &str) -> db::Tag {
        let name = id.trim_start_matches("yadgar:tag:").to_owned();
        let alias = self.aliases.lock().unwrap().get(id).cloned();
        let status = if self.retired.lock().unwrap().contains(id) {
            db::TagStatus::Retired
        } else if alias.is_some() {
            db::TagStatus::Alias
        } else if self.promoted.lock().unwrap().contains(id) {
            db::TagStatus::Canonical
        } else {
            db::TagStatus::Proposed
        };
        db::Tag {
            name,
            status: status as i32,
            canonical_urn: alias.unwrap_or_default(),
            ..Default::default()
        }
    }

    /// Serve on loopback, and a `Tag` over it reading through `cache`.
    pub async fn tag(&self, cache: ReadCache) -> (Tag, u16) {
        let port = self.serve().await;
        (self.tag_at(port, cache).await, port)
    }

    /// Serve this fake on a loopback port, and return the port.
    pub async fn serve(&self) -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port");
        let port = listener.local_addr().expect("the bound address").port();
        let fake = self.clone();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(TagDbServiceServer::new(fake))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await;
        });
        port
    }

    /// A second `Tag` (another replica) over the same fake.
    pub async fn tag_at(&self, port: u16, cache: ReadCache) -> Tag {
        let ceiling = Duration::from_secs(14);
        let channel = yadgar_tag::upstream::connect("127.0.0.1", port, None, ceiling)
            .await
            .expect("a cleartext loopback dial is a valid configuration");
        Tag::new(channel, ceiling).with_cache(cache)
    }
}

#[tonic::async_trait]
impl TagDbService for Vocab {
    async fn resolve_tags(
        &self,
        request: Request<db::ResolveTagsRequest>,
    ) -> Result<Response<db::ResolveTagsResponse>, Status> {
        self.calls().resolve += 1;
        let req = request.into_inner();
        let tags = req
            .tags
            .iter()
            .map(|name| db::ResolvedTag {
                submitted: name.clone(),
                canonical: name.clone(),
                status: db::TagStatus::Canonical as i32,
                substituted: false,
                // A read-only prefix match with no row has an empty id (OR8).
                id: if name.starts_with("prefix") && req.reject_unknown {
                    String::new()
                } else {
                    self.id(name)
                },
            })
            .collect();
        Ok(Response::new(db::ResolveTagsResponse { tags }))
    }

    async fn batch_get_tags(
        &self,
        request: Request<db::BatchGetTagsRequest>,
    ) -> Result<Response<db::BatchGetTagsResponse>, Status> {
        self.calls().batch += 1;
        let mut answer = db::BatchGetTagsResponse::default();
        for id in request.into_inner().ids {
            if Self::known(id.trim_start_matches("yadgar:tag:")) {
                answer.tags.push(self.row(&id));
            } else {
                answer.unknown_ids.push(id);
            }
        }
        Ok(Response::new(answer))
    }

    async fn expand_tags(
        &self,
        request: Request<db::ExpandTagsRequest>,
    ) -> Result<Response<db::ExpandTagsResponse>, Status> {
        self.calls().expand += 1;
        let aliases = self.aliases.lock().unwrap().clone();
        let expansions = request
            .into_inner()
            .tags
            .into_iter()
            .map(|name| {
                if !Self::known(&name) {
                    return db::TagExpansion {
                        name,
                        ..Default::default()
                    };
                }
                let own = self.id(&name);
                let canonical = aliases.get(&own).cloned().unwrap_or(own);
                let mut ids = vec![canonical.clone()];
                let mut more: Vec<String> = aliases
                    .iter()
                    .filter(|(_, target)| **target == canonical)
                    .map(|(alias, _)| alias.clone())
                    .collect();
                more.sort();
                ids.extend(more);
                db::TagExpansion {
                    name,
                    canonical_id: canonical,
                    ids: Some(db::TagIdSet { ids }),
                }
            })
            .collect();
        let gate = self.expand_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.hold().await;
        }
        Ok(Response::new(db::ExpandTagsResponse { expansions }))
    }

    async fn list_tags(
        &self,
        _request: Request<db::ListTagsRequest>,
    ) -> Result<Response<db::ListTagsResponse>, Status> {
        self.calls().list += 1;
        Ok(Response::new(db::ListTagsResponse::default()))
    }

    async fn promote_tag(
        &self,
        request: Request<db::PromoteTagRequest>,
    ) -> Result<Response<db::PromoteTagResponse>, Status> {
        self.calls().curation += 1;
        let id = request.into_inner().id;
        self.promoted.lock().unwrap().insert(id);
        Ok(Response::new(db::PromoteTagResponse::default()))
    }

    async fn alias_tag(
        &self,
        request: Request<db::AliasTagRequest>,
    ) -> Result<Response<db::AliasTagResponse>, Status> {
        self.calls().curation += 1;
        let gate = self.alias_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.hold().await;
        }
        let req = request.into_inner();
        self.aliases
            .lock()
            .unwrap()
            .insert(req.id, req.canonical_urn);
        Ok(Response::new(db::AliasTagResponse::default()))
    }

    async fn retire_tag(
        &self,
        request: Request<db::RetireTagRequest>,
    ) -> Result<Response<db::RetireTagResponse>, Status> {
        self.calls().curation += 1;
        let id = request.into_inner().id;
        self.retired.lock().unwrap().insert(id);
        Ok(Response::new(db::RetireTagResponse::default()))
    }
}

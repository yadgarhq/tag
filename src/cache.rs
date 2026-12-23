//! The read cache in front of `tag-db` (S10, ADR-1799, ADR-1800).
//!
//! **WHAT IS CACHED.** The `tag-db` answers of a read-only `ResolveTags`
//! (`reject_unknown = true`), of `BatchGetTags` and of `ExpandTags`. The key is
//! the RPC (the library's `Kind`) and the normalised request, one key part per
//! name or id, in order. The Scope is not in the key: every tag row is
//! ORG-visible, so the answer does not depend on the caller. The value is the
//! `tag-db` answer, prost-encoded, BEFORE `tag` restores the caller's own
//! spellings, so a second spelling of the same name never receives the first
//! caller's `submitted`.
//!
//! **WHAT IS NOT CACHED.** A writing `ResolveTags`, `ListTags` and the
//! curation RPCs never touch the cache. An answer that holds an unknown name,
//! an unknown id, an empty `id` (a read-only prefix match, OR8) or an empty
//! expansion is not written: a new row can turn such an answer known, and a
//! new row bumps no epoch. A refusal is never written either.
//!
//! **THE EPOCH.** Every entry is written at the vocabulary epoch
//! (`yc1:<ns>:epoch:vocab`), and a read serves an entry only while the epoch
//! still holds the token it was written at (ADR-1811). A read takes the token
//! BEFORE it reads `tag-db` and writes at that token only, so a curation write
//! that commits in between leaves an entry the next read sees as stale. After
//! each `PromoteTag`, `AliasTag` or `RetireTag` that `tag-db` answers OK, `tag`
//! bumps the epoch and awaits the bump before it answers (`Tag::bump`). The
//! token lives in the shared store, so the bump reaches every replica (D18).
//!
//! **THE CACHE FAILS OPEN.** A fault, a timeout, an epoch that cannot be
//! confirmed or a disabled cache is a read of `tag-db`, never an error to the
//! caller. A failed bump still answers OK: the library counts it
//! (`yadgar_tag_cache_epoch_bump_failures_total`) and the entry TTL
//! (`cache.ttlSeconds`) bounds how long a stale answer lives.

use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use prost::Message;
use tonic::Status;
use yadgar_cache::{
    Bound, Cache, CacheSettings, ConfigError, Epoch, Key, KeyBuilder, Kind, Lookup, Namespace,
    ValkeyConfig,
};

use yadgar_dial::{Deadline, DEADLINE_MARGIN};

use crate::pb::yadgar::tag::v1 as db;

/// The namespace of every key and every metric (`yadgar_tag_cache_*`).
pub const NAMESPACE: &str = "tag";

/// The prefix of the four `TAG_CACHE_*` settings the library reads.
pub const ENV_PREFIX: &str = "TAG";

/// The vocabulary epoch: one for the whole vocabulary, because every curation
/// write can change any cached answer that names the changed row.
const EPOCH: &str = "vocab";

/// The three RPCs whose answers are cached. Each is one `Kind`, so their keys
/// never collide even when the parts are equal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rpc {
    ResolveTags,
    BatchGetTags,
    ExpandTags,
}

impl Rpc {
    fn kind(self) -> &'static str {
        match self {
            Rpc::ResolveTags => "resolve_tags",
            Rpc::BatchGetTags => "batch_get_tags",
            Rpc::ExpandTags => "expand_tags",
        }
    }
}

/// The cache settings and the Valkey hop, read from the environment at boot.
#[derive(Debug, Clone)]
pub struct Config {
    settings: CacheSettings,
    valkey: Option<ValkeyConfig>,
}

impl Config {
    /// Reads `TAG_CACHE_ENABLED`, `TAG_CACHE_TTL_SECONDS`,
    /// `TAG_CACHE_MAX_ENTRY_BYTES` and `TAG_CACHE_TIMEOUT_MS` (all four
    /// required, also when the cache is disabled), then the Valkey hop
    /// (`YADGAR_VALKEY_*`, `VALKEY_TLS_*`) only when the cache is enabled: a
    /// disabled cache has no hop. A mistake refuses the boot, naming the
    /// variable (ADR-0569).
    pub fn from_lookup(lookup: &impl Fn(&str) -> Option<String>) -> Result<Self, ConfigError> {
        let settings = CacheSettings::from_lookup(ENV_PREFIX, lookup)?;
        let valkey = if settings.enabled() {
            Some(ValkeyConfig::from_lookup(lookup)?)
        } else {
            None
        };
        Ok(Self { settings, valkey })
    }

    /// [`Config::from_lookup`] over the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(&|name| std::env::var(name).ok())
    }

    pub fn enabled(&self) -> bool {
        self.settings.enabled()
    }

    /// Every file the hop read at boot (CA, client certificate, client key,
    /// password). Each joins the ADR-0523 watch set (`rotate::with_cache`), so
    /// a renewed leaf or password restarts the pod and reaches the client.
    pub fn watched_files(&self) -> Vec<&Path> {
        self.valkey
            .as_ref()
            .map(ValkeyConfig::watched_files)
            .unwrap_or_default()
    }
}

/// The read cache. Cheap to clone: the library's `Cache` is shared.
#[derive(Debug, Clone)]
pub struct ReadCache {
    cache: Arc<Cache>,
    ns: Namespace,
    epoch: Epoch,
}

fn names(ns: &str) -> (Namespace, Epoch) {
    // Both are literals that satisfy the library's charsets, so neither can
    // fail; a test holds that (`the_names_are_valid`).
    let ns = Namespace::new(ns).unwrap_or_else(|e| panic!("cache namespace: {e}"));
    let epoch = Epoch::new(EPOCH).unwrap_or_else(|e| panic!("cache epoch: {e}"));
    (ns, epoch)
}

impl ReadCache {
    /// Every read goes to `tag-db`, and a bump does nothing.
    pub fn disabled() -> Self {
        let (ns, epoch) = names(NAMESPACE);
        Self {
            cache: Arc::new(Cache::disabled(ns.clone())),
            ns,
            epoch,
        }
    }

    /// The cache the deployment configured, in the `tag` namespace. Needs a
    /// Tokio runtime when enabled: the library spawns its warm-up. Never dials
    /// in the caller's path and never waits for Valkey (D68).
    pub fn new(config: Config) -> Self {
        Self::in_namespace(NAMESPACE, config)
    }

    /// [`ReadCache::new`] in another namespace. For tests that share one
    /// Valkey: the epoch is per namespace, so a bump in one test cannot turn
    /// another test's entries stale.
    pub fn in_namespace(ns: &str, config: Config) -> Self {
        let (ns, epoch) = names(ns);
        let cache = match config.valkey {
            Some(valkey) if config.settings.enabled() => {
                Cache::new(ns.clone(), config.settings, valkey)
            }
            _ => Cache::disabled(ns.clone()),
        };
        Self {
            cache: Arc::new(cache),
            ns,
            epoch,
        }
    }

    /// Resolves once the library's warm-up has connected. Never resolves for
    /// a disabled cache. For tests; nothing is gated on it.
    pub async fn ready(&self) {
        self.cache.ready().await;
    }

    fn key(&self, rpc: Rpc, parts: &[String]) -> Key {
        // A literal from `Rpc::kind`, inside the library's charset.
        let kind = Kind::new(rpc.kind()).unwrap_or_else(|e| panic!("cache kind: {e}"));
        parts
            .iter()
            .fold(KeyBuilder::new(&self.ns, &kind), |b, part| {
                b.part(part.as_bytes())
            })
            .finish()
    }

    /// Serve `rpc` for `parts` from the cache, or from `fetch` (the `tag-db`
    /// call) on anything but a hit. The epoch is read first, bounded by the
    /// caller's remaining time ([`bound`]); the answer of `fetch` is written
    /// at that token only when a token came back and `cacheable` accepts the
    /// answer. A refusal from `fetch` is returned and never written.
    pub async fn read_through<R, F, Fut>(
        &self,
        rpc: Rpc,
        parts: &[String],
        deadline: Deadline,
        cacheable: fn(&R) -> bool,
        fetch: F,
    ) -> Result<R, Status>
    where
        R: Message + Default,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<R, Status>>,
    {
        let key = self.key(rpc, parts);
        let (mut lookups, token) = self
            .cache
            .get_many_at_epoch(&self.epoch, std::slice::from_ref(&key), bound(deadline))
            .await;
        if let Some(Lookup::Hit(bytes)) = lookups.pop() {
            match R::decode(bytes.as_slice()) {
                Ok(answer) => return Ok(answer),
                // Not this build's encoding: read the source, and the write
                // below replaces the entry.
                Err(e) => {
                    tracing::warn!(rpc = rpc.kind(), error = %e, "a cached tag answer did not decode; reading tag-db")
                }
            }
        }
        let answer = fetch().await?;
        if let Some(token) = token {
            if cacheable(&answer) {
                // Spawned and not awaited: the caller's answer never waits
                // on the write, and a failed write is counted, not raised.
                drop(
                    self.cache
                        .put_many_at(token, vec![(key, answer.encode_to_vec())]),
                );
            }
        }
        Ok(answer)
    }

    /// Move the vocabulary epoch to a fresh token, bounded by
    /// `cache.timeoutMs`, ON ITS OWN TASK, and wait for it no longer than the
    /// caller's remaining time ([`bound`]). The task is not tied to the
    /// handler's future: a caller that cancels, or whose deadline passes, does
    /// not stop the bump. A failure is logged; the library counts it in
    /// `yadgar_tag_cache_epoch_bump_failures_total`, and the caller answers as
    /// `tag-db` did.
    pub async fn bump_within(&self, rpc: &'static str, deadline: Deadline) {
        let cache = self.clone();
        let task = tokio::spawn(async move { cache.bump(rpc).await });
        match deadline.remaining() {
            None => {
                let _ = task.await;
            }
            Some(left) => {
                let wait = left.saturating_sub(DEADLINE_MARGIN);
                if tokio::time::timeout(wait, task).await.is_err() {
                    tracing::info!(
                        rpc,
                        "the caller's deadline ended the wait for the epoch bump; \
                         the bump goes on"
                    );
                }
            }
        }
    }

    /// The bump itself, awaited and bounded by `cache.timeoutMs`.
    async fn bump(&self, rpc: &'static str) {
        if let Err(fault) = self.cache.bump_epoch(&self.epoch).await {
            tracing::warn!(
                rpc,
                %fault,
                "the tag vocabulary epoch could not be bumped after a committed curation \
                 write; cached answers may be stale until cache.ttlSeconds passes"
            );
        }
    }
}

/// The bound on a cache lookup: the caller's remaining time less
/// [`DEADLINE_MARGIN`], as every `tag-db` call is bounded, and never past
/// `cache.timeoutMs` (the library takes the smaller). No caller deadline is
/// the configured timeout alone.
pub fn bound(deadline: Deadline) -> Bound {
    match deadline.remaining() {
        None => Bound::Timeout,
        Some(left) => Bound::Until(Instant::now() + left.saturating_sub(DEADLINE_MARGIN)),
    }
}

/// Whether a failed curation call may still have committed in `tag-db`: a
/// call cut by a bound or cancelled, or a transport or server failure after
/// the request may have been sent. Those bump the epoch, since a spurious bump
/// costs only misses. A refusal `tag-db` answered (a reason token, a missing
/// row, a version mismatch) wrote nothing and bumps nothing.
pub fn outcome_unknown(status: &Status) -> bool {
    use tonic::Code;
    matches!(
        status.code(),
        Code::DeadlineExceeded
            | Code::Cancelled
            | Code::Unavailable
            | Code::Unknown
            | Code::Internal
            | Code::DataLoss
    )
}

/// A read-only `ResolveTags` answer is cached only when every name resolved
/// to an id. An empty `id` is a read-only prefix match with no row (OR8): the
/// first writing call inserts the row, and that bumps no epoch.
pub fn resolve_cacheable(answer: &db::ResolveTagsResponse) -> bool {
    !answer.tags.is_empty() && answer.tags.iter().all(|t| !t.id.is_empty())
}

/// A `BatchGetTags` answer is cached only when every id was known.
pub fn batch_cacheable(answer: &db::BatchGetTagsResponse) -> bool {
    answer.unknown_ids.is_empty() && !answer.tags.is_empty()
}

/// An `ExpandTags` answer is cached only when every name has a canonical id
/// (an unknown name expands to nothing).
pub fn expand_cacheable(answer: &db::ExpandTagsResponse) -> bool {
    !answer.expansions.is_empty()
        && answer.expansions.iter().all(|e| {
            !e.canonical_id.is_empty() && e.ids.as_ref().is_some_and(|ids| !ids.ids.is_empty())
        })
}

#[cfg(test)]
mod tests;

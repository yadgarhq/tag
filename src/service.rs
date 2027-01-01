//! `TagService`, the tag module's logic API (`yadgar.tagapi.v1`). Storage over
//! the `-db` API (`TagDbService`), never directly (D4).
//!
//! **WHAT `tag` DECIDES, AND NOTHING ELSE.** It normalises names (`normalise`),
//! refuses what the plan gives the logic tier to refuse, and restores each
//! `ResolvedTag.submitted` to the first spelling the caller sent. Every other
//! answer `tag-db` gives, and every refusal it makes, reaches the caller
//! UNCHANGED: code and message, reason tokens (`VERSION_MISMATCH:`,
//! `UNKNOWN_TAG:`) included (`tagapi.proto`, plans/the-tag-module.md S6). There
//! is no admin decision in here: the gateway decides who is an administrator
//! (D73, ADR-0492), and `tag` trusts its caller for the actor, as iam does.
//! What `tag` does check is WHICH WORKLOAD calls the three curation RPCs: only
//! the gateway's verified leaf, [`GATEWAY_CALLER`], else `PERMISSION_DENIED`
//! before `tag-db` (tagapi.proto, ADR-1809; `service/curation.rs`).
//!
//! **THE DEADLINE (ADR-1019).** Each handler reads the caller's `grpc-timeout`
//! with `Deadline::of`, and the `tag-db` call is bounded by the smaller of what
//! is left and the chart's `tagDb.requestTimeoutSeconds` ceiling. When the
//! caller's deadline cuts the call it answers `DEADLINE_EXCEEDED`; when the
//! ceiling cuts it, `DEADLINE_EXCEEDED` too (ADR-1919; `Tag::forward`).
//!
//! **WHEN `tag-db` CANNOT BE REACHED** the channel answers `UNAVAILABLE`, and
//! that status is passed on as it is: the class ADR-1644 makes every tagging
//! module refuse its own write with.

use std::future::Future;
use std::time::{Duration, Instant};

use tonic::transport::Channel;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};

use crate::cache::ReadCache;
use crate::normalise::{self, Entry};
use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::tag::v1 as db;
use crate::pb::yadgar::tag::v1::tag_db_service_client::TagDbServiceClient;

/// The seven `TagService` handlers. A child module, so it reaches `Tag`'s
/// private fields and this file's helpers without widening them; this file
/// holds what answering costs, `handlers` what is answered.
mod handlers;

/// The checked bodies of the three curation RPCs and the one caller they
/// admit (tagapi.proto, ADR-1809).
mod curation;
pub use curation::GATEWAY_CALLER;

/// The service name every telemetry record carries.
const SERVICE: &str = "tag";

/// `BatchGetTags` takes 1-500 ids (`tag.proto`).
pub const MAX_IDS: usize = 500; // ADR-0569-EXCEPTION(CB): contract bound, not a knob — tag.proto states it.

/// The prefix of every tag id (D35, ADR-1796).
pub const URN_PREFIX: &str = "yadgar:tag:";

/// Copy the scope fields a telemetry record needs, before the request is
/// consumed. An absent scope yields empty strings: telemetry must never be the
/// thing that fails a request (D67).
fn tel_scope(scope: Option<&Scope>) -> yadgar_telemetry::observe::Scope {
    yadgar_telemetry::observe::Scope {
        request_id: scope.map(|s| s.request_id.clone()).unwrap_or_default(),
        instance_id: scope.map(|s| s.instance_id.clone()).unwrap_or_default(),
        user_id: scope.map(|s| s.user_id.clone()).unwrap_or_default(),
        project_id: scope.map(|s| s.project_id.clone()).unwrap_or_default(),
    }
}

/// A `tag-db` refusal, passed on UNCHANGED.
///
/// Unlike task, which rewrites its `-db`'s words, `tag` forwards the code AND
/// the message: the reason tokens are in the message, the gateway maps them to
/// HTTP 404 and 409 (ADR-1645), and every tag row is ORG-visible, so the
/// message reveals nothing a read would not. It is also logged, so an operator
/// sees which RPC failed without the caller's help.
fn forwarded(status: Status, rpc: &'static str) -> Status {
    tracing::warn!(
        rpc,
        code = ?status.code(),
        db_message = status.message(),
        "tag-db returned an error"
    );
    status
}

/// Whether a failed call was cut by its bound rather than answered by tag-db:
/// a deadline or cancellation code once the bound has run out. A caller
/// deadline that had already passed is cut at once, with a zero bound.
fn cut(status: &Status, started: Instant, bound: Duration) -> bool {
    matches!(
        status.code(),
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
    ) && started.elapsed() >= bound
}

/// One of `tag`'s own refusals.
fn refused(refusal: normalise::Refusal) -> Status {
    Status::invalid_argument(refusal.to_string())
}

/// Whether a writing `ResolveTags` names no key. An absent `idempotency` and an
/// empty key are the same thing to the caller.
fn keyless(idempotency: Option<&crate::pb::yadgar::common::v1::Idempotency>) -> bool {
    idempotency.is_none_or(|i| i.key.is_empty())
}

/// The ids of a `BatchGetTags`: 1-500, each a `yadgar:tag:` URN.
fn check_ids(ids: &[String]) -> Result<(), Status> {
    if ids.is_empty() || ids.len() > MAX_IDS {
        return Err(Status::invalid_argument(format!(
            "BatchGetTags takes 1-{MAX_IDS} ids, not {}",
            ids.len()
        )));
    }
    if let Some(bad) = ids.iter().find(|id| !id.starts_with(URN_PREFIX)) {
        return Err(Status::invalid_argument(format!(
            "the id {bad:?} is not a tag id: a tag id starts with {URN_PREFIX:?}"
        )));
    }
    Ok(())
}

/// Put the first spelling the caller sent back into each `ResolvedTag`.
///
/// `tag-db` answers one entry per name it received, in the order it received
/// them, and its `submitted` is the normalised name, because that is all it
/// saw. The entries are matched BY POSITION, and each pairing is checked: the
/// answer at a position must name the name sent there. A count that differs, or
/// an answer in another order, is a contract break by `tag-db`, refused as
/// `INTERNAL` rather than paired wrongly: a wrong pairing would give a spelling
/// another tag's id, and the writer would store it.
fn restore_submitted(
    mut resolved: Vec<db::ResolvedTag>,
    entries: Vec<Entry>,
) -> Result<Vec<db::ResolvedTag>, Status> {
    if resolved.len() != entries.len() {
        tracing::error!(
            sent = entries.len(),
            answered = resolved.len(),
            "tag-db answered ResolveTags with a different number of tags than it was sent"
        );
        return Err(Status::internal(
            "the tag store answered with a different number of tags than it was sent",
        ));
    }
    if let Some((position, (tag, entry))) = resolved
        .iter()
        .zip(&entries)
        .enumerate()
        .find(|(_, (tag, entry))| tag.submitted != entry.name)
    {
        tracing::error!(
            position,
            sent = %entry.name,
            answered = %tag.submitted,
            "tag-db answered ResolveTags out of order"
        );
        return Err(Status::internal(
            "the tag store answered with its tags in a different order than they were sent",
        ));
    }
    for (tag, entry) in resolved.iter_mut().zip(entries) {
        tag.submitted = entry.submitted;
    }
    Ok(resolved)
}

/// The `TagService` implementation.
#[derive(Clone)]
pub struct Tag {
    db: TagDbServiceClient<Channel>,
    /// The `-db` request timeout the channel was dialled with (ADR-1019): the
    /// CEILING on every `-db` call. The effective bound is the smaller of this
    /// and what the caller's own deadline has left.
    ceiling: Duration,
    /// The read cache in front of `tag-db` (S10). Disabled unless
    /// [`Tag::with_cache`] gives it one.
    cache: ReadCache,
}

impl Tag {
    /// A `Tag` with the read cache disabled: every read reaches `tag-db`.
    pub fn new(channel: Channel, ceiling: Duration) -> Self {
        Self {
            db: TagDbServiceClient::new(channel),
            ceiling,
            cache: ReadCache::disabled(),
        }
    }

    /// The same `Tag`, reading through `cache` (S10).
    #[must_use]
    pub fn with_cache(mut self, cache: ReadCache) -> Self {
        self.cache = cache;
        self
    }

    /// Send one request to `tag-db` inside the caller's deadline, and pass its
    /// refusal on unchanged.
    ///
    /// **WHOSE BOUND CUT THE CALL decides its code.** The call is bounded by
    /// the smaller of the caller's remaining time and the ceiling. A call cut
    /// by the CALLER'S deadline is `DEADLINE_EXCEEDED`: the caller's time ran
    /// out. A call cut by tag's own CEILING (no caller deadline, or one above
    /// the ceiling) is `DEADLINE_EXCEEDED` as well (ADR-1919 (1)), as memory and
    /// wiki answer: tag ran out of its own time, which is not a store that
    /// cannot be reached (`UNAVAILABLE`).
    /// Neither cut is logged as "tag-db returned an error", because tag-db
    /// returned nothing. A `DEADLINE_EXCEEDED` that tag-db itself answered,
    /// inside the bound, is its refusal and passes through unchanged.
    async fn forward<Q, R, F, Fut>(
        &self,
        deadline: Deadline,
        rpc: &'static str,
        request: Q,
        send: F,
    ) -> Result<R, Status>
    where
        F: FnOnce(TagDbServiceClient<Channel>, Request<Q>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let db = self.db.clone();
        let bound = deadline.bound(self.ceiling);
        let started = Instant::now();
        match deadline
            .call(self.ceiling, Request::new(request), |r| send(db, r))
            .await
        {
            Ok(response) => Ok(response.into_inner()),
            Err(status) if cut(&status, started, bound) => Err(self.cut_status(status, rpc, bound)),
            Err(status) => Err(forwarded(status, rpc)),
        }
    }

    /// A curation write (`PromoteTag`, `AliasTag`, `RetireTag`) and the epoch
    /// bump that follows it (S10).
    ///
    /// **ON ITS OWN TASK.** The forward and the bump run in a spawned task that
    /// the handler awaits, so a caller that cancels, or a `grpc-timeout` that
    /// drops the handler's future, cannot stop a write that `tag-db` may
    /// already have committed from bumping the epoch.
    ///
    /// **THE BUMP FOLLOWS THE COMMIT, AND ALSO AN UNKNOWN OUTCOME.** It runs
    /// after `tag-db` answers OK, never before (a read between an early bump
    /// and the commit would cache the old answer at the new token). It also
    /// runs when the outcome is unknown ([`crate::cache::outcome_unknown`]: a
    /// cut, a cancel, a transport failure), because the write may have
    /// committed; a spurious bump costs only misses. A refusal bumps nothing.
    async fn curate<Q, R, F, Fut>(
        &self,
        deadline: Deadline,
        rpc: &'static str,
        request: Q,
        send: F,
    ) -> Result<R, Status>
    where
        Q: Send + 'static,
        R: Send + 'static,
        F: FnOnce(TagDbServiceClient<Channel>, Request<Q>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Response<R>, Status>> + Send,
    {
        let tag = self.clone();
        let work = tokio::spawn(async move {
            let result = tag.forward(deadline, rpc, request, send).await;
            let changed = match &result {
                Ok(_) => true,
                Err(status) => crate::cache::outcome_unknown(status),
            };
            if changed {
                tag.cache.bump_within(rpc, deadline).await;
            }
            result
        });
        work.await.unwrap_or_else(|e| {
            tracing::error!(rpc, error = %e, "the curation task did not finish");
            Err(Status::internal("the curation call did not finish"))
        })
    }

    /// The status a call cut by a bound answers. See [`Tag::forward`].
    fn cut_status(&self, status: Status, rpc: &'static str, bound: Duration) -> Status {
        if bound < self.ceiling {
            tracing::info!(rpc, ?bound, "the caller's deadline cut the tag-db call");
            return status;
        }
        tracing::warn!(
            rpc,
            ceiling = ?self.ceiling,
            "tag-db did not answer within the request ceiling"
        );
        Status::deadline_exceeded("the tag store did not answer within tagDb.requestTimeoutSeconds")
    }
}

/// Run a handler body under the telemetry record its handler opened. The
/// `Call` records on drop, so every way out of the body is recorded.
async fn observed<R, Fut>(
    call: Call,
    rows: fn(&R) -> usize,
    body: Fut,
) -> Result<Response<R>, Status>
where
    R: prost::Message + std::fmt::Debug,
    Fut: Future<Output = Result<R, Status>>,
{
    call.run(
        body,
        |r| Outcome {
            status: "OK",
            payload: format!("{r:?}"),
            encoded_bytes: Some(prost::Message::encoded_len(r) as u64),
            class: Class::Envelope,
            rows: u32::try_from(rows(r)).unwrap_or(u32::MAX),
            ..Default::default()
        },
        status_name,
    )
    .await
    .map(Response::new)
}

fn one<R>(_: &R) -> usize {
    1
}

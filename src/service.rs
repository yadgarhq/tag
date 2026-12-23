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
//!
//! **THE DEADLINE (ADR-1019).** Each handler reads the caller's `grpc-timeout`
//! with `Deadline::of`, and the `tag-db` call is bounded by the smaller of what
//! is left and the chart's `tagDb.requestTimeoutSeconds` ceiling. When it runs
//! out the caller gets `DEADLINE_EXCEEDED`.
//!
//! **WHEN `tag-db` CANNOT BE REACHED** the channel answers `UNAVAILABLE`, and
//! that status is passed on as it is: the class ADR-1644 makes every tagging
//! module refuse its own write with.

use std::future::Future;
use std::time::Duration;

use tonic::transport::Channel;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::normalise::{self, Entry};
use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::tag::v1 as db;
use crate::pb::yadgar::tag::v1::tag_db_service_client::TagDbServiceClient;
use crate::pb::yadgar::tagapi::v1 as api;
use crate::pb::yadgar::tagapi::v1::tag_service_server::TagService;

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
}

impl Tag {
    pub fn new(channel: Channel, ceiling: Duration) -> Self {
        Self {
            db: TagDbServiceClient::new(channel),
            ceiling,
        }
    }

    /// Send one request to `tag-db` inside the caller's deadline, and pass its
    /// refusal on unchanged.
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
        deadline
            .call(self.ceiling, Request::new(request), |r| send(db, r))
            .await
            .map(Response::into_inner)
            .map_err(|status| forwarded(status, rpc))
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

#[tonic::async_trait]
impl TagService for Tag {
    async fn resolve_tags(
        &self,
        request: Request<api::ResolveTagsRequest>,
    ) -> Result<Response<api::ResolveTagsResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        // A read-only check writes nothing, so it is a read (ADR-1795).
        let kind = if req.reject_unknown {
            Kind::Read
        } else {
            Kind::Write
        };
        let call = Call::start(SERVICE, "ResolveTags", kind, tel_scope(req.scope.as_ref()));
        observed(
            call,
            |r: &api::ResolveTagsResponse| r.tags.len(),
            async move {
                let entries = normalise::normalise_all(&req.tags).map_err(refused)?;
                // ADR-1643: a writing call carries the caller's own write key,
                // prefixed with its module name. ADR-1795 (OR2 (a)): a read-only
                // call may omit it. The prefix is the writer's to add and the
                // D51 contract helper's to check; `tag` forwards the key as sent.
                if !req.reject_unknown && keyless(req.idempotency.as_ref()) {
                    return Err(Status::invalid_argument(
                        "a writing ResolveTags (reject_unknown = false) needs an idempotency \
                         key: the key of the write it resolves for, prefixed with the calling \
                         module's name and a colon, for example \"memory:k1\" (ADR-1643)",
                    ));
                }
                // `allow_propose` is never set: it is deprecated and ignored
                // (ADR-1621), and `..Default::default()` leaves it false.
                let sent = db::ResolveTagsRequest {
                    scope: req.scope,
                    tags: entries.iter().map(|e| e.name.clone()).collect(),
                    idempotency: req.idempotency,
                    reject_unknown: req.reject_unknown,
                    ..Default::default()
                };
                let answer = self
                    .forward(deadline, "ResolveTags", sent, |mut db, r| async move {
                        db.resolve_tags(r).await
                    })
                    .await?;
                Ok(api::ResolveTagsResponse {
                    tags: restore_submitted(answer.tags, entries)?,
                })
            },
        )
        .await
    }

    async fn batch_get_tags(
        &self,
        request: Request<api::BatchGetTagsRequest>,
    ) -> Result<Response<api::BatchGetTagsResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "BatchGetTags",
            Kind::Read,
            tel_scope(req.scope.as_ref()),
        );
        observed(
            call,
            |r: &api::BatchGetTagsResponse| r.tags.len(),
            async move {
                check_ids(&req.ids)?;
                let sent = db::BatchGetTagsRequest {
                    scope: req.scope,
                    ids: req.ids,
                };
                let answer = self
                    .forward(deadline, "BatchGetTags", sent, |mut db, r| async move {
                        db.batch_get_tags(r).await
                    })
                    .await?;
                Ok(api::BatchGetTagsResponse {
                    tags: answer.tags,
                    unknown_ids: answer.unknown_ids,
                })
            },
        )
        .await
    }

    async fn expand_tags(
        &self,
        request: Request<api::ExpandTagsRequest>,
    ) -> Result<Response<api::ExpandTagsResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "ExpandTags",
            Kind::Read,
            tel_scope(req.scope.as_ref()),
        );
        observed(
            call,
            |r: &api::ExpandTagsResponse| r.expansions.len(),
            async move {
                if req.tags.is_empty() {
                    return Err(Status::invalid_argument(
                        "ExpandTags needs at least one tag name",
                    ));
                }
                // The names are normalised as ResolveTags normalises them
                // (ADR-1799), so a filter by any spelling finds the tag.
                let entries = normalise::normalise_all(&req.tags).map_err(refused)?;
                let sent = db::ExpandTagsRequest {
                    scope: req.scope,
                    tags: entries.into_iter().map(|e| e.name).collect(),
                };
                let answer = self
                    .forward(deadline, "ExpandTags", sent, |mut db, r| async move {
                        db.expand_tags(r).await
                    })
                    .await?;
                Ok(api::ExpandTagsResponse {
                    expansions: answer.expansions,
                })
            },
        )
        .await
    }

    async fn list_tags(
        &self,
        request: Request<api::ListTagsRequest>,
    ) -> Result<Response<api::ListTagsResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "ListTags",
            Kind::Read,
            tel_scope(req.scope.as_ref()),
        );
        observed(call, |r: &api::ListTagsResponse| r.tags.len(), async move {
            let sent = db::ListTagsRequest {
                scope: req.scope,
                status: req.status,
                page_size: req.page_size,
                page_token: req.page_token,
            };
            let answer = self
                .forward(deadline, "ListTags", sent, |mut db, r| async move {
                    db.list_tags(r).await
                })
                .await?;
            Ok(api::ListTagsResponse {
                tags: answer.tags,
                next_page_token: answer.next_page_token,
            })
        })
        .await
    }

    async fn promote_tag(
        &self,
        request: Request<api::PromoteTagRequest>,
    ) -> Result<Response<api::PromoteTagResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "PromoteTag",
            Kind::Write,
            tel_scope(req.scope.as_ref()),
        );
        observed(call, one, async move {
            let sent = db::PromoteTagRequest {
                idempotency: req.idempotency,
                scope: req.scope,
                id: req.id,
                expect_version: req.expect_version,
            };
            let answer = self
                .forward(deadline, "PromoteTag", sent, |mut db, r| async move {
                    db.promote_tag(r).await
                })
                .await?;
            Ok(api::PromoteTagResponse { meta: answer.meta })
        })
        .await
    }

    async fn alias_tag(
        &self,
        request: Request<api::AliasTagRequest>,
    ) -> Result<Response<api::AliasTagResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "AliasTag",
            Kind::Write,
            tel_scope(req.scope.as_ref()),
        );
        observed(call, one, async move {
            let sent = db::AliasTagRequest {
                idempotency: req.idempotency,
                scope: req.scope,
                id: req.id,
                canonical_urn: req.canonical_urn,
                expect_version: req.expect_version,
            };
            let answer = self
                .forward(deadline, "AliasTag", sent, |mut db, r| async move {
                    db.alias_tag(r).await
                })
                .await?;
            Ok(api::AliasTagResponse { meta: answer.meta })
        })
        .await
    }

    async fn retire_tag(
        &self,
        request: Request<api::RetireTagRequest>,
    ) -> Result<Response<api::RetireTagResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "RetireTag",
            Kind::Write,
            tel_scope(req.scope.as_ref()),
        );
        observed(call, one, async move {
            let sent = db::RetireTagRequest {
                idempotency: req.idempotency,
                scope: req.scope,
                id: req.id,
                expect_version: req.expect_version,
            };
            let answer = self
                .forward(deadline, "RetireTag", sent, |mut db, r| async move {
                    db.retire_tag(r).await
                })
                .await?;
            Ok(api::RetireTagResponse { meta: answer.meta })
        })
        .await
    }
}

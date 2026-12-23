//! The seven `TagService` handlers. Split out of `service.rs` for the file
//! ceiling, along the seam its `mod handlers;` documents: the trait
//! implementation is here, and everything it calls stayed there.

use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use super::{
    check_ids, keyless, observed, one, refused, restore_submitted, tel_scope, Tag, SERVICE,
};
use crate::cache::{self, Rpc};
use crate::normalise;
use crate::pb::yadgar::tag::v1 as db;
use crate::pb::yadgar::tagapi::v1 as api;
use crate::pb::yadgar::tagapi::v1::tag_service_server::TagService;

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
                let fetch = || {
                    self.forward(deadline, "ResolveTags", sent, |mut db, r| async move {
                        db.resolve_tags(r).await
                    })
                };
                // S10: only a read-only call is served from the cache. A
                // writing call inserts and counts, so it always reaches tag-db.
                // The cached value is tag-db's answer, keyed by the normalised
                // names; the caller's spellings are restored below either way.
                let answer = if req.reject_unknown {
                    let names: Vec<String> = entries.iter().map(|e| e.name.clone()).collect();
                    self.cache
                        .read_through(
                            Rpc::ResolveTags,
                            &names,
                            deadline,
                            cache::resolve_cacheable,
                            fetch,
                        )
                        .await?
                } else {
                    fetch().await?
                };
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
                let ids = req.ids.clone();
                let sent = db::BatchGetTagsRequest {
                    scope: req.scope,
                    ids: req.ids,
                };
                let answer = self
                    .cache
                    .read_through(
                        Rpc::BatchGetTags,
                        &ids,
                        deadline,
                        cache::batch_cacheable,
                        || {
                            self.forward(deadline, "BatchGetTags", sent, |mut db, r| async move {
                                db.batch_get_tags(r).await
                            })
                        },
                    )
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
                let names: Vec<String> = entries.into_iter().map(|e| e.name).collect();
                let sent = db::ExpandTagsRequest {
                    scope: req.scope,
                    tags: names.clone(),
                };
                let answer = self
                    .cache
                    .read_through(
                        Rpc::ExpandTags,
                        &names,
                        deadline,
                        cache::expand_cacheable,
                        || {
                            self.forward(deadline, "ExpandTags", sent, |mut db, r| async move {
                                db.expand_tags(r).await
                            })
                        },
                    )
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
            // S10: `curate` bumps the epoch after the commit (or an unknown
            // outcome), on a task the caller cannot cancel. A failed bump
            // still answers OK; the TTL bounds the staleness.
            let answer = self
                .curate(deadline, "PromoteTag", sent, |mut db, r| async move {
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
            // S10: `curate` bumps the epoch after the commit (or an unknown
            // outcome), on a task the caller cannot cancel. A failed bump
            // still answers OK; the TTL bounds the staleness.
            let answer = self
                .curate(deadline, "AliasTag", sent, |mut db, r| async move {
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
            // S10: `curate` bumps the epoch after the commit (or an unknown
            // outcome), on a task the caller cannot cancel. A failed bump
            // still answers OK; the TTL bounds the staleness.
            let answer = self
                .curate(deadline, "RetireTag", sent, |mut db, r| async move {
                    db.retire_tag(r).await
                })
                .await?;
            Ok(api::RetireTagResponse { meta: answer.meta })
        })
        .await
    }
}

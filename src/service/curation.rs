//! THE CURATION CALLER (tagapi.proto, ADR-1809, yaadgaar 1108): the checked
//! bodies of `PromoteTag`, `AliasTag` and `RetireTag`.
//!
//! **mTLS SAYS "ONE OF OURS", NOT "WHICH ONE".** The chart's NetworkPolicy
//! admits every writer, because writers dial `ResolveTags` directly, and every
//! module's client leaf verifies against the same internal CA. So the
//! curation RPCs read the identity off the verified leaf and admit only the
//! gateway's, as `project` admits only `gateway-caller` on `CreateProject`.
//! The gateway still decides who is an ADMINISTRATOR (D73, ADR-0492); this
//! decides which WORKLOAD may ask.
//!
//! **BEFORE `tag-db`, INSIDE THE RECORD.** The check runs inside `observed`,
//! so a refusal is recorded (D67), and before `curate`, so a refused call
//! reaches no store and bumps no epoch.
//!
//! The name is a parameter so the check and the forward can be tested without
//! a handshake; the gRPC handlers in `handlers.rs` are the only production
//! callers, and they pass `caller_common_name` of the request.

use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use super::{observed, one, tel_scope, Tag, SERVICE};
use crate::pb::yadgar::tag::v1 as db;
use crate::pb::yadgar::tagapi::v1 as api;

/// The ONE caller the curation RPCs admit: the common name on the gateway's
/// client leaf, as `platform` issues it (`gateway-client-tls`). Compared
/// EXACTLY. A constant and not a knob: which workload may curate is policy,
/// and no installation needs to admit another.
pub const GATEWAY_CALLER: &str = "gateway-caller";

/// The caller check. `None` (no TLS, no verified client certificate, an
/// ambiguous subject) is a refusal. It is a WIRING fault, not an
/// administrator decision, and its message says so.
fn admit(rpc: &str, caller: Option<&str>) -> Result<(), Status> {
    if caller == Some(GATEWAY_CALLER) {
        return Ok(());
    }
    Err(Status::permission_denied(format!(
        "{rpc} is callable by the gateway only (ADR-1809): the client certificate must name \
         {GATEWAY_CALLER:?}, and this one names {}. Every module's leaf verifies against the \
         same authority, so verification alone admits nobody here. This is a caller wiring \
         refusal, not an administrator decision",
        caller.map_or_else(|| "no caller".to_string(), |c| format!("{c:?}"))
    )))
}

impl Tag {
    pub async fn promote_tag_as(
        &self,
        caller: Option<&str>,
        request: Request<api::PromoteTagRequest>,
    ) -> Result<Response<api::PromoteTagResponse>, Status> {
        let call = Call::start(
            SERVICE,
            "PromoteTag",
            Kind::Write,
            tel_scope(request.get_ref().scope.as_ref()),
        );
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        observed(call, one, async move {
            admit("PromoteTag", caller)?;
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

    pub async fn alias_tag_as(
        &self,
        caller: Option<&str>,
        request: Request<api::AliasTagRequest>,
    ) -> Result<Response<api::AliasTagResponse>, Status> {
        let call = Call::start(
            SERVICE,
            "AliasTag",
            Kind::Write,
            tel_scope(request.get_ref().scope.as_ref()),
        );
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        observed(call, one, async move {
            admit("AliasTag", caller)?;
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

    pub async fn retire_tag_as(
        &self,
        caller: Option<&str>,
        request: Request<api::RetireTagRequest>,
    ) -> Result<Response<api::RetireTagResponse>, Status> {
        let call = Call::start(
            SERVICE,
            "RetireTag",
            Kind::Write,
            tel_scope(request.get_ref().scope.as_ref()),
        );
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        observed(call, one, async move {
            admit("RetireTag", caller)?;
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

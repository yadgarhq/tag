//! The recorder in front of the real `Tag`: it logs every call and applies
//! the fault hook before delegating.

use std::future::Future;
use std::sync::{Arc, Mutex};

use tonic::{Request, Response, Status};
use yadgar_tag::pb::yadgar::tagapi::v1 as api;
use yadgar_tag::pb::yadgar::tagapi::v1::tag_service_server::TagService;
use yadgar_tag::service::Tag;

use super::fault::Faults;
use super::log::{Call, Exchange, Logged};

pub(crate) type Seen = Arc<Mutex<Vec<Call>>>;

pub(crate) struct Recording {
    pub(crate) inner: Tag,
    pub(crate) seen: Seen,
    pub(crate) faults: Arc<Faults>,
}

impl Recording {
    /// Answer one call: the fault set for its RPC, else the real `Tag`. Log it.
    async fn exchange<Q, F, Fut>(
        &self,
        request: Request<Q>,
        send: F,
    ) -> Result<Response<Q::Response>, Status>
    where
        Q: Logged,
        F: FnOnce(Request<Q>) -> Fut,
        Fut: Future<Output = Result<Response<Q::Response>, Status>>,
    {
        let sent = request.get_ref().clone();
        let answer = match self.faults.take(Q::RPC) {
            Some(status) => Err(status),
            None => send(request).await,
        };
        let exchange = Exchange {
            request: sent,
            answer: match &answer {
                Ok(response) => Ok(response.get_ref().clone()),
                Err(status) => Err((status.code(), status.message().to_string())),
            },
        };
        self.seen
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Q::wrap(exchange));
        answer
    }
}

#[tonic::async_trait]
impl TagService for Recording {
    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn resolve_tags(
        &self,
        request: Request<api::ResolveTagsRequest>,
    ) -> Result<Response<api::ResolveTagsResponse>, Status> {
        self.exchange(request, |r| self.inner.resolve_tags(r)).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn batch_get_tags(
        &self,
        request: Request<api::BatchGetTagsRequest>,
    ) -> Result<Response<api::BatchGetTagsResponse>, Status> {
        self.exchange(request, |r| self.inner.batch_get_tags(r))
            .await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn expand_tags(
        &self,
        request: Request<api::ExpandTagsRequest>,
    ) -> Result<Response<api::ExpandTagsResponse>, Status> {
        self.exchange(request, |r| self.inner.expand_tags(r)).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn list_tags(
        &self,
        request: Request<api::ListTagsRequest>,
    ) -> Result<Response<api::ListTagsResponse>, Status> {
        self.exchange(request, |r| self.inner.list_tags(r)).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn promote_tag(
        &self,
        request: Request<api::PromoteTagRequest>,
    ) -> Result<Response<api::PromoteTagResponse>, Status> {
        self.exchange(request, |r| self.inner.promote_tag(r)).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn alias_tag(
        &self,
        request: Request<api::AliasTagRequest>,
    ) -> Result<Response<api::AliasTagResponse>, Status> {
        self.exchange(request, |r| self.inner.alias_tag(r)).await
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed; it delegates to the real Tag handler, which opens its own Call.
    async fn retire_tag(
        &self,
        request: Request<api::RetireTagRequest>,
    ) -> Result<Response<api::RetireTagResponse>, Status> {
        self.exchange(request, |r| self.inner.retire_tag(r)).await
    }
}

//! The stub's call log: every RPC, with its request and its answer.
//!
//! ADR-1804: memory M5 asserts on more than `ResolveTags` ("one `BatchGetTags`
//! with exactly those two ids", "`TagStub` receives no call"), so the log keeps
//! every RPC the stub receives, in arrival order.

use tonic::Code;
use yadgar_tag::pb::yadgar::tagapi::v1 as api;

/// The seven `TagService` RPCs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Rpc {
    ResolveTags,
    BatchGetTags,
    ExpandTags,
    ListTags,
    PromoteTag,
    AliasTag,
    RetireTag,
}

/// One call: the request as the caller sent it, and the answer it got.
#[derive(Debug, Clone)]
pub struct Exchange<Q, R> {
    pub request: Q,
    /// The response, or the refusal's code and message.
    pub answer: Result<R, (Code, String)>,
}

impl Exchange<api::ResolveTagsRequest, api::ResolveTagsResponse> {
    /// The idempotency key the writer sent, empty when it sent none.
    pub fn key(&self) -> &str {
        self.request
            .idempotency
            .as_ref()
            .map_or("", |i| i.key.as_str())
    }
}

/// One logged call, of any RPC.
#[derive(Debug, Clone)]
pub enum Call {
    ResolveTags(Exchange<api::ResolveTagsRequest, api::ResolveTagsResponse>),
    BatchGetTags(Exchange<api::BatchGetTagsRequest, api::BatchGetTagsResponse>),
    ExpandTags(Exchange<api::ExpandTagsRequest, api::ExpandTagsResponse>),
    ListTags(Exchange<api::ListTagsRequest, api::ListTagsResponse>),
    PromoteTag(Exchange<api::PromoteTagRequest, api::PromoteTagResponse>),
    AliasTag(Exchange<api::AliasTagRequest, api::AliasTagResponse>),
    RetireTag(Exchange<api::RetireTagRequest, api::RetireTagResponse>),
}

/// A request type the log knows: its RPC, its response, and its `Call` arm.
pub trait Logged: Clone + Sized {
    type Response: Clone;
    const RPC: Rpc;
    fn wrap(exchange: Exchange<Self, Self::Response>) -> Call;
}

macro_rules! logged {
    ($($arm:ident: $q:ty => $r:ty;)*) => {
        $(impl Logged for $q {
            type Response = $r;
            const RPC: Rpc = Rpc::$arm;
            fn wrap(exchange: Exchange<Self, $r>) -> Call {
                Call::$arm(exchange)
            }
        })*

        impl Call {
            /// Which RPC this call was.
            pub fn rpc(&self) -> Rpc {
                match self {
                    $(Call::$arm(_) => Rpc::$arm,)*
                }
            }

            /// The refusal's code and message, when the call was refused.
            pub fn refusal(&self) -> Option<&(Code, String)> {
                match self {
                    $(Call::$arm(e) => e.answer.as_ref().err(),)*
                }
            }
        }
    };
}

logged! {
    ResolveTags: api::ResolveTagsRequest => api::ResolveTagsResponse;
    BatchGetTags: api::BatchGetTagsRequest => api::BatchGetTagsResponse;
    ExpandTags: api::ExpandTagsRequest => api::ExpandTagsResponse;
    ListTags: api::ListTagsRequest => api::ListTagsResponse;
    PromoteTag: api::PromoteTagRequest => api::PromoteTagResponse;
    AliasTag: api::AliasTagRequest => api::AliasTagResponse;
    RetireTag: api::RetireTagRequest => api::RetireTagResponse;
}

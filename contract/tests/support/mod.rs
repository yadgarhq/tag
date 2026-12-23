//! What the contract tests share: a writer's own call to the stub.
//!
//! Each test binary compiles this module and uses part of it, so the parts a
//! binary does not use would warn.
#![allow(dead_code)]

use yadgar_tag_contract::pb::yadgar::common::v1::Idempotency;
use yadgar_tag_contract::pb::yadgar::tag::v1::ResolvedTag;
use yadgar_tag_contract::pb::yadgar::tagapi::v1::tag_service_client::TagServiceClient;
use yadgar_tag_contract::pb::yadgar::tagapi::v1::ResolveTagsRequest;

/// Call the stub's `ResolveTags` as a writer does, with `key`.
pub async fn resolve(
    endpoint: String,
    tags: Vec<String>,
    key: &str,
    reject_unknown: bool,
) -> Result<Vec<ResolvedTag>, tonic::Status> {
    let mut client = TagServiceClient::connect(endpoint)
        .await
        .expect("dial the stub");
    let request = ResolveTagsRequest {
        idempotency: Some(Idempotency {
            key: key.to_string(),
        }),
        tags,
        reject_unknown,
        ..Default::default()
    };
    Ok(client.resolve_tags(request).await?.into_inner().tags)
}

/// A client of the stub, as a reader dials it.
pub async fn client(endpoint: String) -> TagServiceClient<tonic::transport::Channel> {
    TagServiceClient::connect(endpoint)
        .await
        .expect("dial the stub")
}

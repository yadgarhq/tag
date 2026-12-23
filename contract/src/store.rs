//! The stub's small in-memory `tag-db`: exact match or propose, nothing more.
//!
//! plans/the-tag-module.md, "The D51 contract test": "The store does exact match
//! or propose, nothing more. That is enough for the contract assertion. The full
//! resolution is SQL in `tag-db` and is tested there (S4, S5)." So there is no
//! prefix match, no alias and no usage count here. A reserved name answers
//! CANONICAL with its seeded id; a name seen before answers its row again; any
//! other name is inserted PROPOSED with a fresh `yadgar:tag:<uuidv7>`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tonic::{Request, Response, Status};
use yadgar_tag::pb::yadgar::tag::v1 as db;
use yadgar_tag::pb::yadgar::tag::v1::tag_db_service_server::TagDbService;

use crate::seed;

/// The one answer every RPC but `ResolveTags` gives.
fn outside_the_stub(rpc: &str) -> Status {
    Status::unimplemented(format!(
        "the D51 contract stub answers ResolveTags only (exact match or propose); {rpc} is \
         tested against tag-db itself"
    ))
}

/// One row of the vocabulary: its id and status.
#[derive(Clone)]
struct Row {
    id: String,
    status: db::TagStatus,
}

/// The vocabulary: the reserved seed as CANONICAL rows, then every name the
/// stub proposed.
#[derive(Clone)]
pub struct MemoryTagDb {
    rows: Arc<Mutex<HashMap<String, Row>>>,
}

impl MemoryTagDb {
    /// A vocabulary that holds the reserved seed and nothing else.
    pub fn seeded() -> Self {
        let rows = seed::RESERVED
            .iter()
            .map(|(name, id)| {
                let row = Row {
                    id: (*id).to_string(),
                    status: db::TagStatus::Canonical,
                };
                ((*name).to_string(), row)
            })
            .collect();
        Self {
            rows: Arc::new(Mutex::new(rows)),
        }
    }

    /// Resolve names already normalised by `tag`: exact match, else propose.
    /// A read-only call (`reject_unknown`) refuses unknown names and writes
    /// nothing, as tag-db does.
    fn resolve(&self, req: db::ResolveTagsRequest) -> Result<db::ResolveTagsResponse, Status> {
        let mut rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        if req.reject_unknown {
            let unknown: Vec<&String> =
                req.tags.iter().filter(|n| !rows.contains_key(*n)).collect();
            if !unknown.is_empty() {
                return Err(Status::invalid_argument(format!(
                    "reject_unknown is set and these tags are unknown: {unknown:?}"
                )));
            }
        }
        let tags = req
            .tags
            .iter()
            .map(|name| {
                let row = rows.entry(name.clone()).or_insert_with(|| Row {
                    id: format!("yadgar:tag:{}", uuid::Uuid::now_v7()),
                    status: db::TagStatus::Proposed,
                });
                db::ResolvedTag {
                    submitted: name.clone(),
                    canonical: name.clone(),
                    status: row.status as i32,
                    substituted: false,
                    id: row.id.clone(),
                }
            })
            .collect();
        Ok(db::ResolveTagsResponse { tags })
    }
}

#[tonic::async_trait]
impl TagDbService for MemoryTagDb {
    // observe-coverage: exempt — test double inside a writer's test process, never deployed (D67 records production calls).
    async fn resolve_tags(
        &self,
        request: Request<db::ResolveTagsRequest>,
    ) -> Result<Response<db::ResolveTagsResponse>, Status> {
        self.resolve(request.into_inner()).map(Response::new)
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed (D67 records production calls).
    async fn batch_get_tags(
        &self,
        _: Request<db::BatchGetTagsRequest>,
    ) -> Result<Response<db::BatchGetTagsResponse>, Status> {
        Err(outside_the_stub("BatchGetTags"))
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed (D67 records production calls).
    async fn expand_tags(
        &self,
        _: Request<db::ExpandTagsRequest>,
    ) -> Result<Response<db::ExpandTagsResponse>, Status> {
        Err(outside_the_stub("ExpandTags"))
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed (D67 records production calls).
    async fn list_tags(
        &self,
        _: Request<db::ListTagsRequest>,
    ) -> Result<Response<db::ListTagsResponse>, Status> {
        Err(outside_the_stub("ListTags"))
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed (D67 records production calls).
    async fn promote_tag(
        &self,
        _: Request<db::PromoteTagRequest>,
    ) -> Result<Response<db::PromoteTagResponse>, Status> {
        Err(outside_the_stub("PromoteTag"))
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed (D67 records production calls).
    async fn alias_tag(
        &self,
        _: Request<db::AliasTagRequest>,
    ) -> Result<Response<db::AliasTagResponse>, Status> {
        Err(outside_the_stub("AliasTag"))
    }

    // observe-coverage: exempt — test double inside a writer's test process, never deployed (D67 records production calls).
    async fn retire_tag(
        &self,
        _: Request<db::RetireTagRequest>,
    ) -> Result<Response<db::RetireTagResponse>, Status> {
        Err(outside_the_stub("RetireTag"))
    }
}

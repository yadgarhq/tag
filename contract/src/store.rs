//! The stub's small in-memory `tag-db`: exact match or propose, nothing more.
//!
//! plans/the-tag-module.md, "The D51 contract test": "The store does exact match
//! or propose, nothing more. That is enough for the contract assertion. The full
//! resolution is SQL in `tag-db` and is tested there (S4, S5)." So there is no
//! prefix match, no alias and no usage count here. A reserved name answers
//! CANONICAL with its seeded id; a name seen before answers its row again; any
//! other name is inserted PROPOSED with a fresh `yadgar:tag:<uuidv7>`.
//!
//! `BatchGetTags` reads the same rows (ADR-1804), so a reader's test can show
//! names for the ids its writes stored: each known id answers its row (name,
//! status, `is_prefix`, `is_reserved`), in request order and once per id, and
//! an id no row has is listed in `unknown_ids`, not refused (`tag.proto`). The
//! stub holds an ALIAS row only when a test seeds one with `alias`; then the
//! alias answers its `canonical_urn` and its target row is appended once if it
//! was not requested (`tagapi.proto`: one hop).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tonic::{Request, Response, Status};
use yadgar_tag::pb::yadgar::common::v1::Meta;
use yadgar_tag::pb::yadgar::tag::v1 as db;
use yadgar_tag::pb::yadgar::tag::v1::tag_db_service_server::TagDbService;

use crate::seed;

/// The one answer every RPC but `ResolveTags` gives.
fn outside_the_stub(rpc: &str) -> Status {
    Status::unimplemented(format!(
        "the D51 contract stub answers ResolveTags and BatchGetTags only; {rpc} is tested \
         against tag-db itself"
    ))
}

/// Why the stub refused to seed an alias.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AliasError {
    #[error("unknown target {0:?}")]
    UnknownTarget(String),
    #[error("target {0:?} is not CANONICAL")]
    TargetNotCanonical(String),
    #[error("the name {0:?} is held by a row already")]
    NameTaken(String),
    #[error("the name {0:?} is not in normalised form")]
    NotNormalised(String),
}

/// One row of the vocabulary: its id and status.
#[derive(Clone)]
struct Row {
    id: String,
    status: db::TagStatus,
    /// The id of the CANONICAL row an ALIAS row points at; `None` otherwise.
    canonical_urn: Option<String>,
}

impl Row {
    fn new(id: String, status: db::TagStatus) -> Self {
        Self {
            id,
            status,
            canonical_urn: None,
        }
    }

    /// The `Tag` message of this row, as `BatchGetTags` answers it.
    fn to_tag(&self, name: &str) -> db::Tag {
        db::Tag {
            meta: Some(Meta {
                id: self.id.clone(),
                version: 1,
                ..Default::default()
            }),
            name: name.to_string(),
            status: self.status as i32,
            canonical_urn: self.canonical_urn.clone().unwrap_or_default(),
            is_prefix: name.ends_with('-'),
            is_reserved: seed::id_of(name).is_some(),
            ..Default::default()
        }
    }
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
                let row = Row::new((*id).to_string(), db::TagStatus::Canonical);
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
                let row = rows.entry(name.clone()).or_insert_with(|| {
                    Row::new(
                        format!("yadgar:tag:{}", uuid::Uuid::now_v7()),
                        db::TagStatus::Proposed,
                    )
                });
                // An alias is followed to its target, as tag-db does.
                let target = row.canonical_urn.clone();
                let (canonical, row) = match target {
                    Some(urn) => match rows.iter().find(|(_, r)| r.id == urn) {
                        Some((n, r)) => (n.clone(), r),
                        None => unreachable!("alias() only points at a row that exists"),
                    },
                    None => (name.clone(), &rows[name]),
                };
                db::ResolvedTag {
                    submitted: name.clone(),
                    substituted: canonical != *name,
                    canonical,
                    status: row.status as i32,
                    id: row.id.clone(),
                }
            })
            .collect();
        Ok(db::ResolveTagsResponse { tags })
    }

    /// Read rows by id: known ids as rows, in request order and once each;
    /// unknown ids listed, not refused. The ids are already checked: the real
    /// `Tag` in front refuses no id, more than 500, or a non-URN id with
    /// `INVALID_ARGUMENT` before it forwards, as in production.
    fn batch_get(&self, req: db::BatchGetTagsRequest) -> Result<db::BatchGetTagsResponse, Status> {
        let rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        let mut answer = db::BatchGetTagsResponse::default();
        let mut done: Vec<&String> = Vec::new();
        for id in &req.ids {
            if done.contains(&id) {
                continue;
            }
            done.push(id);
            match rows.iter().find(|(_, row)| &row.id == id) {
                Some((name, row)) => answer.tags.push(row.to_tag(name)),
                None => answer.unknown_ids.push(id.clone()),
            }
        }
        // Then the target of every ALIAS row among them that was not requested
        // (tagapi: one hop, an alias never points at an alias), once each.
        let targets: Vec<String> = answer
            .tags
            .iter()
            .filter(|t| !t.canonical_urn.is_empty() && !req.ids.contains(&t.canonical_urn))
            .map(|t| t.canonical_urn.clone())
            .collect();
        let mut appended: Vec<String> = Vec::new();
        for urn in targets {
            if appended.contains(&urn) {
                continue;
            }
            if let Some((name, row)) = rows.iter().find(|(_, row)| row.id == urn) {
                answer.tags.push(row.to_tag(name));
            }
            appended.push(urn);
        }
        Ok(answer)
    }
}

impl MemoryTagDb {
    /// Seed an ALIAS row `alias` that resolves to the CANONICAL row `canonical`,
    /// and answer the alias row's fresh id. tag-db's own rules: the target
    /// exists and is CANONICAL (so never an alias), the name is free.
    pub fn alias(&self, alias: &str, canonical: &str) -> Result<String, AliasError> {
        if yadgar_tag::normalise::normalise(alias).as_deref() != Ok(alias) {
            return Err(AliasError::NotNormalised(alias.to_string()));
        }
        let mut rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        if rows.contains_key(alias) {
            return Err(AliasError::NameTaken(alias.to_string()));
        }
        let target = rows
            .get(canonical)
            .ok_or_else(|| AliasError::UnknownTarget(canonical.to_string()))?;
        if target.status != db::TagStatus::Canonical {
            return Err(AliasError::TargetNotCanonical(canonical.to_string()));
        }
        let id = format!("yadgar:tag:{}", uuid::Uuid::now_v7());
        let mut row = Row::new(id.clone(), db::TagStatus::Alias);
        row.canonical_urn = Some(target.id.clone());
        rows.insert(alias.to_string(), row);
        Ok(id)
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
        request: Request<db::BatchGetTagsRequest>,
    ) -> Result<Response<db::BatchGetTagsResponse>, Status> {
        self.batch_get(request.into_inner()).map(Response::new)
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
